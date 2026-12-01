//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gitpkg "github.com/KristjanPikhof/Auto-Commit-Daemon/internal/git"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/state"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/testutil"
)

// Old queue and client rows remain inert while current protection makes progress.
func TestStartFromPopulatedStateReachesFirstHeartbeat(t *testing.T) {
	requireSQLite(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	repo := tempRepo(t)
	env := finishLaunchctlEnv(t, withIsolatedHome(t))
	_, _ = prepareCheckpointRegistration(t, env, repo)
	wt, err := gitpkg.ResolveWorktree(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	repo = wt.Root
	dbPath := state.DBPathFromGitDir(wt.GitDir)
	db, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err = testutil.InitLegacy(ctx, db); err != nil {
		t.Fatal(err)
	}
	if _, err = db.SQL().ExecContext(ctx, "PRAGMA user_version=32"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	SeedFlushRequests(t, dbPath, 1000)
	SeedDaemonClients(t, dbPath, 25)
	// Real historical objects make the archived rows valid preservation evidence.
	blob := gitHashObjectStdin(t, repo, "historical protected content\n")
	head := strings.TrimSpace(runGitOK(t, repo, "rev-parse", "HEAD"))
	var sql strings.Builder
	sql.WriteString("BEGIN;")
	for gen := 1; gen <= 3; gen++ {
		for i := 0; i < 800; i++ {
			fmt.Fprintf(&sql, "INSERT INTO shadow_paths(branch_ref,branch_generation,path,operation,mode,oid,base_head,fidelity,updated_ts) VALUES('refs/heads/legacy',%d,'seed/g%d/p%05d.txt','create','100644','%s','%s','exact',1);", gen, gen, i, blob, head)
		}
	}
	sql.WriteString("COMMIT;")
	seed := exec.CommandContext(ctx, "sqlite3", dbPath)
	seed.Stdin = strings.NewReader(sql.String())
	if out, err := seed.CombinedOutput(); err != nil {
		t.Fatalf("seed %v %s", err, out)
	}
	before := sqliteScalar(t, dbPath, "SELECT COUNT(*) || '|' || (SELECT COUNT(*) FROM daemon_clients) || '|' || (SELECT COUNT(*) FROM shadow_paths) FROM flush_requests")
	if before != "1000|25|2400" {
		t.Fatalf("population %s", before)
	}
	writeFile(t, filepath.Join(repo, "startup.txt"), "protect populated work\n")
	start := time.Now()
	ensureCheckpointRuntime(t, env, repo, buildAcdBinary(t))
	waitFor(t, "populated current protection", 10*time.Second, func() bool {
		return sqliteScalar(t, dbPath, "SELECT COUNT(*) FROM checkpoints WHERE phase='completed' AND coverage_complete=1") != "0"
	})
	if elapsed := time.Since(start); elapsed > 12*time.Second {
		t.Fatalf("populated startup %s", elapsed)
	}
	heartbeat := readHeartbeatTs(repo)
	if heartbeat <= 0 {
		t.Fatal("worker heartbeat missing")
	}
	writeFile(t, filepath.Join(repo, "later.txt"), "new protection remains independent\n")
	hint := runAcd(t, ctx, env, "internal", "hint", "--repo", repo)
	if hint.ExitCode != 0 {
		t.Fatalf("hint %+v", hint)
	}
	waitFor(t, "later checkpoint bytes", 10*time.Second, func() bool {
		ref := sqliteScalar(t, dbPath, "SELECT checkpoint_ref FROM checkpoints WHERE phase='completed' ORDER BY seq DESC LIMIT 1")
		out, err := runGit(repo, "show", ref+":later.txt")
		return err == nil && out == "new protection remains independent\n"
	})
	if got := sqliteScalar(t, dbPath, "SELECT COUNT(*) || '|' || (SELECT COUNT(*) FROM daemon_clients) || '|' || (SELECT COUNT(*) FROM shadow_paths) FROM flush_requests"); got != before {
		t.Fatalf("archived population mutated %s -> %s", before, got)
	}
	if got := strings.TrimSpace(runGitOK(t, repo, "rev-parse", "HEAD")); got != head {
		t.Fatal("startup published old work")
	}
	if readHeartbeatTs(repo) < heartbeat {
		t.Fatal("heartbeat regressed")
	}
}

func TestIdleWorkerStatusAndWatchProtection(t *testing.T) {
	requireSQLite(t)
	repo := tempRepo(t)
	env := append(finishLaunchctlEnv(t, withIsolatedHome(t)), "ACD_FSNOTIFY_ENABLED=true")
	ensureCheckpointRuntime(t, env, repo, buildAcdBinary(t))
	db := filepath.Join(repo, ".git", "acd", "state.db")
	waitFor(t, "ready checkpoint", 10*time.Second, func() bool {
		return sqliteScalar(t, db, "SELECT COUNT(*) FROM checkpoints WHERE phase='completed'") != "0"
	})
	status := func() ExecResult { return runAcd(t, t.Context(), env, "status", "--repo", repo, "--json") }
	checkResponsive := func(want bool) {
		t.Helper()
		result := status()
		var data struct {
			Checkpoint string `json:"checkpoint_id"`
			Progress   struct {
				Responsive *bool `json:"worker_responsive"`
			} `json:"publication_progress"`
		}
		decodeProductEnvelopeData(t, result.Stdout, &data)
		if (result.ExitCode == 0) != want || data.Progress.Responsive == nil || *data.Progress.Responsive != want || data.Checkpoint == "" {
			t.Fatalf("want responsive=%v and saved checkpoint: %+v", want, result)
		}
	}
	// A long startup or fallback scan legitimately writes progress heartbeats.
	// Measure a complete quiet interval, identified independently of the stamp.
	const idleEpoch = "SELECT value FROM daemon_meta WHERE key='protection.covered_epoch' AND (SELECT value FROM daemon_meta WHERE key='protection.complete')='true'"
	waitFor(t, "idle status interval", 35*time.Second, func() bool {
		epoch := readDaemonStateScalar(repo, idleEpoch)
		if epoch == "" {
			return false
		}
		heartbeat := readHeartbeatTs(repo)
		if heartbeat <= 0 {
			t.Fatal("missing startup heartbeat")
		}
		time.Sleep(3500 * time.Millisecond)
		checkResponsive(true)
		got := readHeartbeatTs(repo)
		if readDaemonStateScalar(repo, idleEpoch) != epoch {
			return false
		}
		if got != heartbeat {
			t.Fatalf("idle/status changed heartbeat: %f -> %f", heartbeat, got)
		}
		return true
	})
	pid, err := strconv.Atoi(sqliteScalar(t, db, "SELECT pid FROM daemon_state WHERE id=1"))
	if err != nil || pid <= 1 {
		t.Fatalf("invalid worker pid %d: %v", pid, err)
	}
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	suspended := true
	defer func() {
		if suspended {
			_ = syscall.Kill(pid, syscall.SIGCONT)
		}
	}()
	checkResponsive(false)
	if err := syscall.Kill(pid, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	suspended = false
	checkResponsive(true)
	// Place the edit just after a completed fallback scan so the event wins
	// even on runners where the CLI status command takes longer.
	const covered = "SELECT value FROM daemon_meta WHERE key='protection.covered_epoch'"
	epoch := sqliteScalar(t, db, covered)
	waitFor(t, "fallback scan", 20*time.Second, func() bool { return sqliteScalar(t, db, covered) != epoch })
	start := time.Now()
	writeFile(t, filepath.Join(repo, "idle-wake.txt"), "saved by filesystem wake\n")
	waitFor(t, "filesystem-triggered checkpoint", 5*time.Second, func() bool {
		return sqliteScalar(t, db, "SELECT COUNT(*) FROM checkpoints WHERE reason='watch' AND coverage_complete=1 AND phase='completed'") != "0"
	})
	oid := sqliteScalar(t, db, "SELECT commit_oid FROM checkpoints WHERE reason='watch' AND phase='completed' ORDER BY seq DESC LIMIT 1")
	if body := strings.TrimSpace(runGitOK(t, repo, "show", oid+":idle-wake.txt")); body != "saved by filesystem wake" {
		t.Fatalf("checkpoint content %q", body)
	}
	t.Logf("unchanged heartbeat across 3.5s idle and status; watched edit verified after %s", time.Since(start))
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "replacement after child exit", 10*time.Second, func() bool {
		// SQLite may briefly be busy while the new owner opens the database.
		next, err := strconv.Atoi(readDaemonStateScalar(repo, "SELECT pid FROM daemon_state WHERE id=1"))
		return err == nil && next > 1 && next != pid && status().ExitCode == 0
	})
}
