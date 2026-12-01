//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/central"
	gitpkg "github.com/KristjanPikhof/Auto-Commit-Daemon/internal/git"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/installer"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/state"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/supervisor"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/version"
)

func TestMacOSSessionSupervisorStartsWithoutLaunchd(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS session supervisor contract")
	}
	env := finishLaunchctlEnv(t, os.Environ())
	t.Setenv("PATH", envValue(env, "PATH"))
	root, err := os.MkdirTemp("/tmp", "acd-session-supervisor-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	roots := paths.Roots{
		State:  filepath.Join(root, "state", "acd"),
		Share:  filepath.Join(root, "data", "acd"),
		Config: filepath.Join(root, "config", "acd"),
	}
	t.Setenv("XDG_STATE_HOME", filepath.Dir(roots.State))
	t.Setenv("XDG_DATA_HOME", filepath.Dir(roots.Share))
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(roots.Config))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	logPath := roots.SupervisorLogPath()
	binary := buildAcdBinary(t)
	started := make(chan error, 6)
	for range cap(started) {
		go func() { started <- supervisor.EnsureSession(ctx, roots, binary, logPath) }()
	}
	for range cap(started) {
		if err := <-started; err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { shutdownSupervisorScaleTest(roots) })
	first := readSessionSupervisorStatus(t, ctx, roots)
	if err := supervisor.EnsureSession(ctx, roots, buildAcdBinary(t), logPath); err != nil {
		t.Fatal(err)
	}
	second := readSessionSupervisorStatus(t, ctx, roots)
	if first.PID <= 0 || second.PID != first.PID {
		t.Fatalf("session supervisor PIDs=(%d,%d), want one stable owner", first.PID, second.PID)
	}
	socket := roots.SupervisorSocketPath()
	if err := os.Rename(socket, socket+".unreachable"); err != nil {
		t.Fatal(err)
	}
	startErr := supervisor.EnsureSession(ctx, roots, binary, logPath)
	restoreErr := os.Rename(socket+".unreachable", socket)
	if startErr == nil || restoreErr != nil || readSessionSupervisorStatus(t, ctx, roots).PID != first.PID {
		t.Fatalf("unreachable socket: start=%v restore=%v", startErr, restoreErr)
	}
	parentOutput, err := exec.Command("/bin/ps", "-o", "ppid=", "-p", strconv.Itoa(first.PID)).Output()
	if err != nil {
		t.Fatalf("inspect session supervisor parent: %v", err)
	}
	if parent := strings.TrimSpace(string(parentOutput)); parent != strconv.Itoa(os.Getpid()) {
		t.Fatalf("session supervisor parent=%s, want caller PID %d", parent, os.Getpid())
	}
	target := fmt.Sprintf("gui/%d/%s", os.Getuid(), supervisor.ServiceLabel)
	if exec.Command("launchctl", "print", target).Run() == nil {
		t.Fatalf("session supervisor unexpectedly registered with launchd: %s", target)
	}
	shutdownSupervisorScaleTest(roots)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := syscall.Kill(first.PID, 0); errors.Is(err, syscall.ESRCH) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("session supervisor PID %d was not reaped", first.PID)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestMacOSCompatibleRuntimeUpgradeRestartsWithoutSetupMigration(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS session supervisor contract")
	}
	for _, duplicate := range []bool{false, true} {
		t.Run(fmt.Sprintf("duplicates=%t", duplicate), func(t *testing.T) { verifySessionHandoff(t, duplicate) })
	}
}

func verifySessionHandoff(t *testing.T, duplicate bool) {
	original := buildAcdBinary(t)
	env := finishLaunchctlEnv(t, os.Environ())
	t.Setenv("PATH", envValue(env, "PATH"))
	root, err := os.MkdirTemp("/tmp", "acd-compatible-upgrade-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	roots := paths.Roots{
		State: filepath.Join(root, "state", "acd"), Share: filepath.Join(root, "data", "acd"),
		Config: filepath.Join(root, "config", "acd"),
	}
	t.Setenv("XDG_STATE_HOME", filepath.Dir(roots.State))
	t.Setenv("XDG_DATA_HOME", filepath.Dir(roots.Share))
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(roots.Config))
	// Hold a real Git ref transaction after SQLite has prepared the checkpoint.
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	gate := filepath.Join(root, "gate")
	wrapper := fmt.Sprintf(`#!/bin/sh
if [ "$1" = update-ref ] && [ -f '%s' ]; then
  touch '%s.waiting'
  while [ -f '%s' ]; do sleep 0.02; done
fi
exec '%s' "$@"
`, gate, gate, gate, strings.ReplaceAll(realGit, "'", "'\\''"))
	if err := os.WriteFile(filepath.Join(root, "git"), []byte(wrapper), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", root+":"+os.Getenv("PATH"))
	t.Setenv("HOME", root)
	repo := tempRepo(t)
	runGitOK(t, repo, "checkout", "--quiet", "--detach", "HEAD")
	registry := central.NewRegistry()
	registration := registerHandoffWorktree(t, registry, repo)
	linked := filepath.Join(root, "linked")
	runGitOK(t, repo, "worktree", "add", "-b", "linked", linked, "HEAD")
	linkedRegistration := registerHandoffWorktree(t, registry, linked)
	if linkedRegistration.RepositoryID != registration.RepositoryID {
		t.Fatal("registered linked worktree has different repository ID")
	}
	if err := central.Save(roots, registry); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	managed := roots.ManagedBinaryPath()
	if err := os.MkdirAll(filepath.Dir(managed), 0o700); err != nil {
		t.Fatal(err)
	}
	initial := body
	if legacy := os.Getenv("ACD_TEST_LEGACY_RUNTIME"); duplicate && legacy != "" {
		initial, err = os.ReadFile(legacy)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(managed, initial, 0o755); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "new-acd")
	if err := os.WriteFile(source, append(body, []byte("compatible-runtime-upgrade")...), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if err := supervisor.EnsureSession(ctx, roots, managed, roots.SupervisorLogPath()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdownSupervisorScaleTest(roots) })
	// Same executable and user, different runtime. Handoff must leave it alone.
	other := paths.Roots{State: filepath.Join(root, "other-state", "acd"), Share: filepath.Join(root, "other-data", "acd"), Config: roots.Config}
	if err := supervisor.EnsureSession(ctx, other, managed, other.SupervisorLogPath()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdownSupervisorScaleTest(other) })
	otherPID := readSessionSupervisorStatus(t, ctx, other).PID
	before := readSessionSupervisorStatus(t, ctx, roots)
	beforeWorker := waitSessionSupervisorWorker(t, ctx, roots, registration.RepositoryID, registration.WorktreeID)
	if duplicate {
		startDuplicateSession(t, ctx, roots, before.PID)
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(gate)
	if err := os.WriteFile(filepath.Join(repo, "protected-during-upgrade.txt"), []byte("preserve me\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	barrier := make(chan error, 1)
	go func() {
		reply, err := supervisor.DoWorker(ctx, supervisor.WorkerSocketPath(roots, registration.RepositoryID), supervisor.Request{
			Method: "checkpoint_barrier", ID: "test-in-flight", RepositoryID: registration.RepositoryID, WorktreeID: registration.WorktreeID,
		}, 30*time.Second)
		if err == nil && !reply.OK {
			err = fmt.Errorf("checkpoint: %v", reply.Error)
		}
		barrier <- err
	}()
	waitForHandoffFile(t, ctx, gate+".waiting")
	upgrade := make(chan error, 1)
	go func() {
		changed, err := installer.ApplyCompatibleRuntime(ctx, roots, installer.RuntimeUpgradeOptions{
			SourceExecutable: source, SourceVersion: version.String(),
			Compatibility: installer.RuntimeCompatibility(), Integrations: "none",
		})
		if err == nil && !changed {
			err = errors.New("upgrade skipped")
		}
		upgrade <- err
	}()
	waitForHandoffFile(t, ctx, roots.SetupOperationDir("runtime-upgrade-*"))
	if err := syscall.Kill(beforeWorker.PID, 0); err != nil {
		t.Fatal("owner exited during checkpoint", err)
	}
	if err := os.Remove(gate); err != nil {
		t.Fatal(err)
	}
	if err := <-barrier; err != nil {
		t.Fatal(err)
	}
	if err := <-upgrade; err != nil {
		t.Fatal(err)
	}
	after := readSessionSupervisorStatus(t, ctx, roots)
	afterWorker := waitSessionSupervisorWorker(t, ctx, roots, registration.RepositoryID, registration.WorktreeID)
	wantDigest, err := version.FileDigest(source)
	if err != nil {
		t.Fatal(err)
	}
	if after.PID == before.PID || after.BinaryDigest != wantDigest || !after.Compatibility.Equal(installer.RuntimeCompatibility()) {
		t.Fatalf("upgrade before=%+v after=%+v want_digest=%s", before, after, wantDigest)
	}
	if beforeWorker.PID <= 0 || afterWorker.PID <= 0 || beforeWorker.PID == afterWorker.PID {
		t.Fatalf("detached worker was not replaced: before=%+v after=%+v", beforeWorker, afterWorker)
	}
	if got := readSessionSupervisorStatus(t, ctx, other).PID; got != otherPID {
		t.Fatalf("unrelated runtime PID changed: %d -> %d", otherPID, got)
	}
	onResults := make(chan error, 2)
	for _, dir := range []string{repo, linked} {
		go func() {
			on := exec.CommandContext(ctx, managed, "on", "--json")
			on.Dir = dir
			if raw, err := on.CombinedOutput(); err != nil {
				onResults <- fmt.Errorf("acd on: %w: %s", err, raw)
				return
			}
			onResults <- nil
		}()
	}
	for range cap(onResults) {
		if err := <-onResults; err != nil {
			t.Fatal(err)
		}
	}
	linkedWorker := waitSessionSupervisorWorker(t, ctx, roots, registration.RepositoryID, linkedRegistration.WorktreeID)
	if linkedWorker.PID != afterWorker.PID {
		t.Fatal("linked worktree has a second owner")
	}
	processes, err := supervisor.RuntimeProcesses(ctx, roots)
	if err != nil || len(processes) != 2 {
		t.Fatalf("steady state: processes=%v err=%v", processes, err)
	}
	statusFile := roots.WorkerStatusPath(registration.RepositoryID)
	statusBefore, err := os.ReadFile(statusFile)
	if err != nil {
		t.Fatal(err)
	}
	loser := exec.Command(managed, "internal", "worker", "supervise", "--repository-id", registration.RepositoryID, "--state-root", roots.State, "--share-root", roots.Share, "--config-root", roots.Config)
	raw, err := loser.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != supervisor.WorkerOwnedExit || len(raw) != 0 {
		t.Fatalf("contender: %q, %v", raw, err)
	}
	statusAfter, err := os.ReadFile(statusFile)
	if err != nil || string(statusBefore) != string(statusAfter) {
		t.Fatalf("contender changed owner status: %v", err)
	}
	projection, err := state.ReadCheckpointProjection(ctx, registration.StateDB, 10)
	if err != nil {
		t.Fatal(err)
	}
	if projection.Latest == nil || projection.Latest.Phase != state.CheckpointCompleted || projection.Latest.Ref == "" {
		t.Fatalf("detached dirty worktree was not checkpointed before upgrade: %+v", projection)
	}
	if got := runGitOK(t, repo, "show", projection.Latest.Ref+":protected-during-upgrade.txt"); got != "preserve me\n" {
		t.Fatalf("checkpointed detached content=%q want %q", got, "preserve me\\n")
	}
	waitProcessExited(t, before.PID, "old supervisor")
	waitProcessExited(t, beforeWorker.PID, "old detached worker")
}

func registerHandoffWorktree(t *testing.T, registry *central.Registry, path string) central.RepoRecord {
	t.Helper()
	wt, err := gitpkg.ResolveWorktree(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := state.Open(t.Context(), state.DBPathFromGitDir(wt.GitDir))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	registration, err := registry.RegisterResolvedRepo(wt, "runtime-upgrade-test", time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	return registration.Record
}

func startDuplicateSession(t *testing.T, ctx context.Context, roots paths.Roots, firstPID int) {
	t.Helper()
	// Recreate the old runtime losing its socket while its worker lives.
	if err := os.Remove(roots.SupervisorSocketPath()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(roots.SupervisorSocketPath() + ".owner.lock"); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	cmd := exec.Command(roots.ManagedBinaryPath(), "internal", "supervisor", "run")
	cmd.Env = append(supervisor.ProcessEnvironment(roots, os.Environ()), fmt.Sprintf("ACD_INTERNAL_SUPERVISOR_OWNERSHIP=user:%d", os.Getuid()))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = cmd.Wait() }()
	// Both are test-owned children. The session launcher reaps the first.
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		procs, _ := supervisor.RuntimeProcesses(context.Background(), roots)
		for _, p := range procs {
			if p.RepositoryID == "" && p.PID == firstPID {
				_ = p.Retire(roots)
			}
		}
	})
	for {
		processes, err := supervisor.RuntimeProcesses(ctx, roots)
		if err != nil {
			t.Fatal(err)
		}
		if len(processes) >= 3 {
			resp, err := (&supervisor.Client{SocketPath: roots.SupervisorSocketPath(), Timeout: time.Second}).Do(ctx, supervisor.Request{ID: "test-ready", Method: "status"})
			if err == nil && resp.OK && readSessionSupervisorStatus(t, ctx, roots).PID == cmd.Process.Pid {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	if os.Getenv("ACD_TEST_LEGACY_RUNTIME") == "" {
		// Observe at least two two-second reconciliation ticks after the
		// contender exits. The original owner keeps protecting both trees.
		var quietSince time.Time
		for {
			status := readSessionSupervisorStatus(t, ctx, roots)
			if len(status.Workers) == 1 && status.Workers[0].State == "needs_action" && status.Workers[0].PID == 0 && status.Workers[0].Restarts == 0 {
				if quietSince.IsZero() {
					quietSince = time.Now()
				}
				if time.Since(quietSince) > 4*time.Second {
					break
				}
			} else if !quietSince.IsZero() {
				t.Fatalf("contender restarted: %+v", status.Workers)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

}

func waitForHandoffFile(t *testing.T, ctx context.Context, pattern string) {
	t.Helper()
	for {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", pattern, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func waitProcessExited(t *testing.T, pid int, description string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s PID %d survived compatible upgrade", description, pid)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func waitSessionSupervisorWorker(t *testing.T, ctx context.Context, roots paths.Roots, repositoryID, worktreeID string) supervisor.WorkerStatus {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status := readSessionSupervisorStatus(t, ctx, roots)
		for _, worker := range status.Workers {
			if worker.RepositoryID == repositoryID && worker.State == "running" && worker.PID > 0 {
				response, err := supervisor.DoWorker(ctx, supervisor.WorkerSocketPath(roots, repositoryID), supervisor.Request{
					Version: supervisor.ProtocolVersion,
					ID:      fmt.Sprintf("runtime-upgrade-worker-ready-%d", time.Now().UnixNano()),
					Method:  "status", RepositoryID: repositoryID,
					WorktreeID: worktreeID,
				}, time.Second)
				if err == nil && response.OK {
					return worker
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("supervisor worker %s did not become ready: %+v", repositoryID, status.Workers)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func readSessionSupervisorStatus(t *testing.T, ctx context.Context, roots paths.Roots) supervisor.Status {
	t.Helper()
	response, err := (&supervisor.Client{
		SocketPath: roots.SupervisorSocketPath(), Timeout: time.Second,
	}).Do(ctx, supervisor.Request{Version: supervisor.ProtocolVersion, ID: "session-status", Method: "status"})
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(response.Data)
	if err != nil {
		t.Fatal(err)
	}
	var status supervisor.Status
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatal(err)
	}
	return status
}
