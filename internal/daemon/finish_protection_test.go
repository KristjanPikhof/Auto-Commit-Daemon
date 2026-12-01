package daemon

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	checkpointpkg "github.com/KristjanPikhof/Auto-Commit-Daemon/internal/checkpoint"
	"github.com/fsnotify/fsnotify"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/git"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/state"
)

func finishProtectionWait(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("checkpoint milestone not reached")
}
func finishProtectionLatest(t *testing.T, f *captureFixture) *state.Checkpoint {
	t.Helper()
	p, err := state.ReadCheckpointProjection(context.Background(), f.db.Path(), 10)
	if err != nil {
		t.Fatal(err)
	}
	return p.Latest
}
func finishProtectionHas(t *testing.T, f *captureFixture, path, body string) bool {
	t.Helper()
	cp := finishProtectionLatest(t, f)
	if cp == nil {
		return false
	}
	entries, err := git.LsTree(t.Context(), f.dir, cp.CommitOID, false, path)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		return false
	}
	content, err := git.CatFileBlob(t.Context(), f.dir, entries[0].OID)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(content)) == strings.TrimSpace(body)
}
func finishProtectionRun(t *testing.T, f *captureFixture, change func(*Options)) (chan struct{}, func()) {
	t.Helper()
	wake := make(chan struct{}, 1)
	shutdown := make(chan struct{})
	result := make(chan error, 1)
	opts := Options{RepoPath: f.dir, GitDir: f.gitDir, DB: f.db, SkipSignals: true, WakeCh: wake, ShutdownCh: shutdown, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Scheduler: Scheduler{Base: 15 * time.Millisecond, IdleCeiling: time.Hour, ErrorCeiling: 100 * time.Millisecond}}
	if change != nil {
		change(&opts)
	}
	go func() { result <- Run(context.Background(), opts) }()
	finishProtectionWait(t, func() bool { return finishProtectionLatest(t, f) != nil })
	var once sync.Once
	stop := func() {
		t.Helper()
		once.Do(func() {
			close(shutdown)
			select {
			case err := <-result:
				if err != nil {
					t.Errorf("stop: %v", err)
				}
			case <-time.After(12 * time.Second):
				t.Error("worker failed to stop")
			}
		})
	}
	t.Cleanup(stop)
	return wake, stop
}
func TestFinishProtectionSavesIdleAndStopNeverPublish(t *testing.T) {
	f := newCaptureFixture(t)
	if err := state.RecordCaptureHealth(context.Background(), f.db, "earlier failed scan", "", time.Now()); err != nil {
		t.Fatal(err)
	}
	head := finishWorkerGit(t, f.dir, "rev-parse", "HEAD")
	index := finishWorkerGit(t, f.dir, "ls-files", "--stage")
	wake, stop := finishProtectionRun(t, f, nil)
	for i := 0; i < 6; i++ {
		body := fmt.Sprintf("save %d", i)
		finishWrite(t, f.dir, "work.txt", body)
		wake <- struct{}{}
		finishProtectionWait(t, func() bool {
			cp := finishProtectionLatest(t, f)
			if cp == nil {
				return false
			}
			out := finishWorkerGit(t, f.dir, "ls-tree", "--name-only", cp.CommitOID)
			return strings.Contains(out, "work.txt") && finishProtectionHas(t, f, "work.txt", body)
		})
	}
	before := finishProtectionLatest(t, f).ID
	wake <- struct{}{}
	finishProtectionWait(t, func() bool {
		raw, _, _ := state.MetaGet(context.Background(), f.db, MetaKeyProtectionComplete)
		return raw == "true"
	})
	if finishProtectionLatest(t, f).ID != before {
		t.Fatal("unchanged wake churned checkpoint")
	}
	finishWrite(t, f.dir, "work.txt", "final stop bytes")
	stop()
	if !finishProtectionHas(t, f, "work.txt", "final stop bytes") {
		t.Fatal("stop did not protect last edit")
	}
	if got := finishWorkerGit(t, f.dir, "rev-parse", "HEAD"); got != head {
		t.Fatal("automatic branch publication", got)
	}
	if got := finishWorkerGit(t, f.dir, "ls-files", "--stage"); got != index {
		t.Fatal("automatic staging", got)
	}
	health, err := state.ReadCaptureHealth(context.Background(), f.db.ReadSQL())
	if err != nil || health.State != "healthy" || health.Error != "" {
		t.Fatalf("stale scan health %+v: %v", health, err)
	}
	for _, table := range []string{"capture_events", "shadow_paths"} {
		exists, err := state.LegacyTableExists(t.Context(), f.db.ReadSQL(), table)
		if err != nil || exists {
			t.Fatalf("fresh protection created legacy table %s: exists=%t err=%v", table, exists, err)
		}
	}
	var requests int
	if err := f.db.ReadSQL().QueryRow("SELECT COUNT(*) FROM finish_requests").Scan(&requests); err != nil || requests != 0 {
		t.Fatalf("idle protection started finish: requests=%d err=%v", requests, err)
	}
	if raw, ok, _ := state.MetaGet(context.Background(), f.db, "protection.classification_pending"); ok && raw == "true" {
		t.Fatal("obsolete classification queue pending")
	}
	stamp, ok, err := state.LoadDaemonState(context.Background(), f.db)
	if err != nil || !ok || stamp.Mode != "stopped" {
		t.Fatalf("stop stamp %+v %v", stamp, err)
	}
}
func TestFinishProtectionUnsafeGitAndHeadTransitions(t *testing.T) {
	f := newCaptureFixture(t)
	wake, stop := finishProtectionRun(t, f, nil)
	if finishProtectionHas(t, f, "detached.txt", "protected") {
		t.Fatal("initial checkpoint contains a future edit")
	}
	finishWorkerGit(t, f.dir, "checkout", "--detach", "-q")
	finishWrite(t, f.dir, "detached.txt", "protected")
	wake <- struct{}{}
	finishProtectionWait(t, func() bool {
		cp := finishProtectionLatest(t, f)
		return cp != nil && cp.ObservedRef == "" && finishProtectionHas(t, f, "detached.txt", "protected")
	})
	if !finishProtectionHas(t, f, "detached.txt", "protected") {
		t.Fatal("detached edit missing")
	}
	finishWorkerGit(t, f.dir, "switch", "-c", "next", "-q")
	if err := os.WriteFile(filepath.Join(f.gitDir, "MERGE_HEAD"), []byte(f.cctx.BaseHead+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	finishWrite(t, f.dir, "conflicted.txt", "still protected")
	wake <- struct{}{}
	finishProtectionWait(t, func() bool {
		cp := finishProtectionLatest(t, f)
		return cp != nil && cp.ObservedRef == "refs/heads/next" && finishProtectionHas(t, f, "conflicted.txt", "still protected")
	})
	if !finishProtectionHas(t, f, "conflicted.txt", "still protected") {
		t.Fatal("unsafe Git stopped protection")
	}
	stop()
}
func TestFinishProtectionRestartReuseAndRequiredBarrier(t *testing.T) {
	f := newCaptureFixture(t)
	_, stop := finishProtectionRun(t, f, nil)
	stop()
	before := finishProtectionLatest(t, f).ID
	wake, stopAgain := finishProtectionRun(t, f, func(o *Options) { o.FinishRecoveryDone = true })
	if finishProtectionLatest(t, f).ID != before {
		t.Fatal("restart churned unchanged checkpoint")
	}
	if err := RequireProtectionCheckpoint(context.Background(), f.db, checkpointpkg.WorktreeID(f.dir), 1); err != nil {
		t.Fatal(err)
	}
	wake <- struct{}{}
	finishProtectionWait(t, func() bool { return finishProtectionLatest(t, f).ID != before })
	stopAgain()
}
func TestFinishProtectionStreamsLargeFilesAndExcludesPrivateFiles(t *testing.T) {
	f := newCaptureFixture(t)
	finishWrite(t, f.dir, "large.txt", strings.Repeat("large content\n", 10000))
	finishWrite(t, f.dir, ".env", "SECRET=value")
	finishWrite(t, f.dir, ".gitignore", "ignored.txt\n")
	finishWrite(t, f.dir, "ignored.txt", "ignored")
	_, stop := finishProtectionRun(t, f, func(o *Options) { o.MaxFileBytes = 8 })
	stop()
	cp := finishProtectionLatest(t, f)
	names := finishWorkerGit(t, f.dir, "ls-tree", "--name-only", cp.CommitOID)
	if !strings.Contains(names, "large.txt") || strings.Contains(names, ".env\n") || strings.Contains(names, "ignored.txt") {
		t.Fatalf("checkpoint scope %s", names)
	}
	if !finishProtectionHas(t, f, "large.txt", strings.Repeat("large content\n", 10000)) {
		t.Fatal("large file truncated")
	}
	if cp.Partial {
		t.Fatal("privacy exclusions treated as partial")
	}
}
func TestFinishProtectionWatcherWakeAndPollingFallback(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		t.Run(fmt.Sprint(fallback), func(t *testing.T) {
			if fallback {
				t.Setenv(EnvDisableFsnotify, "1")
			}
			f := newCaptureFixture(t)
			_, stop := finishProtectionRun(t, f, func(o *Options) {
				o.FsnotifyEnabled = true
				o.FsnotifyDebounce = 10 * time.Millisecond
				if fallback {
					o.Scheduler.IdleCeiling = 80 * time.Millisecond
				}
			})
			finishProtectionWait(t, func() bool {
				mode, _, _ := state.MetaGet(context.Background(), f.db, "fsnotify.mode")
				return mode == map[bool]string{false: "fsnotify", true: "poll"}[fallback]
			})
			finishWrite(t, f.dir, "watch.txt", "wake without explicit signal")
			finishProtectionWait(t, func() bool {
				cp := finishProtectionLatest(t, f)
				if cp == nil {
					return false
				}
				names := finishWorkerGit(t, f.dir, "ls-tree", "--name-only", cp.CommitOID)
				return strings.Contains(names, "watch.txt")
			})
			if fallback {
				reason, _, _ := state.MetaGet(context.Background(), f.db, "fsnotify.fallback_reason")
				if reason != FallbackDisabled {
					t.Fatalf("fallback reason %q", reason)
				}
			}
			stop()
		})
	}
}
func TestFinishProtectionCanonicalOwnershipAndSharedScanGate(t *testing.T) {
	f := newCaptureFixture(t)
	lock, err := AcquireDaemonLock(f.gitDir)
	if err != nil {
		t.Fatal(err)
	}
	err = Run(context.Background(), Options{RepoPath: f.dir, GitDir: f.gitDir, DB: f.db, SkipSignals: true})
	if err == nil {
		t.Fatal("second owner accepted")
	}
	lock.Release()
	gate := &sync.Mutex{}
	wake, stop := finishProtectionRun(t, f, func(o *Options) { o.ProtectionGate = gate; o.progressHeartbeatEvery = 20 * time.Millisecond })
	gate.Lock()
	before := finishProtectionLatest(t, f).ID
	stamp, _, _ := state.LoadDaemonState(context.Background(), f.db)
	finishWrite(t, f.dir, "serialized.txt", "new")
	wake <- struct{}{}
	finishProtectionWait(t, func() bool {
		current, _, _ := state.LoadDaemonState(context.Background(), f.db)
		return current.HeartbeatTS > stamp.HeartbeatTS
	})
	if finishProtectionLatest(t, f).ID != before {
		t.Fatal("scan ignored protection gate")
	}
	gate.Unlock()
	finishProtectionWait(t, func() bool { return finishProtectionLatest(t, f).ID != before })
	stop()
}

func TestFinishProtectionPartialCheckpointRecoversWithoutQueue(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("unreadable-file scenario requires ordinary user permissions")
	}
	f := newCaptureFixture(t)
	finishWrite(t, f.dir, "readable.txt", "durable")
	finishWrite(t, f.dir, "unreadable.txt", "recover after permissions fixed")
	path := filepath.Join(f.dir, "unreadable.txt")
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0600) })
	wake, stop := finishProtectionRun(t, f, nil)
	finishProtectionWait(t, func() bool { cp := finishProtectionLatest(t, f); return cp != nil && cp.Partial })
	cp := finishProtectionLatest(t, f)
	if len(cp.CaptureIssues) == 0 {
		t.Fatal("partial checkpoint omitted issues")
	}
	complete, _, _ := state.MetaGet(context.Background(), f.db, MetaKeyProtectionComplete)
	if complete != "false" {
		t.Fatal("partial checkpoint reported complete")
	}
	finishProtectionWait(t, func() bool {
		health, err := state.ReadCaptureHealth(context.Background(), f.db.ReadSQL())
		return err == nil && health.State == "blocked" && health.IssueCount > 0 && health.CheckpointID == cp.ID
	})
	if !finishProtectionHas(t, f, "readable.txt", "durable") {
		t.Fatal("readable bytes not protected")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	wake <- struct{}{}
	finishProtectionWait(t, func() bool { cp := finishProtectionLatest(t, f); return cp != nil && !cp.Partial })
	if !finishProtectionHas(t, f, "unreadable.txt", "recover after permissions fixed") {
		t.Fatal("coverage did not recover")
	}
	stop()
	health, err := state.ReadCaptureHealth(context.Background(), f.db.ReadSQL())
	if err != nil || health.State != "healthy" || health.IssueCount != 0 || health.Error != "" {
		t.Fatalf("recovered scan health %+v: %v", health, err)
	}
	if len(pendingOps(t, f.db)) != 0 {
		t.Fatal("partial recovery created publication queue")
	}
}

func TestFinishProtectionStartupRecoveryRunsOnlyWhenOwned(t *testing.T) {
	for _, alreadyRecovered := range []bool{false, true} {
		t.Run(fmt.Sprint(alreadyRecovered), func(t *testing.T) {
			f, w := finishWorkerFixture(t)
			finishWrite(t, f.dir, "goal.txt", "explicit finish work")
			request := startFinishWorker(t, w, FinishOptions{Purpose: "completed work"})
			_, stop := finishProtectionRun(t, f, func(o *Options) { o.FinishRecoveryDone = alreadyRecovered })
			finishProtectionWait(t, func() bool {
				stamp, ok, _ := state.LoadDaemonState(context.Background(), f.db)
				return ok && stamp.Mode == "running"
			})
			got, err := state.LoadFinishRequest(context.Background(), f.db, request.ID)
			if err != nil {
				t.Fatal(err)
			}
			want := state.FinishFailed
			if alreadyRecovered {
				want = state.FinishRunning
			}
			if got.State != want {
				t.Fatalf("finish state %s want %s", got.State, want)
			}
			stop()
		})
	}
}
func TestFinishProtectionUnbornHead(t *testing.T) {
	f := newCaptureFixture(t)
	finishWorkerGit(t, f.dir, "update-ref", "-d", "refs/heads/main")
	finishWrite(t, f.dir, "unborn.txt", "protected before first commit")
	_, stop := finishProtectionRun(t, f, nil)
	stop()
	cp := finishProtectionLatest(t, f)
	if cp.ObservedHead != "" || cp.ObservedRef != "refs/heads/main" {
		t.Fatalf("unborn provenance %+v", cp)
	}
	if !finishProtectionHas(t, f, "unborn.txt", "protected before first commit") {
		t.Fatal("unborn file missing")
	}
}

func TestFinishProtectionExcludesTrackedGitlinkContents(t *testing.T) {
	f := newCaptureFixture(t)
	finishWorkerGit(t, f.dir, "update-index", "--add", "--cacheinfo", "160000,"+f.cctx.BaseHead+",vendor/sdk")
	finishWorkerGit(t, f.dir, "commit", "-q", "-m", "Add external SDK reference")
	finishWrite(t, f.dir, "vendor/sdk/private.txt", "external checkout bytes")
	finishWrite(t, f.dir, "ordinary.txt", "eligible bytes")
	_, stop := finishProtectionRun(t, f, nil)
	stop()
	cp := finishProtectionLatest(t, f)
	names := finishWorkerGit(t, f.dir, "ls-tree", "-r", "--name-only", cp.CommitOID)
	if strings.Contains(names, "vendor/sdk") {
		t.Fatalf("Gitlink contents entered parent checkpoint: %s", names)
	}
	if !finishProtectionHas(t, f, "ordinary.txt", "eligible bytes") {
		t.Fatal("ordinary bytes missing")
	}
}

func TestFinishProtectionExcludesNewStagedGitlinkContents(t *testing.T) {
	for _, explicitFinish := range []bool{false, true} {
		t.Run(fmt.Sprint(explicitFinish), func(t *testing.T) {
			f, w := finishWorkerFixture(t)
			var wake chan struct{}
			var stop func()
			if !explicitFinish {
				wake, stop = finishProtectionRun(t, f, nil)
			}
			finishWorkerGit(t, f.dir, "update-index", "--add", "--cacheinfo", "160000,"+f.cctx.BaseHead+",vendor/sdk")
			finishWrite(t, f.dir, "vendor/sdk/plain.txt", "external checkout bytes")
			finishWrite(t, f.dir, "ordinary.txt", "eligible bytes")
			index := finishWorkerGit(t, f.dir, "ls-files", "--stage")
			if explicitFinish {
				wt, err := w.worktree(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.protect(context.Background(), wt, w.Config, true); err != nil {
					t.Fatal(err)
				}
			} else {
				wake <- struct{}{}
				finishProtectionWait(t, func() bool {
					cp := finishProtectionLatest(t, f)
					if cp == nil {
						return false
					}
					return strings.Contains(finishWorkerGit(t, f.dir, "ls-tree", "--name-only", cp.CommitOID), "ordinary.txt")
				})
				stop()
			}
			cp := finishProtectionLatest(t, f)
			names := finishWorkerGit(t, f.dir, "ls-tree", "-r", "--name-only", cp.CommitOID)
			if strings.Contains(names, "vendor/sdk") {
				t.Fatalf("new Gitlink contents entered checkpoint: %s", names)
			}
			if !finishProtectionHas(t, f, "ordinary.txt", "eligible bytes") {
				t.Fatal("unrelated ordinary bytes not protected")
			}
			if got := finishWorkerGit(t, f.dir, "ls-files", "--stage"); got != index {
				t.Fatalf("native staging changed: %s", got)
			}
		})
	}
}

func TestIgnoredWritesAndForceAddedEditDuringBurst(t *testing.T) {
	f := newCaptureFixture(t)
	finishWrite(t, f.dir, ".gitignore", "*.wal\n")
	finishWrite(t, f.dir, "noise.wal", "noise")
	finishWrite(t, f.dir, "tracked.wal", "before")
	_, stop := finishProtectionRun(t, f, func(o *Options) {
		o.FsnotifyEnabled = true
		o.Scheduler = Scheduler{Base: time.Hour, IdleCeiling: time.Hour}
	})
	defer stop()
	epoch := func() string {
		v, ok, err := state.MetaGet(t.Context(), f.db, MetaKeyProtectionCoveredEpoch)
		if err != nil || !ok {
			t.Fatalf("covered epoch: %v", err)
		}
		return v
	}
	finishProtectionWait(t, func() bool {
		v, _, _ := state.MetaGet(t.Context(), f.db, MetaKeyProtectionComplete)
		return v == "true"
	})
	before := epoch()
	if err := os.Chmod(filepath.Join(f.dir, "noise.wal"), 0755); err != nil {
		t.Fatal(err)
	}
	noise, err := os.OpenFile(filepath.Join(f.dir, "noise.wal"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer noise.Close()
	done := make(chan struct{})
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if _, err := noise.WriteAt([]byte("ignored write"), 0); err != nil {
					t.Errorf("write ignored file: %v", err)
					return
				}
			}
		}
	}()
	defer func() { close(done); <-joined }()
	// An ignored burst outlasts both the debounce and its hard tail.
	time.Sleep(2*MaxDebounceTail + DefaultDebounce)
	if got := epoch(); got != before {
		t.Fatalf("ignored writes advanced covered epoch %s -> %s", before, got)
	}
	finishWorkerGit(t, f.dir, "add", "-f", "tracked.wal")
	tracked, err := os.OpenFile(filepath.Join(f.dir, "tracked.wal"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer tracked.Close()
	if _, err := tracked.WriteAt([]byte("after force-add"), 0); err != nil {
		t.Fatal(err)
	}
	if err := tracked.Chmod(0755); err != nil {
		t.Fatal(err)
	}
	finishProtectionWait(t, func() bool {
		cp := finishProtectionLatest(t, f)
		return cp != nil && strings.HasPrefix(finishWorkerGit(t, f.dir, "ls-tree", cp.CommitOID, "tracked.wal"), "100755") && finishProtectionHas(t, f, "tracked.wal", "after force-add")
	})
	if cp := finishProtectionLatest(t, f); cp.Reason != state.CheckpointReasonWatch {
		t.Fatalf("checkpoint reason %q", cp.Reason)
	}
}

func TestIgnoredWriteBatchRequiresPastAndCurrentExclusion(t *testing.T) {
	f := newCaptureFixture(t)
	finishWrite(t, f.dir, "cache.tmp", "ignored")
	finishWrite(t, f.dir, "new.tmp", "no completed scan")
	exclude := filepath.Join(f.gitDir, "info", "exclude")
	if err := os.WriteFile(exclude, []byte("*.tmp\n"), 0600); err != nil {
		t.Fatal(err)
	}
	leaf := filepath.Join(f.dir, "cache.tmp")
	info, err := os.Lstat(leaf)
	if err != nil {
		t.Fatal(err)
	}
	skipped := map[string]skippedPresent{"cache.tmp": {Reason: "gitignore", leaf: singleLinkLeaf(info)}}
	batch := map[string]fsnotify.Op{filepath.Join(f.dir, "cache.tmp"): fsnotify.Write}
	if !quietWatchBatch(t.Context(), f.dir, batch, skipped, nil) {
		t.Fatal("ignored leaf should stay quiet")
	}
	newPath := filepath.Join(f.dir, "new.tmp")
	batch[newPath] = fsnotify.Write
	if quietWatchBatch(t.Context(), f.dir, batch, skipped, nil) {
		t.Fatal("one unknown path must wake protection for the batch")
	}
	delete(batch, newPath)
	alias := filepath.Join(f.dir, "eligible")
	if err := os.Link(leaf, alias); err != nil {
		t.Fatal(err)
	}
	if quietWatchBatch(t.Context(), f.dir, batch, skipped, nil) {
		t.Fatal("ignored hard link can change an eligible alias")
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exclude, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if quietWatchBatch(t.Context(), f.dir, batch, skipped, nil) {
		t.Fatal("stale ignore rules suppressed a newly eligible write")
	}
}
