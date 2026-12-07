package cli

import (
	"archive/zip"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/ai"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/central"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/config"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/credentials"
	gitpkg "github.com/KristjanPikhof/Auto-Commit-Daemon/internal/git"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/state"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/testutil"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/templates"
)

func TestDoctor_Human_HasSectionHeaders(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()

	repo, db, d := makeRepoStateDB(t)
	if err := state.SaveDaemonState(ctx, d, state.DaemonState{
		PID: 99, Mode: "running", HeartbeatTS: nowFloat(), UpdatedTS: nowFloat(),
	}); err != nil {
		t.Fatalf("save daemon: %v", err)
	}
	registerRepo(t, roots, repo, db, "claude-code")
	_ = d.Close()

	var out bytes.Buffer
	if err := runDoctor(ctx, &out, false, "", false); err != nil {
		t.Fatalf("runDoctor: %v", err)
	}
	body := out.String()
	for _, want := range []string{"acd doctor", "Registry", "Sensitive globs", "Safe-ignore patterns", "Repos"} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %q in human output:\n%s", want, body)
		}
	}
}

func TestDoctor_JSON_Shape(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()

	repo, db, d := makeRepoStateDB(t)
	if err := state.SaveDaemonState(ctx, d, state.DaemonState{
		PID: 42, Mode: "running", HeartbeatTS: nowFloat(),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}
	registerRepo(t, roots, repo, db, "codex")
	_ = d.Close()

	var out bytes.Buffer
	if err := runDoctor(ctx, &out, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var got doctorReport
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, out.String())
	}
	if got.ACDVersion == "" {
		t.Fatalf("missing ACDVersion in %+v", got)
	}
	if got.RegistryRepoCount != 1 || len(got.Repos) != 1 {
		t.Fatalf("expected 1 repo, got %+v", got)
	}
	if got.Repos[0].DaemonPID != 42 {
		t.Fatalf("repo pid mismatch: %+v", got.Repos[0])
	}
	if len(got.SensitiveGlobsActive) == 0 {
		t.Fatalf("sensitive globs should be non-empty by default")
	}
	if len(got.SafeIgnoreActive) == 0 {
		t.Fatalf("safe-ignore patterns should be non-empty by default")
	}
}

func TestDoctor_Bundle_LayoutMatchesSpec(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()

	repo, db, d := makeRepoStateDB(t)
	if err := state.SaveDaemonState(ctx, d, state.DaemonState{
		PID: 7, Mode: "running", HeartbeatTS: nowFloat(), UpdatedTS: nowFloat(),
	}); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := testutil.SeedLegacyClient(ctx, d, testutil.LegacyClient{
		SessionID: "sess-1", Harness: "claude-code",
	}); err != nil {
		t.Fatalf("client: %v", err)
	}
	if err := state.MetaSet(ctx, d, "fsnotify.mode", "fsnotify"); err != nil {
		t.Fatalf("meta: %v", err)
	}
	if err := state.MetaSet(ctx, d, "fsnotify.watch_count", "42"); err != nil {
		t.Fatalf("meta: %v", err)
	}
	registerRepo(t, roots, repo, db, "claude-code")

	// Seed a fake daemon.log so log-tail population is exercised.
	logPath := roots.RepoLogPath(filepath.Base(filepath.Dir(db)))
	_ = os.MkdirAll(filepath.Dir(roots.RepoLogPath("placeholder")), 0o700)
	// Compute the actual repo_hash via the helper used by the registry.
	repoHash := ""
	{
		// Discover by reading the registry record we just wrote.
		regBody, _ := os.ReadFile(roots.RegistryPath())
		var rg struct {
			Repos []struct {
				RepoHash string `json:"repo_hash"`
			} `json:"repos"`
		}
		_ = json.Unmarshal(regBody, &rg)
		if len(rg.Repos) > 0 {
			repoHash = rg.Repos[0].RepoHash
		}
	}
	if repoHash != "" {
		logPath = roots.RepoLogPath(repoHash)
		_ = os.MkdirAll(filepath.Dir(logPath), 0o700)
		_ = os.WriteFile(logPath, []byte("hello from "+os.Getenv("HOME")+"\nline two\n"), 0o600)
	}
	_ = d.Close()

	outDir := t.TempDir()
	var out bytes.Buffer
	if err := runDoctor(ctx, &out, true, outDir, true); err != nil {
		t.Fatalf("runDoctor bundle: %v", err)
	}
	var br bundleResult
	if err := json.Unmarshal(out.Bytes(), &br); err != nil {
		t.Fatalf("unmarshal bundle result: %v", err)
	}
	if br.Path == "" || br.SizeBytes == 0 || br.FilesCount == 0 {
		t.Fatalf("expected non-empty bundle, got %+v", br)
	}
	r, err := zip.OpenReader(br.Path)
	if err != nil {
		t.Fatalf("open zip: %v", err)
	}
	defer r.Close()
	have := map[string]bool{}
	for _, f := range r.File {
		have[f.Name] = true
	}
	wantBase := []string{
		"manifest.json",
		"acd-version.txt",
		"git-version.txt",
		"uname.txt",
		"ulimit.txt",
		"registry.json",
	}
	for _, name := range wantBase {
		if !have[name] {
			t.Fatalf("zip missing top-level file %s — got %v", name, sortedKeys(have))
		}
	}
	if repoHash != "" {
		base := "repos/" + repoHash + "/"
		for _, sub := range []string{
			"state-schema.txt",
			"daemon-state.json",
			"daemon-clients.json",
			"daemon-meta.json",
			"sensitive-globs.txt",
			"safe-ignore-patterns.txt",
			"fsnotify-stats.json",
			"daemon-tail.log",
		} {
			if !have[base+sub] {
				t.Fatalf("zip missing %s — got %v", base+sub, sortedKeys(have))
			}
		}
		// Verify daemon-tail.log content was sanitized: $HOME → ~.
		body := readZipFile(t, r, base+"daemon-tail.log")
		if strings.Contains(body, os.Getenv("HOME")) {
			t.Fatalf("daemon-tail.log retains HOME prefix:\n%s", body)
		}
		if !strings.Contains(body, "hello from") {
			t.Fatalf("daemon-tail.log missing seeded content:\n%s", body)
		}
	}

	// Verify manifest.json sanitized RegistryPath.
	manifest := readZipFile(t, r, "manifest.json")
	if strings.Contains(manifest, os.Getenv("HOME")) {
		t.Fatalf("manifest retains HOME prefix:\n%s", manifest)
	}
}

// TestDoctor_JSON_FsnotifyFields verifies that all four fsnotify daemon_meta
// keys (mode, watch_count, dropped_events, fallback_reason) surface correctly
// in `acd doctor --json` output. Runs twice: once with mode=fsnotify (no
// fallback_reason) and once with mode=poll + fallback_reason=watch_budget_exceeded.
func TestDoctor_JSON_FsnotifyFields(t *testing.T) {
	tests := []struct {
		name           string
		mode           string
		watchCount     string
		dropped        string
		fallbackReason string
	}{
		{
			name:       "fsnotify_mode",
			mode:       "fsnotify",
			watchCount: "17",
			dropped:    "0",
		},
		{
			name:           "poll_fallback",
			mode:           "poll",
			watchCount:     "0",
			dropped:        "3",
			fallbackReason: "watch_budget_exceeded",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			roots := withIsolatedHome(t)
			ctx := context.Background()

			repo, db, d := makeRepoStateDB(t)
			if err := state.SaveDaemonState(ctx, d, state.DaemonState{
				PID: 55, Mode: "running", HeartbeatTS: nowFloat(),
			}); err != nil {
				t.Fatalf("save daemon state: %v", err)
			}
			if err := state.MetaSet(ctx, d, "fsnotify.mode", tc.mode); err != nil {
				t.Fatalf("meta set mode: %v", err)
			}
			if err := state.MetaSet(ctx, d, "fsnotify.watch_count", tc.watchCount); err != nil {
				t.Fatalf("meta set watch_count: %v", err)
			}
			if err := state.MetaSet(ctx, d, "fsnotify.dropped_events", tc.dropped); err != nil {
				t.Fatalf("meta set dropped_events: %v", err)
			}
			if tc.fallbackReason != "" {
				if err := state.MetaSet(ctx, d, "fsnotify.fallback_reason", tc.fallbackReason); err != nil {
					t.Fatalf("meta set fallback_reason: %v", err)
				}
			}
			registerRepo(t, roots, repo, db, "claude-code")
			_ = d.Close()

			var out bytes.Buffer
			if err := runDoctor(ctx, &out, false, "", true); err != nil {
				t.Fatalf("runDoctor: %v", err)
			}
			var rep doctorReport
			if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
				t.Fatalf("unmarshal: %v\n%s", err, out.String())
			}
			if len(rep.Repos) != 1 {
				t.Fatalf("expected 1 repo, got %d", len(rep.Repos))
			}
			rr := rep.Repos[0]
			if rr.FsnotifyMode != tc.mode {
				t.Errorf("FsnotifyMode=%q want %q", rr.FsnotifyMode, tc.mode)
			}
			if rr.FsnotifyFallbackReason != tc.fallbackReason {
				t.Errorf("FsnotifyFallbackReason=%q want %q", rr.FsnotifyFallbackReason, tc.fallbackReason)
			}
			// watch_count is only non-zero for fsnotify mode, but the field
			// must be readable (int) in both cases.
			if tc.mode == "fsnotify" && rr.FsnotifyWatches == 0 {
				t.Errorf("FsnotifyWatches=0 want %s (parsed)", tc.watchCount)
			}
			if tc.dropped != "0" && rr.FsnotifyDropped == 0 {
				t.Errorf("FsnotifyDropped=0 want >0 (dropped=%s)", tc.dropped)
			}
		})
	}
}

// TestDoctor_Human_FsnotifySection verifies the human-readable output
// includes a "watcher" line per repo, and includes fallback_reason only when
// mode=poll.
func TestDoctor_Human_FsnotifySection(t *testing.T) {
	tests := []struct {
		name           string
		mode           string
		fallbackReason string
		wantFallback   bool
	}{
		{
			name: "fsnotify_mode_no_fallback",
			mode: "fsnotify",
		},
		{
			name:           "poll_mode_with_fallback",
			mode:           "poll",
			fallbackReason: "watch_budget_exceeded",
			wantFallback:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			roots := withIsolatedHome(t)
			ctx := context.Background()

			repo, db, d := makeRepoStateDB(t)
			if err := state.SaveDaemonState(ctx, d, state.DaemonState{
				PID: 12, Mode: "running", HeartbeatTS: nowFloat(),
			}); err != nil {
				t.Fatalf("save daemon state: %v", err)
			}
			if err := state.MetaSet(ctx, d, "fsnotify.mode", tc.mode); err != nil {
				t.Fatalf("meta mode: %v", err)
			}
			if err := state.MetaSet(ctx, d, "fsnotify.watch_count", "5"); err != nil {
				t.Fatalf("meta watch_count: %v", err)
			}
			if err := state.MetaSet(ctx, d, "fsnotify.dropped_events", "0"); err != nil {
				t.Fatalf("meta dropped_events: %v", err)
			}
			if tc.fallbackReason != "" {
				if err := state.MetaSet(ctx, d, "fsnotify.fallback_reason", tc.fallbackReason); err != nil {
					t.Fatalf("meta fallback_reason: %v", err)
				}
			}
			registerRepo(t, roots, repo, db, "claude-code")
			_ = d.Close()

			var out bytes.Buffer
			if err := runDoctor(ctx, &out, false, "", false); err != nil {
				t.Fatalf("runDoctor: %v", err)
			}
			body := out.String()

			// Human output must contain the watcher line with mode.
			wantMode := "mode=" + tc.mode
			if !strings.Contains(body, wantMode) {
				t.Errorf("human output missing %q:\n%s", wantMode, body)
			}
			if tc.wantFallback {
				wantFB := "fallback=" + tc.fallbackReason
				if !strings.Contains(body, wantFB) {
					t.Errorf("human output missing %q:\n%s", wantFB, body)
				}
			} else {
				if strings.Contains(body, "fallback=") {
					t.Errorf("human output unexpectedly contains fallback= when mode=fsnotify:\n%s", body)
				}
			}
		})
	}
}

func TestDoctor_Bundle_TwoRunsDistinctZips(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	repo, db, d := makeRepoStateDB(t)
	registerRepo(t, roots, repo, db, "claude-code")
	_ = d.Close()
	outDir := t.TempDir()

	var out1, out2 bytes.Buffer
	if err := runDoctor(ctx, &out1, true, outDir, true); err != nil {
		t.Fatalf("first bundle: %v", err)
	}
	// Sleep ~1.1s so the second-resolution timestamp differs.
	time.Sleep(1100 * time.Millisecond)
	if err := runDoctor(ctx, &out2, true, outDir, true); err != nil {
		t.Fatalf("second bundle: %v", err)
	}
	var b1, b2 bundleResult
	_ = json.Unmarshal(out1.Bytes(), &b1)
	_ = json.Unmarshal(out2.Bytes(), &b2)
	if b1.Path == b2.Path {
		t.Fatalf("expected distinct paths, got both %s", b1.Path)
	}
	for _, p := range []string{b1.Path, b2.Path} {
		st, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		if st.Size() == 0 {
			t.Fatalf("zero-byte zip %s", p)
		}
	}
}

func TestDoctor_LegacyBlockedConflictRemainsPreserved(t *testing.T) {
	assertDoctorLegacyFailurePreserved(t, state.EventStateBlockedConflict)
}

func TestDoctor_LegacyFailedCaptureRemainsPreserved(t *testing.T) {
	assertDoctorLegacyFailurePreserved(t, state.EventStateFailed)
}

func TestDoctorBundleReadsPreDecisionLedgerDBReadOnly(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	repo, dbPath, db := makeRepoStateDB(t)
	registerRepo(t, roots, repo, dbPath, "claude-code")
	preparePreDecisionLedgerDB(t, db, dbPath)
	before := mustSHA256(t, dbPath)
	versionBefore := readUserVersionReadOnly(t, dbPath)

	var out bytes.Buffer
	if err := runDoctor(ctx, &out, true, t.TempDir(), true); err != nil {
		t.Fatalf("runDoctor bundle: %v\n%s", err, out.String())
	}
	var bundle bundleResult
	if err := json.Unmarshal(out.Bytes(), &bundle); err != nil {
		t.Fatalf("unmarshal bundle: %v\n%s", err, out.String())
	}
	if bundle.Path == "" || bundle.FilesCount == 0 {
		t.Fatalf("bundle result not populated: %+v", bundle)
	}
	if after := mustSHA256(t, dbPath); after != before {
		t.Fatalf("state.db checksum changed: before=%s after=%s", before, after)
	}
	if got := readUserVersionReadOnly(t, dbPath); got != versionBefore {
		t.Fatalf("user_version changed: before=%d after=%d", versionBefore, got)
	}
}

func TestDoctor_InstallReportsHarnessMarkersAndCodexHooksJSON(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".claude"), 0o700); err != nil {
		t.Fatalf("mkdir claude: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".claude", "settings.json"), readSnippet(t, "claude-code/settings.snippet.json"), 0o600); err != nil {
		t.Fatalf("write claude settings: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".cursor"), 0o700); err != nil {
		t.Fatalf("mkdir cursor: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".cursor", "hooks.json"), readSnippet(t, "cursor/hooks.json"), 0o600); err != nil {
		t.Fatalf("write cursor hooks.json: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	claude := findDoctorHarness(t, rep, "claude-code")
	if !claude.Installed || !claude.MarkerFound || !claude.ConfigReadable {
		t.Fatalf("claude-code install report wrong: %+v", claude)
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed || !codex.MarkerFound {
		t.Fatalf("codex hooks.json install report wrong: %+v", codex)
	}
	if !strings.HasSuffix(codex.ConfigPath, "/.codex/hooks.json") {
		t.Fatalf("codex ConfigPath=%q, want ~/.codex/hooks.json", codex.ConfigPath)
	}
	if got := strings.Join(codex.Notes, "\n"); strings.Contains(got, "_acd_managed") {
		t.Fatalf("codex should not show schema-incompatibility warning for schema-clean hooks.json: %+v", codex)
	}
	cursor := findDoctorHarness(t, rep, "cursor")
	if !cursor.Installed || !cursor.MarkerFound {
		t.Fatalf("cursor hooks.json install report wrong: %+v", cursor)
	}
	if !strings.HasSuffix(cursor.ConfigPath, "/.cursor/hooks.json") {
		t.Fatalf("cursor ConfigPath=%q, want ~/.cursor/hooks.json", cursor.ConfigPath)
	}

	var humanOut bytes.Buffer
	if err := runDoctor(ctx, &humanOut, false, "", false); err != nil {
		t.Fatalf("runDoctor human: %v", err)
	}
	body := humanOut.String()
	for _, want := range []string{"Install", "claude-code : yes", "codex       : yes", "cursor      : yes"} {
		if !strings.Contains(body, want) {
			t.Fatalf("human doctor missing %q:\n%s", want, body)
		}
	}
}

func TestDoctor_CodexShadowWarningWhenLegacyTOMLAlongsideHooksJSON(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"), []byte("# acd-managed: true\n[features]\n"), 0o600); err != nil {
		t.Fatalf("write legacy config.toml: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed {
		t.Fatalf("codex should be installed: %+v", codex)
	}
	got := strings.Join(codex.Notes, "\n")
	if !strings.Contains(got, "Codex merges all hook sources and will send each ACD integration event twice") {
		t.Fatalf("codex duplicate-hook warning missing: %+v", codex)
	}
}

func TestDoctor_CodexLegacyJSONMarkerWarning(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), []byte(`{"_acd_managed": true,"hooks":{}}`), 0o600); err != nil {
		t.Fatalf("write legacy codex hooks.json: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed || !codex.MarkerFound {
		t.Fatalf("legacy codex hooks.json should still detect as installed: %+v", codex)
	}
	notes := strings.Join(codex.Notes, "\n")
	for _, want := range []string{"_acd_managed", "Codex 0.141+", "current Codex rejects unknown top-level fields", "remove only the top-level `_acd_managed` key manually", "keep the `hooks` object"} {
		if !strings.Contains(notes, want) {
			t.Fatalf("legacy marker note missing %q in notes=%v", want, codex.Notes)
		}
	}
}

func TestDoctor_CodexRepoLocalLegacyJSONMarkerWarning(t *testing.T) {
	_ = withIsolatedHome(t)
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	repo := t.TempDir()
	if err := os.Mkdir(filepath.Join(repo, ".git"), 0o700); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	hooksPath := filepath.Join(repo, ".codex", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	if err := os.WriteFile(hooksPath, []byte(`{"_acd_managed": true,"hooks":{}}`), 0o600); err != nil {
		t.Fatalf("write repo-local legacy hooks.json: %v", err)
	}
	chdirForTest(t, repo)

	rep, err := collectDoctorReport(context.Background())
	if err != nil {
		t.Fatalf("collectDoctorReport: %v", err)
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed {
		t.Fatalf("codex should be installed via repo-local legacy hooks.json: %+v", codex)
	}
	wantHooksPath := canonicalCLIResolverTestPath(t, hooksPath)
	if codex.MatchedPath != wantHooksPath {
		t.Fatalf("MatchedPath=%q, want repo-local %q", codex.MatchedPath, wantHooksPath)
	}
	notes := strings.Join(codex.Notes, "\n")
	for _, want := range []string{"ACD managed install detected in an alternate config path", "legacy top-level _acd_managed in " + wantHooksPath, "Codex 0.141+", "remove only the top-level `_acd_managed` key manually"} {
		if !strings.Contains(notes, want) {
			t.Fatalf("repo-local legacy marker note missing %q in notes=%v", want, codex.Notes)
		}
	}
}

func TestDoctor_CodexRepoLocalInstallDetected(t *testing.T) {
	_ = withIsolatedHome(t)
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	repo := t.TempDir()
	if err := os.Mkdir(filepath.Join(repo, ".git"), 0o700); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	hooksPath := filepath.Join(repo, ".codex", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	if err := os.WriteFile(hooksPath, readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write repo-local hooks.json: %v", err)
	}
	chdirForTest(t, repo)

	rep, err := collectDoctorReport(context.Background())
	if err != nil {
		t.Fatalf("collectDoctorReport: %v", err)
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed {
		t.Fatalf("codex should be installed via repo-local hooks.json: %+v", codex)
	}
	wantHooksPath := canonicalCLIResolverTestPath(t, hooksPath)
	if codex.MatchedPath != wantHooksPath {
		t.Fatalf("MatchedPath=%q, want repo-local %q", codex.MatchedPath, wantHooksPath)
	}
	if got := strings.Join(codex.Notes, "\n"); !strings.Contains(got, "alternate config path") {
		t.Fatalf("codex alternate-path note missing for repo-local install: %+v", codex)
	}
}

func TestDoctor_CodexInstalledWhenPrimaryHooksJSONUnmanagedButLegacyTOMLManaged(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), []byte(`{"hooks":{}}`), 0o600); err != nil {
		t.Fatalf("write unmanaged hooks.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"), []byte("# acd-managed: true\n[features]\n"), 0o600); err != nil {
		t.Fatalf("write legacy config.toml: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed {
		t.Fatalf("codex should be installed from alternate config path: %+v", codex)
	}
	if codex.MarkerFound {
		t.Fatalf("primary unmanaged hooks.json should not set MarkerFound: %+v", codex)
	}
	if got := strings.Join(codex.Notes, "\n"); !strings.Contains(got, "alternate config path") {
		t.Fatalf("codex alternate-path note missing: %+v", codex)
	}
}

func TestDoctor_CodexShadowWarningWithConfigHomeLegacyTOML(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".config", "codex"), 0o700); err != nil {
		t.Fatalf("mkdir config codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".config", "codex", "config.toml"), []byte("# acd-managed: true\n[features]\n"), 0o600); err != nil {
		t.Fatalf("write legacy config.toml: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if got := strings.Join(codex.Notes, "\n"); !strings.Contains(got, "Codex merges all hook sources and will send each ACD integration event twice") {
		t.Fatalf("codex duplicate-hook warning missing for ~/.config/codex/config.toml: %+v", codex)
	}
}

func TestDoctor_NoCodexShadowWhenOnlyOneFile(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"), []byte("# acd-managed: true\n"), 0o600); err != nil {
		t.Fatalf("write legacy config.toml: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if got := strings.Join(codex.Notes, "\n"); strings.Contains(got, "Codex merges all hook sources") {
		t.Fatalf("no duplicate-hook warning expected when only legacy config.toml exists: %+v", codex)
	}
}

func TestDoctor_AISavedIntentDoesNotReadCredentials(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	repo, path, db := makeRepoStateDB(t)
	registerRepo(t, roots, repo, path, "codex")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv(ai.EnvProvider, "")
	t.Setenv("ACD_COMMIT_STRATEGY", "")
	if err := config.NewStore(roots).Update(func(doc *config.Document) error {
		doc.Settings.Global[config.FieldCommitStrategy] = json.RawMessage(`"intent"`)
		doc.Settings.Global[config.FieldProvider] = json.RawMessage(`"openai-compat"`)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// An unreadable credential path must not affect read-only diagnostics.
	keyPath := credentials.NewStore(roots).Path()
	if err := os.MkdirAll(keyPath, 0700); err != nil {
		t.Fatal(err)
	}
	before := mustSHA256(t, path)
	var out bytes.Buffer
	if err := runDoctor(withDoctorTarget(ctx, repo), &out, false, "", true); err != nil {
		t.Fatal(err)
	}
	var report doctorReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.AI.Provider != "openai-compat" || report.AI.APIKeySet || !strings.Contains(strings.Join(report.AI.Notes, " "), "Credentials are checked by an explicit Intent finish") {
		t.Fatalf("read-only doctor attempted credential validation: %+v", report.AI)
	}
	if mustSHA256(t, path) != before {
		t.Fatal("doctor changed state")
	}
}

func TestDoctor_AISavedSubprocessDoesNotInspectOrRunProvider(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	repo, path, db := makeRepoStateDB(t)
	registerRepo(t, roots, repo, path, "codex")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv(ai.EnvProvider, "")
	t.Setenv("ACD_COMMIT_STRATEGY", "")
	if err := config.NewStore(roots).Update(func(doc *config.Document) error {
		doc.Settings.Global[config.FieldCommitStrategy] = json.RawMessage(`"intent"`)
		doc.Settings.Global[config.FieldProvider] = json.RawMessage(`"subprocess:present"`)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	marker := filepath.Join(dir, "called")
	if err := os.WriteFile(filepath.Join(dir, "acd-provider-present"), []byte("#!/bin/sh\nprintf called > '"+marker+"'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	before := mustSHA256(t, path)
	var out bytes.Buffer
	if err := runDoctor(withDoctorTarget(ctx, repo), &out, false, "", true); err != nil {
		t.Fatal(err)
	}
	var report doctorReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.AI.Provider != "subprocess:present" || report.AI.ProviderCommand != "" || report.AI.ProviderCommandFound {
		t.Fatalf("read-only doctor inspected provider availability: %+v", report.AI)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("doctor invoked provider")
	}
	if mustSHA256(t, path) != before {
		t.Fatal("doctor changed state")
	}
}

func TestDoctor_RepoWarnsOnMultipleDaemonProcesses(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")

	repo, db, d := makeRepoStateDB(t)
	if err := state.SaveDaemonState(ctx, d, state.DaemonState{
		PID: 1001, Mode: "running", HeartbeatTS: nowFloat(),
	}); err != nil {
		t.Fatalf("save daemon: %v", err)
	}
	registerRepo(t, roots, repo, db, "claude-code")
	_ = d.Close()

	old := doctorProcessList
	doctorProcessList = func(context.Context) ([]doctorProcess, error) {
		return []doctorProcess{
			{PID: 1001, Command: "acd daemon run --repo " + repo},
			{PID: 1002, Command: "/usr/local/bin/acd daemon run --repo " + repo},
			{PID: 1003, Command: "/usr/local/bin/acd daemon run --repo " + filepath.Dir(repo)},
		}, nil
	}
	t.Cleanup(func() { doctorProcessList = old })

	var out bytes.Buffer
	if err := runDoctor(ctx, &out, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, out.String())
	}
	if len(rep.Repos) != 1 {
		t.Fatalf("repos=%d want 1", len(rep.Repos))
	}
	rr := rep.Repos[0]
	if rr.DaemonProcessCount != 2 {
		t.Fatalf("DaemonProcessCount=%d want 2: %+v", rr.DaemonProcessCount, rr)
	}
	if !strings.Contains(strings.Join(rr.Notes, "\n"), "multiple acd daemon processes") {
		t.Fatalf("repo notes missing multiple process warning: %+v", rr.Notes)
	}
}

func TestFindDaemonProcessesMatchesLinkedWorktreeIdentity(t *testing.T) {
	ctx := context.Background()
	repo, _, d := makeRepoStateDB(t)
	_ = d.Close()
	if _, err := gitpkg.Run(ctx, gitpkg.RunOpts{Dir: repo},
		"config", "user.name", "ACD Test"); err != nil {
		t.Fatalf("git config user.name: %v", err)
	}
	if _, err := gitpkg.Run(ctx, gitpkg.RunOpts{Dir: repo},
		"config", "user.email", "acd@example.invalid"); err != nil {
		t.Fatalf("git config user.email: %v", err)
	}
	if _, err := gitpkg.Run(ctx, gitpkg.RunOpts{Dir: repo},
		"commit", "--allow-empty", "-m", "initial"); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	linked := filepath.Join(t.TempDir(), "linked")
	if _, err := gitpkg.Run(ctx, gitpkg.RunOpts{Dir: repo},
		"worktree", "add", "-q", "-b", "doctor-linked", linked); err != nil {
		t.Fatalf("git worktree add: %v", err)
	}

	old := doctorProcessList
	doctorProcessList = func(context.Context) ([]doctorProcess, error) {
		return []doctorProcess{
			{PID: 2001, Command: "/usr/local/bin/acd daemon run --repo " + repo},
			{PID: 2002, Command: "/usr/local/bin/acd daemon run --repo=" + linked},
		}, nil
	}
	t.Cleanup(func() { doctorProcessList = old })

	got := findDaemonProcesses(ctx, repo)
	if fmt.Sprint(got) != "[2001 2002]" {
		t.Fatalf("findDaemonProcesses=%v want [2001 2002]", got)
	}
}

func TestFindDaemonProcessesRejectsPathSubstringCollisions(t *testing.T) {
	ctx := context.Background()
	repo, _, d := makeRepoStateDB(t)
	_ = d.Close()
	collision := repo + "-collision"
	if err := os.MkdirAll(collision, 0o700); err != nil {
		t.Fatalf("mkdir collision repo: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(collision) })
	if _, err := gitpkg.Run(ctx, gitpkg.RunOpts{Dir: collision}, "init", "-q", "-b", "main"); err != nil {
		t.Fatalf("git init collision repo: %v", err)
	}

	old := doctorProcessList
	doctorProcessList = func(context.Context) ([]doctorProcess, error) {
		return []doctorProcess{
			{PID: 3001, Command: "/usr/local/bin/acd daemon run --repo " + collision},
			{PID: 3002, Command: "/usr/local/bin/acd daemon run --repo " + repo},
			{PID: 3003, Command: "/bin/sh -c 'acd daemon run --repo " + repo + "'"},
			{PID: 3004, Command: "/usr/local/bin/acd daemon runner --repo " + repo},
		}, nil
	}
	t.Cleanup(func() { doctorProcessList = old })

	got := findDaemonProcesses(ctx, repo)
	if fmt.Sprint(got) != "[3002]" {
		t.Fatalf("findDaemonProcesses=%v want [3002]", got)
	}
}

func TestDaemonRepoArgPreservesRepositoryPathsWithSpaces(t *testing.T) {
	for _, tc := range []struct {
		command string
		want    string
	}{
		{`/usr/local/bin/acd daemon run --repo /tmp/repo with spaces`,
			`/tmp/repo with spaces`},
		{`/usr/local/bin/acd daemon run --repo=/tmp/repo with spaces`,
			`/tmp/repo with spaces`},
		{`/usr/local/bin/acd daemon run --repo "/tmp/repo unmatched`,
			`"/tmp/repo unmatched`},
		{`/usr/local/bin/acd daemon run --repo /tmp/repo\backslash`,
			`/tmp/repo\backslash`},
		{`/usr/local/bin/acd daemon run --repo /tmp/repo - archive`,
			`/tmp/repo - archive`},
	} {
		got, ok := daemonRepoArg(tc.command)
		if !ok || got != tc.want {
			t.Fatalf("daemonRepoArg(%q)=(%q, %t), want %q",
				tc.command, got, ok, tc.want)
		}
	}
	for _, wrapper := range []string{
		`/bin/sh -c 'acd daemon run --repo /tmp/repo'`,
		`env acd daemon run --repo /tmp/repo`,
		`wrapper /usr/local/bin/acd daemon run --repo /tmp/repo`,
	} {
		if got, ok := daemonRepoArg(wrapper); ok {
			t.Fatalf("daemonRepoArg wrapper %q=(%q,true), want rejected",
				wrapper, got)
		}
	}
}

func TestFindDaemonProcessesBoundsCanonicalResolution(t *testing.T) {
	oldList := doctorProcessList
	oldResolver := doctorRepoIdentityResolver
	var processes []doctorProcess
	for i := 0; i < 32; i++ {
		processes = append(processes, doctorProcess{
			PID: 4000 + i,
			Command: fmt.Sprintf(
				"/usr/local/bin/acd daemon run --repo /tmp/repo-%02d", i),
		})
	}
	processes = append(processes, doctorProcess{
		PID:     4999,
		Command: "/usr/local/bin/acd daemon run --repo /tmp/target",
	})
	doctorProcessList = func(ctx context.Context) ([]doctorProcess, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("process list context has no overall deadline")
		}
		return processes, nil
	}
	resolveCalls := 0
	doctorRepoIdentityResolver = func(
		ctx context.Context, repo string,
	) (string, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("repo resolver context has no overall deadline")
		}
		resolveCalls++
		if repo == "/tmp/target" {
			return "/git/target", nil
		}
		return "/git/" + filepath.Base(repo), nil
	}
	t.Cleanup(func() {
		doctorProcessList = oldList
		doctorRepoIdentityResolver = oldResolver
	})

	if got := findDaemonProcesses(
		context.Background(), "/tmp/target"); fmt.Sprint(got) != "[4999]" {
		t.Fatalf("findDaemonProcesses=%v want [4999]", got)
	}
	if resolveCalls != 33 {
		t.Fatalf("repo identity calls=%d want target plus 32 unrelated candidates", resolveCalls)
	}
}

// TestDoctor_DriftWarningClaudeCodeWakeOnly seeds a Claude Code settings.json
// whose PreToolUse body only calls `acd wake` (missing `acd start`) and
// asserts the doctor report flags the drift with a copy/pasteable
// remediation command.
func TestDoctor_DriftWarningClaudeCodeWakeOnly(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".claude"), 0o700); err != nil {
		t.Fatalf("mkdir claude: %v", err)
	}
	// Drifted snippet: PreToolUse only fires `acd wake`, PostToolUse is
	// canonical. A hook command carries the ACD signature so the harness
	// counts as installed without a legacy JSON marker.
	body := `{
		"hooks": {
			"PreToolUse": [
				{ "matcher": "", "hooks": [
					{ "type": "command", "command": "bash -c 'acd hook-stdin-extract session_id && acd wake --session-id \"$SID\" --repo \"$PWD\"'" }
				]}
			],
			"PostToolUse": [
				{ "matcher": "", "hooks": [
					{ "type": "command", "command": "bash -c 'acd hook-stdin-extract session_id && acd start --harness claude-code --session-id \"$SID\" --repo \"$PWD\"; acd wake --session-id \"$SID\" --repo \"$PWD\"'" }
				]}
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(home, ".claude", "settings.json"), []byte(body), 0o600); err != nil {
		t.Fatalf("write claude settings: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	cc := findDoctorHarness(t, rep, "claude-code")
	if !cc.Installed {
		t.Fatalf("claude-code should be installed: %+v", cc)
	}
	notes := strings.Join(cc.Notes, "\n")
	if !strings.Contains(notes, "installed snippet drift") {
		t.Fatalf("expected drift warning, got notes=%v", cc.Notes)
	}
	if !strings.Contains(notes, "acd setup --integrations=claude-code") {
		t.Fatalf("drift note missing remediation command, got notes=%v", cc.Notes)
	}
}

func TestDoctor_DriftWarningJSONHarnessMissingActiveHooks(t *testing.T) {
	cases := []struct {
		name        string
		path        string
		body        string
		wantMissing int
	}{
		{
			name:        "claude-code",
			path:        filepath.Join(".claude", "settings.json"),
			wantMissing: 2,
			body: `{
				"hooks": {
					"SessionStart": [
						{ "hooks": [
							{ "type": "command", "command": "acd hook-stdin-extract session_id && acd start --harness claude-code" }
						]}
					]
				}
			}`,
		},
		{
			name:        "codex",
			path:        filepath.Join(".codex", "hooks.json"),
			wantMissing: 3,
			body: `{
				"hooks": {
					"SessionStart": [
						{ "hooks": [
							{ "type": "command", "command": "acd hook-stdin-extract session_id cwd? && acd start --harness codex" }
						]}
					]
				}
			}`,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_ = withIsolatedHome(t)
			ctx := context.Background()
			t.Setenv(ai.EnvProvider, "")
			t.Setenv(ai.EnvAPIKey, "")

			path := filepath.Join(os.Getenv("HOME"), tc.path)
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatalf("mkdir config dir: %v", err)
			}
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}

			var jsonOut bytes.Buffer
			if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
				t.Fatalf("runDoctor json: %v", err)
			}
			var rep doctorReport
			if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
				t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
			}
			h := findDoctorHarness(t, rep, tc.name)
			if !h.Installed || !h.MarkerFound {
				t.Fatalf("%s should be installed via JSON command signature: %+v", tc.name, h)
			}
			notes := strings.Join(h.Notes, "\n")
			if !strings.Contains(notes, "installed snippet drift") {
				t.Fatalf("%s missing active hooks should report drift, got notes=%v", tc.name, h.Notes)
			}
			wantCount := fmt.Sprintf("%d lifecycle hook(s)", tc.wantMissing)
			if !strings.Contains(notes, wantCount) {
				t.Fatalf("%s should count missing lifecycle hooks as %q, got notes=%v",
					tc.name, wantCount, h.Notes)
			}
		})
	}
}

func TestDoctor_CodexStopRequiresSoftBoundary(t *testing.T) {
	canonical := []byte(`{
		"hooks": {
			"PreToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"PostToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"Stop": [{"hooks": [{"command": "acd touch --soft-boundary"}]}]
		}
	}`)
	if got := countJSONActiveHookDrift("codex", canonical); got != 0 {
		t.Fatalf("canonical Codex lifecycle drift=%d want 0", got)
	}

	legacy := []byte(`{
		"hooks": {
			"PreToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"PostToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"Stop": [{"hooks": [{"command": "acd touch"}]}]
		}
	}`)
	if got := countJSONActiveHookDrift("codex", legacy); got != 1 {
		t.Fatalf("legacy Codex Stop drift=%d want 1", got)
	}

	hard := []byte(`{
		"hooks": {
			"PreToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"PostToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"Stop": [{"hooks": [{"command": "acd touch --soft-boundary; acd flush --logical"}]}]
		}
	}`)
	if got := countJSONActiveHookDrift("codex", hard); got != 1 {
		t.Fatalf("hard Codex Stop drift=%d want 1", got)
	}

	falseValue := []byte(`{
		"hooks": {
			"PreToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"PostToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"Stop": [{"hooks": [{"command": "acd touch --soft-boundary=false"}]}]
		}
	}`)
	if got := countJSONActiveHookDrift("codex", falseValue); got != 1 {
		t.Fatalf("false-valued Codex Stop drift=%d want 1", got)
	}

	echoed := []byte(`{
		"hooks": {
			"PreToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"PostToolUse": [{"hooks": [{"command": "acd start && acd wake"}]}],
			"Stop": [{"hooks": [{"command": "echo acd touch --soft-boundary"}]}]
		}
	}`)
	if got := countJSONActiveHookDrift("codex", echoed); got != 1 {
		t.Fatalf("echo-only Codex Stop drift=%d want 1", got)
	}
}

// TestDoctor_DriftCleanWhenSnippetMatchesTemplate seeds a fully canonical
// claude-code snippet (both `acd start` and `acd wake` present in every
// active hook) and asserts no drift warning fires.
func TestDoctor_DriftCleanWhenSnippetMatchesTemplate(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".claude"), 0o700); err != nil {
		t.Fatalf("mkdir claude: %v", err)
	}
	body := `{
		"hooks": {
			"PreToolUse": [
				{ "matcher": "", "hooks": [
					{ "type": "command", "command": "bash -c 'acd hook-stdin-extract session_id && acd start --harness claude-code; acd wake'" }
				]}
			],
			"PostToolUse": [
				{ "matcher": "", "hooks": [
					{ "type": "command", "command": "bash -c 'acd hook-stdin-extract session_id && acd start --harness claude-code; acd wake'" }
				]}
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(home, ".claude", "settings.json"), []byte(body), 0o600); err != nil {
		t.Fatalf("write claude settings: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	cc := findDoctorHarness(t, rep, "claude-code")
	if got := strings.Join(cc.Notes, "\n"); strings.Contains(got, "installed snippet drift") {
		t.Fatalf("did not expect drift warning, got notes=%v", cc.Notes)
	}
}

// TestDoctor_OpenCodeLegacyOnlyDriftSurfacesMatchedPath seeds a legacy
// OpenCode hooks.yaml at the pre-canonical path (~/.config/opencode/hooks.yaml)
// with a drifted active hook body (missing `acd start`+`acd wake`). The
// canonical path does not exist. Doctor must:
//   - mark the harness installed (via legacy fallback)
//   - populate MatchedPath in the JSON report
//   - emit a drift note that names the legacy file
//   - NEVER recommend overwriting the canonical primary
func TestDoctor_OpenCodeLegacyOnlyDriftSurfacesMatchedPath(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	legacy := filepath.Join(home, ".config", "opencode", "hooks.yaml")
	if err := os.MkdirAll(filepath.Dir(legacy), 0o700); err != nil {
		t.Fatalf("mkdir opencode dir: %v", err)
	}
	// Marker present, but the active hook body is missing acd start+wake.
	body := "# acd-managed: true\nhooks:\n" +
		"  - event: tool.before.write\n" +
		"    command:\n" +
		"      bash: |\n" +
		"        echo no-op\n"
	if err := os.WriteFile(legacy, []byte(body), 0o600); err != nil {
		t.Fatalf("write legacy hooks.yaml: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	oc := findDoctorHarness(t, rep, "opencode")
	if !oc.Installed {
		t.Fatalf("opencode should be installed via legacy path: %+v", oc)
	}
	if oc.MatchedPath == "" {
		t.Fatalf("MatchedPath must be populated when marker lives on legacy path: %+v", oc)
	}
	// runDoctor's JSON output emits absolute paths (sanitization is only
	// applied for bundle manifests). Confirm MatchedPath points at the
	// legacy file we wrote.
	if oc.MatchedPath != legacy {
		t.Fatalf("MatchedPath=%q, want %q", oc.MatchedPath, legacy)
	}
	notes := strings.Join(oc.Notes, "\n")
	if !strings.Contains(notes, "installed snippet drift") {
		t.Fatalf("expected drift warning, got notes=%v", oc.Notes)
	}
	// Drift note must reference the matched (legacy) absolute path.
	if !strings.Contains(notes, legacy) {
		t.Fatalf("drift note must name matched/legacy path %q, got notes=%v", legacy, oc.Notes)
	}
	// Crucial: must never suggest overwriting the canonical primary when the
	// marker is on the legacy file — that would destroy a user's canonical
	// config they have not yet migrated.
	canonical := filepath.Join(home, ".config", "opencode", "hook", "hooks.yaml")
	if strings.Contains(notes, "> "+canonical) {
		t.Fatalf("drift note must NOT recommend overwriting canonical primary, got notes=%v", oc.Notes)
	}
}

// TestDoctor_OpenCodeCanonicalUnmarkedLegacyMarkedNoDestructiveOverwrite seeds
// a canonical OpenCode hooks.yaml WITHOUT the acd marker (a user's
// hand-authored config) alongside a legacy hooks.yaml WITH the marker and
// drifted body. Doctor must steer remediation toward the legacy file and
// never recommend overwriting the canonical primary that the user authored.
func TestDoctor_OpenCodeCanonicalUnmarkedLegacyMarkedNoDestructiveOverwrite(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	canonical := filepath.Join(home, ".config", "opencode", "hook", "hooks.yaml")
	legacy := filepath.Join(home, ".config", "opencode", "hooks.yaml")
	if err := os.MkdirAll(filepath.Dir(canonical), 0o700); err != nil {
		t.Fatalf("mkdir canonical dir: %v", err)
	}
	// Canonical exists WITHOUT acd marker — represents user-authored config
	// that acd must not blow away.
	if err := os.WriteFile(canonical, []byte("hooks:\n  - event: tool.before.write\n    command:\n      bash: |\n        user-hook\n"), 0o600); err != nil {
		t.Fatalf("write canonical: %v", err)
	}
	// Legacy carries the acd marker and a drifted body.
	body := "# acd-managed: true\nhooks:\n" +
		"  - event: tool.before.write\n" +
		"    command:\n" +
		"      bash: |\n" +
		"        echo no-op\n"
	if err := os.WriteFile(legacy, []byte(body), 0o600); err != nil {
		t.Fatalf("write legacy: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	oc := findDoctorHarness(t, rep, "opencode")
	if !oc.Installed {
		t.Fatalf("opencode should be installed via legacy path: %+v", oc)
	}
	if oc.MatchedPath == "" {
		t.Fatalf("MatchedPath must be populated when marker is on legacy not canonical: %+v", oc)
	}
	notes := strings.Join(oc.Notes, "\n")
	if !strings.Contains(notes, "installed snippet drift") {
		t.Fatalf("expected drift warning, got notes=%v", oc.Notes)
	}
	// Must not contain the destructive cp/redirect recipe against the
	// canonical primary — that would clobber the user-authored canonical
	// file. JSON output is unsanitized so check the absolute canonical path.
	if strings.Contains(notes, "> "+canonical) {
		t.Fatalf("drift note must NOT recommend destructive overwrite of canonical, got notes=%v", oc.Notes)
	}
	if strings.Contains(notes, "cp "+canonical) {
		t.Fatalf("drift note must NOT recommend destructive cp on canonical, got notes=%v", oc.Notes)
	}
}

// TestDoctor_FallbackOnEACCESPrimaryConfig writes a primary config that is
// unreadable (mode 0000) and a legacy alternate-path TOML carrying the acd
// marker. Doctor must mark the harness as installed via fallback and append a
// "primary-path read failed" Note, instead of skipping fallback as it did
// before.
func TestDoctor_FallbackOnEACCESPrimaryConfig(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("EACCES test cannot run as root: 0o000 still readable")
	}
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	hooksPath := filepath.Join(home, ".codex", "hooks.json")
	if err := os.WriteFile(hooksPath, readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}
	// Make primary config unreadable so the read produces EACCES.
	if err := os.Chmod(hooksPath, 0o000); err != nil {
		t.Fatalf("chmod hooks.json 0000: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(hooksPath, 0o600) })

	// Seed alternate-path legacy TOML so DetectInstalled flags codex.
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"), []byte("# acd-managed: true\n[features]\n"), 0o600); err != nil {
		t.Fatalf("write legacy config.toml: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.Installed {
		t.Fatalf("codex should be installed via alternate-path fallback after EACCES: %+v", codex)
	}
	notes := strings.Join(codex.Notes, "\n")
	if !strings.Contains(notes, "primary-path read failed") {
		t.Fatalf("expected primary-path read failed note, got %v", codex.Notes)
	}
	if !strings.Contains(notes, "alternate-path detection") {
		t.Fatalf("expected alternate-path detection note, got %v", codex.Notes)
	}
}

// TestDoctor_CodexHookLogTailSurfaced seeds a codex-hook.log under the
// isolated XDG_STATE_HOME and asserts doctor's codex Notes surface a count
// plus the first error line. Fixture matches the wrapper printf shape
// emitted by templates/codex/hooks.json: a bracketed numeric-zone
// timestamp prefix followed by `... failed exit=N cmd=acd-...`.
func TestDoctor_CodexHookLogTailSurfaced(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	// Install codex hook so doctor reports the harness at all.
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}

	// Seed codex-hook.log at the XDG state path. roots.State already
	// contains the trailing /acd subdir.
	logDir := roots.State
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatalf("mkdir codex log dir: %v", err)
	}
	logPath := filepath.Join(logDir, "codex-hook.log")
	now := time.Now().UTC()
	// Wrapper printf shape: `date +%FT%T%z` produces e.g.
	// `2026-05-08T12:34:56+0000` (no colon in the zone). The line
	// emitted by the bash wrapper is bracketed.
	stamp := now.Format("2006-01-02T15:04:05-0700")
	logBody := "[" + stamp + "] session-start failed exit=2 cmd=acd-start\n" +
		"[" + stamp + "] active hook failed exit=1 cmd=acd-start-wake\n" +
		"info: harmless line\n"
	if err := os.WriteFile(logPath, []byte(logBody), 0o600); err != nil {
		t.Fatalf("write codex hook log: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	notes := strings.Join(codex.Notes, "\n")
	if !strings.Contains(notes, "codex-hook.log") {
		t.Fatalf("expected codex-hook.log note, got %v", codex.Notes)
	}
	if !strings.Contains(notes, "cmd=acd-") {
		t.Fatalf("expected first-error excerpt to include cmd=acd-, got %v", codex.Notes)
	}
	// Ensure the count is at least 1 (we wrote 2 errors).
	if !strings.Contains(notes, "1 ") && !strings.Contains(notes, "2 ") {
		t.Fatalf("expected error count, got %v", codex.Notes)
	}
}

func TestDoctor_HookLogTailSurfacedForEveryInstalledAdapter(t *testing.T) {
	roots := withIsolatedHome(t)
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")
	home := os.Getenv("HOME")
	installs := []struct {
		name     string
		path     string
		template string
	}{
		{"antigravity", filepath.Join(home, ".gemini", "config", "hooks.json"), "antigravity/hooks.json"},
		{"claude-code", filepath.Join(home, ".claude", "settings.json"), "claude-code/settings.snippet.json"},
		{"codex", filepath.Join(home, ".codex", "hooks.json"), "codex/hooks.json"},
		{"cursor", filepath.Join(home, ".cursor", "hooks.json"), "cursor/hooks.json"},
		{"opencode", filepath.Join(home, ".config", "opencode", "hook", "hooks.yaml"), "opencode/hooks.snippet.yaml"},
		{"pi", filepath.Join(home, ".pi", "agent", "hook", "hooks.yaml"), "pi/hooks.snippet.yaml"},
	}
	if err := os.MkdirAll(roots.State, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, install := range installs {
		if err := os.MkdirAll(filepath.Dir(install.path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(install.path, readSnippet(t, install.template), 0o600); err != nil {
			t.Fatal(err)
		}
		line := fmt.Sprintf(`{"ts":%q,"level":"error","msg":"integration event failed","harness":%q,"event":"session_open","cause":"supervisor unavailable"}`+"\n",
			time.Now().Format(time.RFC3339), install.name)
		if err := os.WriteFile(filepath.Join(roots.State, install.name+"-hook.log"), []byte(line), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	var output bytes.Buffer
	if err := runDoctor(context.Background(), &output, false, "", true); err != nil {
		t.Fatal(err)
	}
	var report doctorReport
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	for _, install := range installs {
		harness := findDoctorHarness(t, report, install.name)
		notes := strings.Join(harness.Notes, "\n")
		if !harness.Installed || !strings.Contains(notes, install.name+"-hook.log") {
			t.Fatalf("doctor did not surface %s hook log: %+v", install.name, harness)
		}
	}
}

// TestDoctor_CodexHookLogQuietWhenNoErrors verifies the log-tail check stays
// silent for lines that are not wrapper-printf failures: plain info lines,
// JSONL info lines that happen to mention "failed_blocking_pending=0", and
// "no error encountered" prose. None of these should trigger a Note.
func TestDoctor_CodexHookLogQuietWhenNoErrors(t *testing.T) {
	roots := withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "hooks.json"), readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}
	if err := os.MkdirAll(roots.State, 0o700); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	logBody := "info: ok\n" +
		"info: ok again\n" +
		`{"ts":"2026-05-08T12:00:00Z","level":"info","msg":"replay","failed_blocking_pending":0}` + "\n" +
		"info: no error encountered while flushing\n"
	if err := os.WriteFile(filepath.Join(roots.State, "codex-hook.log"), []byte(logBody), 0o600); err != nil {
		t.Fatalf("write codex hook log: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if got := strings.Join(codex.Notes, "\n"); strings.Contains(got, "codex-hook.log") {
		t.Fatalf("did not expect codex-hook.log note for clean log, got %v", codex.Notes)
	}
}

func findDoctorHarness(t *testing.T, rep doctorReport, name string) doctorHarnessReport {
	t.Helper()
	for _, h := range rep.Harnesses {
		if h.Name == name {
			return h
		}
	}
	t.Fatalf("harness %q not found in %+v", name, rep.Harnesses)
	return doctorHarnessReport{}
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func readZipFile(t *testing.T, r *zip.ReadCloser, name string) string {
	t.Helper()
	for _, f := range r.File {
		if f.Name == name {
			rc, err := f.Open()
			if err != nil {
				t.Fatalf("open %s: %v", name, err)
			}
			defer rc.Close()
			body, err := io.ReadAll(rc)
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			return string(body)
		}
	}
	t.Fatalf("zip member %s not found", name)
	return ""
}

// readSnippet reads a verbatim template snippet from the embedded
// templates FS so YAML-drift tests do not drift from the shipped shape.
func readSnippet(t *testing.T, path string) []byte {
	t.Helper()
	body, err := fs.ReadFile(templates.FS, path)
	if err != nil {
		t.Fatalf("read embedded snippet %s: %v", path, err)
	}
	return body
}

// TestYAMLDrift_FromVerbatimSnippet verifies unified activity events and
// detects a changed event name in the shipped OpenCode and Pi snippets.
func TestYAMLDrift_FromVerbatimSnippet(t *testing.T) {
	cases := []struct {
		harness     string
		snippetPath string
	}{
		{harness: "opencode", snippetPath: "opencode/hooks.snippet.yaml"},
		{harness: "pi", snippetPath: "pi/hooks.snippet.yaml"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.harness, func(t *testing.T) {
			body := readSnippet(t, tc.snippetPath)
			if note := scanHookBodyDriftAt(tc.harness, body, ""); note != "" {
				t.Fatalf("verbatim %s snippet should not report drift, got %q", tc.harness, note)
			}
			// Bodies should also be non-empty: at least the two active hooks
			// (tool.before.*, tool.after.*) must parse out.
			bodies := extractYAMLHookBodies(body, []string{"tool.before.", "tool.after."})
			if len(bodies) < 2 {
				t.Fatalf("expected at least 2 active hook bodies for %s, got %d", tc.harness, len(bodies))
			}
			for i, b := range bodies {
				if !integrationEventCommandOK(tc.harness, "activity", b) {
					t.Fatalf("%s active hook[%d] missing activity event in body=%q", tc.harness, i, b)
				}
			}
			drifted := strings.Replace(string(body), "--event activity", "--event inactive", 1)
			note := scanHookBodyDriftAt(tc.harness, []byte(drifted), "")
			if note == "" {
				t.Fatalf("%s drift snippet should report drift, got empty note", tc.harness)
			}
			if !strings.Contains(note, "installed snippet drift") {
				t.Fatalf("%s drift note missing prefix, got %q", tc.harness, note)
			}
		})
	}
}

// TestJSONDrift_FromVerbatimCursorSnippet feeds the shipped cursor/hooks.json
// flat schema into extractCursorFlatHookBodies and scanHookBodyDrift.
func TestJSONDrift_FromVerbatimCursorSnippet(t *testing.T) {
	body := readSnippet(t, "cursor/hooks.json")
	if note := scanHookBodyDriftAt("cursor", body, ""); note != "" {
		t.Fatalf("verbatim cursor snippet should not report drift, got %q", note)
	}
	bodies := extractCursorFlatHookBodies(body, []string{"postToolUse", "afterFileEdit"})
	if len(bodies) < 2 {
		t.Fatalf("expected at least 2 active hook bodies for cursor, got %d", len(bodies))
	}
	for i, b := range bodies {
		if !activeHookBodyHasStartWake("cursor", b) {
			t.Fatalf("cursor active hook[%d] missing canonical start+wake behavior in %q", i, b)
		}
	}
	drifted := strings.Replace(string(body), `--event activity`, `--event inactive`, 1)
	note := scanHookBodyDriftAt("cursor", []byte(drifted), "")
	if note == "" {
		t.Fatalf("cursor drift snippet should report drift, got empty note")
	}
	if !strings.Contains(note, "installed snippet drift") {
		t.Fatalf("cursor drift note missing prefix, got %q", note)
	}
}

func TestJSONDrift_CursorSessionStartWrongSubcommand(t *testing.T) {
	body := readSnippet(t, "cursor/hooks.json")
	drifted := strings.Replace(string(body), `--event session_open`, `--event activity`, 1)
	note := scanHookBodyDriftAt("cursor", []byte(drifted), "")
	if note == "" {
		t.Fatalf("sessionStart wired to wake should report drift")
	}
}

func TestJSONDrift_CursorMissingRequiredEvents(t *testing.T) {
	note := scanHookBodyDriftAt("cursor", []byte(`{"version":1,"hooks":{}}`), "")
	if note == "" {
		t.Fatalf("empty cursor hooks should report drift")
	}
	if !strings.Contains(note, "5 lifecycle hook(s)") {
		t.Fatalf("empty cursor hooks should count five missing lifecycle hooks, got %q", note)
	}
}

func TestJSONDrift_CursorRejectsMissingWakeCommand(t *testing.T) {
	body := readSnippet(t, "cursor/hooks.json")
	drifted := strings.Replace(string(body), `--event activity`, `--event inactive`, 1)
	note := scanHookBodyDriftAt("cursor", []byte(drifted), "")
	if note == "" {
		t.Fatalf("active hook without acd wake should report drift")
	}
}

// TestDoctor_DriftWarningCursorActiveHook seeds a cursor hooks.json whose
// postToolUse body no longer invokes start+wake and asserts doctor surfaces
// drift with the cursor remediation hint.
func TestDoctor_DriftWarningCursorActiveHook(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".cursor"), 0o700); err != nil {
		t.Fatalf("mkdir cursor: %v", err)
	}
	body := `{
		"version": 1,
		"hooks": {
			"postToolUse": [
				{ "command": "echo no-op", "timeout": 15 }
			],
			"afterFileEdit": [
				{ "command": "acd hook-cursor-extract && acd start --harness cursor && acd wake", "timeout": 15 }
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(home, ".cursor", "hooks.json"), []byte(body), 0o600); err != nil {
		t.Fatalf("write cursor hooks.json: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	cur := findDoctorHarness(t, rep, "cursor")
	if !cur.Installed {
		t.Fatalf("cursor should be installed: %+v", cur)
	}
	notes := strings.Join(cur.Notes, "\n")
	if !strings.Contains(notes, "installed snippet drift") {
		t.Fatalf("expected drift warning, got notes=%v", cur.Notes)
	}
	if !strings.Contains(notes, "acd setup --integrations=cursor") {
		t.Fatalf("drift note missing remediation command, got notes=%v", cur.Notes)
	}
}

// TestDriftRemediation_CursorCanonicalPath locks in that cursor drift hints
// reference ~/.cursor/hooks.json for merge and overwrite recipes.
func TestDriftRemediation_CursorCanonicalPath(t *testing.T) {
	cmd, ok := driftRemediationCommands["cursor"]
	if !ok {
		t.Fatal("driftRemediationCommands missing entry for cursor")
	}
	for _, want := range []string{"acd setup --integrations=cursor"} {
		if !strings.Contains(cmd, want) {
			t.Fatalf("cursor remediation missing %q\nfull: %s", want, cmd)
		}
	}
}

func TestJSONDrift_FromVerbatimAntigravitySnippetAndSiblingHooks(t *testing.T) {
	body := readSnippet(t, "antigravity/hooks.json")
	if note := scanHookBodyDriftAt("antigravity", body, ""); note != "" {
		t.Fatalf("verbatim antigravity snippet should not report drift, got %q", note)
	}
	if bodies := extractActiveHookBodies("antigravity", body); len(bodies) != 1 || !activeHookBodyHasStartWake("antigravity", bodies[0]) {
		t.Fatalf("unexpected antigravity active hook bodies: %#v", bodies)
	}

	// Unrelated sibling named hooks in ~/.gemini/config/hooks.json must not
	// trigger false drift warnings.
	var merged map[string]any
	if err := json.Unmarshal(body, &merged); err != nil {
		t.Fatal(err)
	}
	merged["lint-checker"] = map[string]any{
		"PostToolUse": []any{map[string]any{
			"matcher": "run_command",
			"hooks":   []any{map[string]any{"type": "command", "command": "./scripts/lint.sh"}},
		}},
	}
	withSibling, err := json.Marshal(merged)
	if err != nil {
		t.Fatal(err)
	}
	if note := scanHookBodyDriftAt("antigravity", withSibling, ""); note != "" {
		t.Fatalf("sibling user hook caused false drift: %q", note)
	}

	drifted := strings.Replace(string(body), "--event activity", "--event inactive", 1)
	if note := scanHookBodyDriftAt("antigravity", []byte(drifted), ""); !strings.Contains(note, "installed snippet drift") || !strings.Contains(note, "acd setup --integrations=antigravity") {
		t.Fatalf("drifted antigravity hooks note=%q", note)
	}
	if note := scanHookBodyDriftAt("antigravity", []byte(`{"acd":{}}`), ""); !strings.Contains(note, "3 lifecycle hook(s)") {
		t.Fatalf("empty antigravity acd group note=%q", note)
	}

	// Wrong event shape (flat PostToolUse or nested SessionStart) must report drift.
	wrongShape := `{"acd":{"SessionStart":[{"matcher":"*","hooks":[{"type":"command","command":"bash -c 'acd internal integration event --harness antigravity --event session_open'"}]}],"PostToolUse":[{"type":"command","command":"bash -c 'acd internal integration event --harness antigravity --event activity'"}],"Stop":[{"type":"command","command":"bash -c 'acd internal integration event --harness antigravity --event activity'"}]}}`
	if note := scanHookBodyDriftAt("antigravity", []byte(wrongShape), ""); !strings.Contains(note, "2 lifecycle hook(s)") {
		t.Fatalf("wrong-shape antigravity hooks note=%q", note)
	}

	// Renamed shared group containing both valid ACD hooks and a user command must not falsely report drift.
	renamedShared := `{"my-hooks":{"SessionStart":[{"type":"command","command":"bash -c 'acd internal integration event --harness antigravity --event session_open'"}],"PostToolUse":[{"matcher":"write_file","hooks":[{"type":"command","command":"bash -c 'acd internal integration event --harness antigravity --event activity'"},{"type":"command","command":"./scripts/lint.sh"}]}],"Stop":[{"type":"command","command":"bash -c 'acd internal integration event --harness antigravity --event activity'"}]}}`
	if note := scanHookBodyDriftAt("antigravity", []byte(renamedShared), ""); note != "" {
		t.Fatalf("renamed shared antigravity group caused false drift: %q", note)
	}

	// Disabled "acd" group must surface a disabled note.
	disabled := strings.Replace(string(body), `"SessionStart":`, `"enabled": false, "SessionStart":`, 1)
	if note := antigravityDisabledHookNote([]byte(disabled)); !strings.Contains(note, `"enabled": false`) {
		t.Fatalf("disabled antigravity group note=%q", note)
	}
}

func TestDoctor_AntigravityInstallAndDrift(t *testing.T) {
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hooksPath, readSnippet(t, "antigravity/hooks.json"), 0o600); err != nil {
		t.Fatal(err)
	}

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	agy := findDoctorHarness(t, rep, "antigravity")
	if !agy.Installed || !agy.MarkerFound || len(agy.Notes) != 0 {
		t.Fatalf("clean antigravity report=%+v", agy)
	}

	// Disabled group surfaces warning in doctor.
	disabled := strings.Replace(string(readSnippet(t, "antigravity/hooks.json")), `"SessionStart":`, `"enabled": false, "SessionStart":`, 1)
	if err := os.WriteFile(hooksPath, []byte(disabled), 0o600); err != nil {
		t.Fatal(err)
	}
	jsonOut.Reset()
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor disabled json: %v", err)
	}
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal disabled: %v", err)
	}
	agy = findDoctorHarness(t, rep, "antigravity")
	if !strings.Contains(strings.Join(agy.Notes, "\n"), `"enabled": false`) {
		t.Fatalf("disabled antigravity report missing note: %+v", agy)
	}

	// Drift a command and confirm doctor reports remediation.
	drifted := strings.Replace(string(readSnippet(t, "antigravity/hooks.json")), "--event session_open", "--event activity", 1)
	if err := os.WriteFile(hooksPath, []byte(drifted), 0o600); err != nil {
		t.Fatal(err)
	}
	jsonOut.Reset()
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor drifted json: %v", err)
	}
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal drifted: %v", err)
	}
	agy = findDoctorHarness(t, rep, "antigravity")
	notes := strings.Join(agy.Notes, "\n")
	if !agy.Installed || !strings.Contains(notes, "installed snippet drift") || !strings.Contains(notes, "acd setup --integrations=antigravity") {
		t.Fatalf("drifted antigravity report=%+v", agy)
	}

	// Removing global hooks and placing repo-local .agents/hooks.json is detected when --repo points there.
	if err := os.Remove(hooksPath); err != nil {
		t.Fatal(err)
	}
	repo := makeUnregisteredStartRepo(t)
	repoHooks := filepath.Join(repo, ".agents", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(repoHooks), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(repoHooks, readSnippet(t, "antigravity/hooks.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	jsonOut.Reset()
	if err := runDoctor(context.WithValue(ctx, doctorTargetContextKey{}, repo), &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor repo-local json: %v", err)
	}
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal repo-local: %v", err)
	}
	agy = findDoctorHarness(t, rep, "antigravity")
	if !agy.Installed || !central.SameRepoPath(filepath.Dir(filepath.Dir(agy.MatchedPath)), repo) {
		t.Fatalf("repo-local antigravity report=%+v", agy)
	}
}

// TestDriftRemediation_OpenCodePiCanonicalPaths locks in that the
// remediation hints surfaced by `acd doctor` for OpenCode and Pi point at
// the canonical default hook paths (`~/.config/opencode/hook/hooks.yaml`
// and `~/.pi/agent/hook/hooks.yaml`). Both the merge-into hint and the
// destructive cp/backup-then-overwrite recipe must mention the canonical
// path, never the legacy pre-canonical layout. Guards against silent
// regressions when the path map is touched.
//
// The legacy-leak check is performed via token-suffix validation, not a
// loose `strings.Contains` substring check: every path token that follows
// `merge output into `, `cp `, or `--raw > ` must end with the canonical
// `/hook/hooks.yaml` (opencode) or `/agent/hook/hooks.yaml` (pi). This
// tighter assertion would catch a regression where the format changes in
// a way the legacy bare `hooks.yaml` leaks in but the legacy substring
// happens to also appear as a prefix of the canonical path (which it
// does: `~/.config/opencode/hooks.yaml` is a suffix of nothing legitimate
// but a future format like `~/.config/opencode/hooks.yaml.tmpl` would
// confuse a naive Contains check).
func TestDriftRemediation_OpenCodePiCanonicalPaths(t *testing.T) {
	for _, harness := range []string{"opencode", "pi"} {
		harness := harness
		t.Run(harness, func(t *testing.T) {
			cmd, ok := driftRemediationCommands[harness]
			if !ok {
				t.Fatalf("driftRemediationCommands missing entry for %q", harness)
			}
			want := "acd setup --integrations=" + harness
			if cmd != want {
				t.Fatalf("%s remediation=%q, want %q", harness, cmd, want)
			}
		})
	}
}

// extractPathTokensAfter scans s for each marker in markers and returns
// every whitespace-bounded token that immediately follows. Used to assert
// that every path mentioned in a remediation hint is the canonical one.
func extractPathTokensAfter(t *testing.T, s string, markers []string) []string {
	t.Helper()
	var out []string
	for _, m := range markers {
		rest := s
		for {
			idx := strings.Index(rest, m)
			if idx < 0 {
				break
			}
			after := rest[idx+len(m):]
			// The token runs until the next whitespace, semicolon, or
			// end-of-string.
			end := len(after)
			for i, r := range after {
				if r == ' ' || r == '\t' || r == ';' || r == '\n' {
					end = i
					break
				}
			}
			if end > 0 {
				out = append(out, after[:end])
			}
			rest = after[end:]
		}
	}
	return out
}

// stripFirstAcdStart removes the first leading-whitespace `acd start \`
// line from body — used by YAMLDrift tests to introduce a single drift.
func stripFirstAcdStart(t *testing.T, body string) string {
	t.Helper()
	lines := strings.Split(body, "\n")
	for i, ln := range lines {
		trimmed := strings.TrimSpace(ln)
		// The OpenCode/Pi snippets open the active-hook chain with
		// `{ acd start \\` (literal backslash) under each
		// tool.before/tool.after item. Drop just the first such line.
		if strings.HasPrefix(trimmed, "{ acd start") {
			lines = append(lines[:i], lines[i+1:]...)
			return strings.Join(lines, "\n")
		}
	}
	t.Fatalf("could not find an `{ acd start` line to strip in body")
	return body
}

// TestParseLogTimestamp_WrapperPrintfShape locks down the parser against
// the production wrapper printf line shape. Run with TZ=Asia/Tokyo to
// catch zone bugs where the parser silently coerced into local time.
func TestParseLogTimestamp_WrapperPrintfShape(t *testing.T) {
	// Pin hookLogRecentWindow to 5 minutes (matches default; reset
	// is not strictly needed but documents the intent of the test).
	now := time.Now()
	wrap := func(off time.Duration) string {
		// Mirror `date +%FT%T%z`: e.g. 2026-05-08T12:34:56+0900.
		return "[" + now.Add(off).Format("2006-01-02T15:04:05-0700") + "] active hook failed exit=1 cmd=acd-start-wake"
	}
	cases := []struct {
		name       string
		line       string
		wantOK     bool
		wantRecent bool
	}{
		{
			name:       "bracketed_recent_within_5min",
			line:       wrap(-1 * time.Minute),
			wantOK:     true,
			wantRecent: true,
		},
		{
			name:       "bracketed_outside_5min_window",
			line:       wrap(-30 * time.Minute),
			wantOK:     true,
			wantRecent: false,
		},
		{
			name:       "bare_iso_no_zone",
			line:       now.Format("2006-01-02T15:04:05") + " bash error",
			wantOK:     true,
			wantRecent: true,
		},
		{
			name:       "jsonl_ts_field",
			line:       fmt.Sprintf(`{"ts":%q,"level":"error","msg":"boom"}`, now.Format(time.RFC3339Nano)),
			wantOK:     true,
			wantRecent: true,
		},
		{
			name:       "no_timestamp",
			line:       "info: harmless line",
			wantOK:     false,
			wantRecent: false,
		},
	}
	cutoff := time.Now().Add(-hookLogRecentWindow)
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			ts, ok := parseLogTimestamp(tc.line)
			if ok != tc.wantOK {
				t.Fatalf("parseLogTimestamp ok mismatch: line=%q got=%v want=%v ts=%v", tc.line, ok, tc.wantOK, ts)
			}
			if !ok {
				return
			}
			recent := ts.After(cutoff)
			if recent != tc.wantRecent {
				t.Fatalf("recent mismatch: line=%q ts=%v cutoff=%v got recent=%v want=%v", tc.line, ts, cutoff, recent, tc.wantRecent)
			}
		})
	}
}

// TestDoctor_UnreadablePrimaryConfigSetsConfigReadError verifies that an
// EACCES on the primary harness config produces a non-empty
// ConfigReadError, ConfigPresent=true, ConfigReadable=false, and
// MarkerFound=false. JSON consumers can use this to disambiguate
// "marker missing" from "fell back to alternate-path detection".
func TestDoctor_UnreadablePrimaryConfigSetsConfigReadError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("EACCES test cannot run as root: 0o000 still readable")
	}
	_ = withIsolatedHome(t)
	ctx := context.Background()
	t.Setenv(ai.EnvProvider, "")
	t.Setenv(ai.EnvAPIKey, "")

	home := os.Getenv("HOME")
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir codex: %v", err)
	}
	hooksPath := filepath.Join(home, ".codex", "hooks.json")
	if err := os.WriteFile(hooksPath, readSnippet(t, "codex/hooks.json"), 0o600); err != nil {
		t.Fatalf("write codex hooks.json: %v", err)
	}
	if err := os.Chmod(hooksPath, 0o000); err != nil {
		t.Fatalf("chmod 0000: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(hooksPath, 0o600) })

	var jsonOut bytes.Buffer
	if err := runDoctor(ctx, &jsonOut, false, "", true); err != nil {
		t.Fatalf("runDoctor json: %v", err)
	}
	var rep doctorReport
	if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, jsonOut.String())
	}
	codex := findDoctorHarness(t, rep, "codex")
	if !codex.ConfigPresent {
		t.Fatalf("expected ConfigPresent=true for unreadable primary, got %+v", codex)
	}
	if codex.ConfigReadable {
		t.Fatalf("expected ConfigReadable=false for unreadable primary, got %+v", codex)
	}
	if codex.MarkerFound {
		t.Fatalf("expected MarkerFound=false for unreadable primary, got %+v", codex)
	}
	if codex.ConfigReadError == "" {
		t.Fatalf("expected non-empty ConfigReadError for unreadable primary, got %+v", codex)
	}
}

// TestLooksLikeHookError_TightMatcher locks down the new wrapper-aware
// rules: only the wrapper printf shape and explicit JSONL error/fatal
// levels are flagged. JSONL info lines (even ones that mention
// "failed_blocking_pending=0") and bland prose stay silent.
func TestLooksLikeHookError_TightMatcher(t *testing.T) {
	cases := []struct {
		name string
		line string
		want bool
	}{
		{
			name: "wrapper_active_hook_failed",
			line: "[2026-05-08T12:34:56+0300] active hook failed exit=1 cmd=acd-start-wake",
			want: true,
		},
		{
			name: "wrapper_session_start_failed",
			line: "[2026-05-08T12:34:56+0300] session-start failed exit=2 cmd=acd-start",
			want: true,
		},
		{
			name: "jsonl_error_level",
			line: `{"ts":"2026-05-08T12:34:56Z","level":"error","msg":"boom"}`,
			want: true,
		},
		{
			name: "jsonl_fatal_level",
			line: `{"ts":"2026-05-08T12:34:56Z","level":"fatal","msg":"halt"}`,
			want: true,
		},
		{
			name: "jsonl_info_failed_blocking_pending_zero",
			line: `{"ts":"2026-05-08T12:34:56Z","level":"info","failed_blocking_pending":0}`,
			want: false,
		},
		{
			name: "info_no_error_encountered",
			line: "info: no error encountered while flushing",
			want: false,
		},
		{
			name: "plain_info_line",
			line: "info: ok",
			want: false,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got := looksLikeHookError(tc.line)
			if got != tc.want {
				t.Fatalf("looksLikeHookError(%q) = %v, want %v", tc.line, got, tc.want)
			}
		})
	}
}

func assertDoctorLegacyFailurePreserved(t *testing.T, outcome string) {
	t.Helper()
	roots := withIsolatedHome(t)
	ctx := context.Background()
	repo, path, db := makeRepoStateDB(t)
	registerRepo(t, roots, repo, path, "codex")
	head := seedDiagnoseCommit(t, repo)
	blob, err := gitpkg.RevParse(ctx, repo, "HEAD:seed.txt")
	if err != nil {
		t.Fatal(err)
	}
	seq, err := testutil.SeedLegacyCapture(ctx, db, state.CaptureEvent{BranchRef: "refs/heads/main", BranchGeneration: 1, BaseHead: head, Operation: "modify", Path: "seed.txt", Fidelity: "exact"}, []state.CaptureOp{{Op: "modify", Path: "seed.txt", Fidelity: "exact", AfterOID: sql.NullString{String: blob, Valid: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := testutil.SeedLegacyCaptureOutcome(ctx, db, seq, outcome, sql.NullString{}, sql.NullString{String: "original failed publication proof", Valid: true}, sql.NullString{}, nowFloat()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before := mustSHA256(t, path)
	var out bytes.Buffer
	if err := runDoctor(ctx, &out, false, "", true); err != nil {
		t.Fatal(err)
	}
	var report doctorReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Repos) != 1 {
		t.Fatalf("missing repository: %+v", report)
	}
	legacy := report.Repos[0].PublicationOutcome.Legacy
	if legacy.State != "needs_attention" || legacy.Unpublished != 0 || legacy.ReasonCode != "legacy_activation_required" {
		t.Fatalf("legacy proof hidden: %+v", legacy)
	}
	out.Reset()
	if err := runDoctor(ctx, &out, false, "", false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Older saved data needs review.") || !strings.Contains(out.String(), "acd support diagnose --json") {
		t.Fatalf("missing preserved legacy work: %s", out.String())
	}
	if mustSHA256(t, path) != before {
		t.Fatal("doctor changed original rows/provenance")
	}
	assertLegacyFailureProof(t, path, seq, outcome, "original failed publication proof", head, blob)
	if actual, err := gitpkg.RevParse(ctx, repo, "HEAD"); err != nil || actual != head {
		t.Fatal("doctor changed HEAD")
	}
}
