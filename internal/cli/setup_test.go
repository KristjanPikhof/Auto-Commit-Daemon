package cli

// Tests for §7.9 — acd setup <harness>.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/installer"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/state"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/templates"
)

// withTemplatesFSOverride swaps the package-level templatesFS for an FS
// that returns the supplied bytes at each given path and falls back to the
// real templates FS otherwise. The original FS is restored at test end.
// Used by raw-mode JSON validation tests to inject malformed templates
// without touching the embedded production data.
func withTemplatesFSOverride(t *testing.T, files map[string][]byte) {
	t.Helper()
	overlay := fstest.MapFS{}
	now := time.Now()
	for path, body := range files {
		overlay[path] = &fstest.MapFile{Data: body, ModTime: now}
	}
	prev := templatesFS
	templatesFS = overlayFS{primary: overlay, fallback: prev}
	t.Cleanup(func() { templatesFS = prev })
}

// overlayFS reads from primary first; on os.ErrNotExist it falls back to
// fallback. Used to splice in a malformed template path while leaving the
// rest of the production templates FS intact.
type overlayFS struct {
	primary  fs.FS
	fallback fs.FS
}

func (o overlayFS) Open(name string) (fs.File, error) {
	f, err := o.primary.Open(name)
	if err == nil {
		return f, nil
	}
	if os.IsNotExist(err) {
		return o.fallback.Open(name)
	}
	return nil, err
}

// runSetupCmd is a test helper that drives newSetupCmd() through its cobra
// RunE and captures stdout + stderr. It returns the captured output and
// any error the command returned.
func runSetupCmd(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	cmd := newSetupCmd()
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	cmd.SetArgs(args)
	// cobra.Command.Execute wires the full flag/arg machinery; use RunE
	// directly via Execute so cobra can validate ExactArgs too.
	err = cmd.Execute()
	return outBuf.String(), errBuf.String(), err
}

// snippetBody reads the canonical snippet file from the embedded FS so tests
// can assert verbatim content without hard-coding the snippet here.
func snippetBody(t *testing.T, path string) string {
	t.Helper()
	b, err := fs.ReadFile(templates.FS, path)
	if err != nil {
		t.Fatalf("read embedded template %s: %v", path, err)
	}
	return string(b)
}

func TestFinishIntegrationHintsEmbeddedGuidance(t *testing.T) {
	for _, harness := range []string{"antigravity", "claude-code", "codex", "cursor", "opencode", "pi", "shell"} {
		t.Run(harness, func(t *testing.T) {
			readme := snippetBody(t, harness+"/README.md")
			if !strings.Contains(readme, "../agent-guidance.md") || !strings.Contains(readme, "AGENTS.md") {
				t.Fatal("integration does not recommend the shared agent instructions")
			}
			for _, required := range []string{"acd finish --repo /path/to/worktree", "authorize committing", "Local", "Intent", "Fix setup retries", "fix: handle setup retries", "retry finish automatically", "prompt text", "purpose is optional context", "approach, and constraints", "decisions the diff cannot explain", "span paragraphs", "Advanced `--message`", "disables splitting", "actual commit"} {
				if !strings.Contains(readme, required) {
					t.Errorf("missing task completion guidance %q", required)
				}
			}
			preview, _, err := runSetupCmd(t, harness, "--raw")
			if err != nil {
				t.Fatal(err)
			}
			for _, forbidden := range []string{"--event logical_boundary", "--event soft_boundary", "acd finish", "acd commit-all", "acd start", "acd flush"} {
				if strings.Contains(preview, forbidden) {
					t.Errorf("hook preview contains publication action %q", forbidden)
				}
			}
			if harness != "shell" {
				uninstall := snippetBody(t, harness+"/uninstall.md")
				if !strings.Contains(uninstall, "never calls") || !strings.Contains(uninstall, "Saved checkpoints and history remain") {
					t.Fatal("uninstall guidance lost final checkpoint or preservation boundary")
				}
			}
		})
	}
}

func TestSetupAgentGuidanceRecommendation(t *testing.T) {
	guidance := snippetBody(t, "agent-guidance.md")
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	if err := renderSetupAgentsPlan(cmd, setupAgentsPlan{Guidance: guidance}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), guidance) || !strings.Contains(out.String(), "Copy only. Instruction files stay unchanged.") {
		t.Fatalf("missing copy-ready recommendation: %s", out.String())
	}
	normalized := strings.Join(strings.Fields(guidance), " ")
	for _, required := range []string{
		"ACD (Auto-Commit-Daemon)",
		"Intent mode uses AI",
		"At session start, run `acd status`",
		"Otherwise, use the normal repository workflow",
		"resolve the uncertainty before committing",
		"Do not enable or reconfigure ACD unless asked",
		"`git add` and `git commit`",
		"When committing is allowed, run `acd finish` after each completed",
		"passed its relevant checks",
		`acd finish "Problem, reason for the change, and decisions the diff cannot explain"`,
		"Omit secrets and customer data",
		"Review all pending changes first",
		"ignore and safety rules",
		"It does not select only your task's files",
		"Preserve unrelated work and user staging",
		"Coordinate with other agents",
		"do not include them without authorization",
		"Verify the result before reporting that work is committed",
		"Do not bypass ACD with manual commits or retry automatically",
	} {
		if !strings.Contains(normalized, required) {
			t.Errorf("agent instructions omit %q", required)
		}
	}
}

func assertTopLevelJSONKeys(t *testing.T, block []byte, want ...string) map[string]json.RawMessage {
	t.Helper()
	var top map[string]json.RawMessage
	if err := json.Unmarshal(block, &top); err != nil {
		t.Fatalf("parse top-level JSON object: %v\nblock:\n%s", err, block)
	}
	if len(top) != len(want) {
		t.Errorf("top-level JSON key count=%d, want %d; keys=%v", len(top), len(want), top)
	}
	for _, key := range want {
		if _, ok := top[key]; !ok {
			t.Errorf("top-level JSON key %q missing; keys=%v", key, top)
		}
	}
	return top
}

func TestSetup_JSONHarnessUninstallDocsCoverLifecycleCommands(t *testing.T) {
	cases := []struct {
		path string
		want []string
	}{
		{
			path: "antigravity/uninstall.md",
			want: []string{"acd internal integration event --harness antigravity", "~/.gemini/config/hooks.json"},
		},
		{
			path: "claude-code/uninstall.md",
			want: []string{"acd internal integration event --harness claude-code", "acd internal integration stdin-extract", "acd internal session open", "acd internal hint", "acd internal session close"},
		},
		{
			path: "codex/uninstall.md",
			want: []string{"acd internal integration event --harness codex", "acd internal integration stdin-extract", "acd internal session open", "acd internal hint"},
		},
		{
			path: "cursor/uninstall.md",
			want: []string{"acd internal integration event --harness cursor", "acd internal integration cursor-extract", "acd internal session open", "acd internal hint", "acd internal session close"},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.path, func(t *testing.T) {
			body := snippetBody(t, tc.path)
			for _, want := range tc.want {
				if !strings.Contains(body, want) {
					t.Fatalf("%s uninstall docs missing %q:\n%s", tc.path, want, body)
				}
			}
		})
	}
}

func TestSetup_TextHarnessUninstallDocsUseProductCommand(t *testing.T) {
	for _, path := range []string{"opencode/uninstall.md", "pi/uninstall.md"} {
		body := snippetBody(t, path)
		if !strings.Contains(body, "acd uninstall --dry-run") ||
			!strings.Contains(body, "acd uninstall --purge-data") {
			t.Fatalf("%s does not document transactional uninstall:\n%s", path, body)
		}
		if strings.Contains(body, "acd stop --all") || strings.Contains(body, "rm -rf") {
			t.Fatalf("%s still documents obsolete destructive cleanup:\n%s", path, body)
		}
	}
}

func TestSetupHarnessOutput(t *testing.T) {
	cases := []struct {
		harness  string
		snippets []string
		footer   string
		jsonKeys []string
	}{
		{"antigravity", []string{"antigravity/hooks.json"}, "hooks.json", []string{"acd"}},
		{"claude-code", []string{"claude-code/settings.snippet.json"}, "settings.json", []string{"hooks"}},
		{"cursor", []string{"cursor/hooks.json"}, "hooks.json", []string{"version", "hooks"}},
		{"codex", []string{"codex/hooks.json"}, "hooks.json", []string{"hooks"}},
		{"opencode", []string{"opencode/hooks.snippet.yaml"}, ".config/opencode/hook/hooks.yaml", nil},
		{"pi", []string{"pi/hooks.snippet.yaml"}, ".pi/agent/hook/hooks.yaml", nil},
		{"shell", []string{"shell/direnv.envrc.snippet", "shell/zshrc.snippet.sh"}, "direnv", nil},
	}
	for _, tc := range cases {
		t.Run(tc.harness, func(t *testing.T) {
			out, _, err := runSetupCmd(t, tc.harness)
			if err != nil {
				t.Fatalf("setup: %v\n%s", err, out)
			}
			for _, path := range tc.snippets {
				if want := strings.TrimSpace(snippetBody(t, path)); !strings.Contains(out, want) {
					t.Errorf("output missing %s:\n%s", path, out)
				}
			}
			if !strings.Contains(out, tc.footer) {
				t.Errorf("output missing install path %q:\n%s", tc.footer, out)
			}
			if tc.jsonKeys == nil {
				if !strings.Contains(out, "acd-managed: true") {
					t.Errorf("output missing ownership marker:\n%s", out)
				}
				return
			}
			start, end := strings.Index(out, "{"), strings.LastIndex(out, "}")
			if start < 0 || end <= start {
				t.Fatalf("output missing JSON:\n%s", out)
			}
			assertTopLevelJSONKeys(t, []byte(out[start:end+1]), tc.jsonKeys...)
			if strings.Contains(out[start:end+1], "_acd_managed") {
				t.Errorf("JSON contains obsolete ownership marker:\n%s", out)
			}
			raw, _, err := runSetupCmd(t, tc.harness, "--raw")
			if err != nil {
				t.Fatalf("setup --raw: %v\n%s", err, raw)
			}
			assertTopLevelJSONKeys(t, []byte(raw), tc.jsonKeys...)
			if raw != out[start:end+1]+"\n" {
				t.Fatalf("raw and formatted JSON differ:\nraw: %s\nformatted: %s", raw, out[start:end+1])
			}
		})
	}
}

// TestSetup_ClaudeCode_HasCanonicalHookSchema guards against schema drift in
// templates/claude-code/settings.snippet.json. Claude Code rejects entries
// that lack a nested "hooks" array of {type:"command", command:"…"} handlers
// — the surface symptom is "hooks: Expected array, but received undefined"
// at startup. Earlier snippets used a flat {matcher, command} shape; this
// test exists so that regression cannot ship again.
func TestSetup_ClaudeCode_HasCanonicalHookSchema(t *testing.T) {
	out, _, _ := runSetupCmd(t, "claude-code")
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 || end <= start {
		t.Fatalf("no JSON block found in output:\n%s", out)
	}
	block := []byte(out[start : end+1])
	assertTopLevelJSONKeys(t, block, "hooks")
	var settings struct {
		Hooks map[string][]struct {
			Matcher *string `json:"matcher,omitempty"`
			Hooks   []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(block, &settings); err != nil {
		t.Fatalf("parse JSON: %v\nblock:\n%s", err, block)
	}
	required := []string{"SessionStart", "PreToolUse", "PostToolUse", "Stop", "SessionEnd"}
	expectedEvent := map[string]string{
		"SessionStart": "session_open", "PreToolUse": "activity",
		"PostToolUse": "activity", "Stop": "activity",
		"SessionEnd": "session_close",
	}
	for _, ev := range required {
		entries, ok := settings.Hooks[ev]
		if !ok || len(entries) == 0 {
			t.Errorf("event %q missing or has no entries", ev)
			continue
		}
		for i, entry := range entries {
			if len(entry.Hooks) == 0 {
				t.Errorf("event %q entry %d: nested 'hooks' array missing or empty (Claude Code requires {matcher, hooks:[{type, command}]})", ev, i)
				continue
			}
			for j, h := range entry.Hooks {
				if h.Type != "command" {
					t.Errorf("event %q entry %d hook %d: type=%q, want %q", ev, i, j, h.Type, "command")
				}
				if h.Command == "" {
					t.Errorf("event %q entry %d hook %d: command is empty", ev, i, j)
				}
				assertUnifiedIntegrationEvent(t, fmt.Sprintf("%s entry %d hook %d", ev, i, j),
					h.Command, "claude-code", expectedEvent[ev])
			}
		}
	}
}

func TestSetup_ClaudeCode_ActivityHooksUseOneEvent(t *testing.T) {
	out, _, _ := runSetupCmd(t, "claude-code")
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 || end <= start {
		t.Fatalf("no JSON block in output:\n%s", out)
	}
	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(out[start:end+1]), &settings); err != nil {
		t.Fatalf("parse JSON: %v", err)
	}
	for _, ev := range []string{"PreToolUse", "PostToolUse"} {
		for i, entry := range settings.Hooks[ev] {
			for j, h := range entry.Hooks {
				assertActivityEvent(t, fmt.Sprintf("%s entry %d hook %d", ev, i, j), h.Command, "claude-code")
			}
		}
	}
}

// TestSetup_ClaudeCode_SessionStartFailSoft guards the one-process fail-open
// session-start path.
func TestSetup_ClaudeCode_SessionStartFailSoft(t *testing.T) {
	out, _, _ := runSetupCmd(t, "claude-code")
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 {
		t.Fatalf("no JSON block")
	}
	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(out[start:end+1]), &settings); err != nil {
		t.Fatalf("parse JSON: %v", err)
	}
	ss := settings.Hooks["SessionStart"]
	if len(ss) == 0 || len(ss[0].Hooks) == 0 {
		t.Fatalf("SessionStart hook missing")
	}
	cmd := ss[0].Hooks[0].Command
	assertUnifiedIntegrationEvent(t, "SessionStart", cmd, "claude-code", "session_open")
}

// --- antigravity ------------------------------------------------------------

func TestSetup_Antigravity_RawRejectsInvalidJSON(t *testing.T) {
	bad := []byte(`{"acd": {},}`)
	withTemplatesFSOverride(t, map[string][]byte{"antigravity/hooks.json": bad})

	out, stderr, err := runSetupCmd(t, "antigravity", "--raw")
	if err == nil {
		t.Fatalf("acd setup antigravity --raw with invalid template must return non-zero, got nil\nstdout:%s\nstderr:%s", out, stderr)
	}
	if out != "" {
		t.Errorf("invalid JSON template must not emit body to stdout, got:\n%s", out)
	}
	for _, want := range []string{"antigravity/hooks.json", "not valid JSON", "byte offset"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr missing %q in:\n%s", want, stderr)
		}
	}
}

func TestSetup_Antigravity_HasCanonicalHookSchema(t *testing.T) {
	raw, _, err := runSetupCmd(t, "antigravity", "--raw")
	if err != nil {
		t.Fatalf("acd setup antigravity --raw: %v", err)
	}
	assertTopLevelJSONKeys(t, []byte(raw), "acd")
	var doc struct {
		ACD struct {
			SessionStart []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
				Timeout int    `json:"timeout"`
			} `json:"SessionStart"`
			PreToolUse  []json.RawMessage `json:"PreToolUse"`
			PostToolUse []struct {
				Matcher string `json:"matcher"`
				Hooks   []struct {
					Type    string `json:"type"`
					Command string `json:"command"`
					Timeout int    `json:"timeout"`
				} `json:"hooks"`
			} `json:"PostToolUse"`
			Stop []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
				Timeout int    `json:"timeout"`
			} `json:"Stop"`
		} `json:"acd"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("parse antigravity JSON: %v\nraw:\n%s", err, raw)
	}
	if len(doc.ACD.PreToolUse) != 0 {
		t.Errorf("PreToolUse must not be wired for antigravity so tool permission decisions are untouched")
	}
	if len(doc.ACD.SessionStart) == 0 {
		t.Fatalf("SessionStart missing")
	}
	for i, h := range doc.ACD.SessionStart {
		if h.Type != "command" || h.Timeout <= 0 {
			t.Errorf("SessionStart[%d]: type=%q timeout=%d", i, h.Type, h.Timeout)
		}
		assertUnifiedIntegrationEvent(t, fmt.Sprintf("SessionStart[%d]", i), h.Command, "antigravity", "session_open")
	}
	if len(doc.ACD.PostToolUse) == 0 {
		t.Fatalf("PostToolUse missing")
	}
	for i, g := range doc.ACD.PostToolUse {
		if g.Matcher == "" || len(g.Hooks) == 0 {
			t.Errorf("PostToolUse[%d]: matcher=%q hooks=%d", i, g.Matcher, len(g.Hooks))
		}
		for j, h := range g.Hooks {
			if h.Type != "command" || h.Timeout <= 0 {
				t.Errorf("PostToolUse[%d].hooks[%d]: type=%q timeout=%d", i, j, h.Type, h.Timeout)
			}
			assertActivityEvent(t, fmt.Sprintf("PostToolUse[%d].hooks[%d]", i, j), h.Command, "antigravity")
		}
	}
	if len(doc.ACD.Stop) == 0 {
		t.Fatalf("Stop missing")
	}
	for i, h := range doc.ACD.Stop {
		if h.Type != "command" || h.Timeout <= 0 {
			t.Errorf("Stop[%d]: type=%q timeout=%d", i, h.Type, h.Timeout)
		}
		assertActivityEvent(t, fmt.Sprintf("Stop[%d]", i), h.Command, "antigravity")
	}
}

// --- cursor -----------------------------------------------------------------

func TestSetup_Cursor_RawRejectsInvalidJSON(t *testing.T) {
	bad := []byte(`{"version": 1, "hooks": {},}`)
	withTemplatesFSOverride(t, map[string][]byte{"cursor/hooks.json": bad})

	out, stderr, err := runSetupCmd(t, "cursor", "--raw")
	if err == nil {
		t.Fatalf("acd setup cursor --raw with invalid template must return non-zero, got nil\nstdout:%s\nstderr:%s", out, stderr)
	}
	if out != "" {
		t.Errorf("invalid JSON template must not emit body to stdout, got:\n%s", out)
	}
	for _, want := range []string{"cursor/hooks.json", "not valid JSON", "byte offset"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr missing %q in:\n%s", want, stderr)
		}
	}
}

func TestSetup_Cursor_HasCanonicalHookSchema(t *testing.T) {
	out, _, _ := runSetupCmd(t, "cursor")
	start := strings.Index(out, "{")
	if start == -1 {
		t.Fatalf("no JSON block found in cursor output:\n%s", out)
	}
	tail := out[start:]
	if footer := strings.Index(tail, "\n// ── install instructions"); footer >= 0 {
		tail = tail[:footer]
	}
	end := strings.LastIndex(tail, "}")
	if end == -1 {
		t.Fatalf("no JSON block found in cursor output:\n%s", out)
	}
	block := tail[:end+1]
	assertTopLevelJSONKeys(t, []byte(block), "version", "hooks")
	var settings struct {
		Version int `json:"version"`
		Hooks   map[string][]struct {
			Command string `json:"command"`
			Timeout int    `json:"timeout"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(block), &settings); err != nil {
		t.Fatalf("parse cursor JSON: %v\nblock:\n%s", err, block)
	}
	if settings.Version != 1 {
		t.Errorf("version=%d want 1", settings.Version)
	}
	required := []string{"sessionStart", "postToolUse", "afterFileEdit", "stop", "sessionEnd"}
	expectedEvent := map[string]string{
		"sessionStart": "session_open", "postToolUse": "activity",
		"afterFileEdit": "activity", "stop": "activity",
		"sessionEnd": "session_close",
	}
	for _, ev := range required {
		entries, ok := settings.Hooks[ev]
		if !ok || len(entries) == 0 {
			t.Errorf("event %q missing or has no entries", ev)
			continue
		}
		for i, h := range entries {
			if h.Command == "" {
				t.Errorf("event %q entry %d: command empty", ev, i)
			}
			if h.Timeout <= 0 {
				t.Errorf("event %q entry %d: timeout must be positive, got %d", ev, i, h.Timeout)
			}
			assertUnifiedIntegrationEvent(t, fmt.Sprintf("%s entry %d", ev, i),
				h.Command, "cursor", expectedEvent[ev])
		}
	}
}

// --- codex ------------------------------------------------------------------

// TestSetup_Codex_RawRejectsInvalidJSON guards that `acd setup codex --raw`
// refuses to emit a body that would silently corrupt ~/.codex/hooks.json.
// We swap templatesFS for an overlay FS that returns malformed JSON for
// the codex template path; runSetup must detect the parse error, write an
// actionable message to stderr, and return non-zero. Regression target:
// P1-11 (invalid template JSON would cause Codex to silently disable hooks).
func TestSetup_Codex_RawRejectsInvalidJSON(t *testing.T) {
	// Trailing comma after first key — clearly invalid per RFC 8259.
	bad := []byte(`{"hooks": {},}`)
	withTemplatesFSOverride(t, map[string][]byte{"codex/hooks.json": bad})

	out, stderr, err := runSetupCmd(t, "codex", "--raw")
	if err == nil {
		t.Fatalf("acd setup codex --raw with invalid template must return non-zero, got nil\nstdout:%s\nstderr:%s", out, stderr)
	}
	if out != "" {
		t.Errorf("invalid JSON template must not emit body to stdout, got:\n%s", out)
	}
	for _, want := range []string{"codex/hooks.json", "not valid JSON", "byte offset"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr missing %q in:\n%s", want, stderr)
		}
	}
}

// TestSetup_ClaudeCode_RawRejectsInvalidJSON mirrors the codex case for the
// claude-code raw path, since it also targets a strict-JSON config file.
func TestSetup_ClaudeCode_RawRejectsInvalidJSON(t *testing.T) {
	bad := []byte(`{"hooks": {`) // truncated
	withTemplatesFSOverride(t, map[string][]byte{"claude-code/settings.snippet.json": bad})

	out, stderr, err := runSetupCmd(t, "claude-code", "--raw")
	if err == nil {
		t.Fatalf("acd setup claude-code --raw with invalid template must return non-zero, got nil\nstdout:%s\nstderr:%s", out, stderr)
	}
	if out != "" {
		t.Errorf("invalid JSON template must not emit body to stdout, got:\n%s", out)
	}
	if !strings.Contains(stderr, "not valid JSON") {
		t.Errorf("stderr missing 'not valid JSON' marker:\n%s", stderr)
	}
}

func TestSetup_Codex_HasCanonicalHookSchema(t *testing.T) {
	out, _, _ := runSetupCmd(t, "codex")
	// Strip the leading "// " comment prefix from each line so the embedded
	// JSON snippet parses as a single block. The output starts and ends
	// with header/footer comment lines and the snippet body sits in
	// between as raw JSON, so locate the JSON block by braces.
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 || end <= start {
		t.Fatalf("no JSON block found in codex output:\n%s", out)
	}
	block := []byte(out[start : end+1])
	assertTopLevelJSONKeys(t, block, "hooks")
	var settings struct {
		Hooks map[string][]struct {
			Matcher *string `json:"matcher,omitempty"`
			Hooks   []struct {
				Type    string `json:"type"`
				Timeout int    `json:"timeout"`
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(block, &settings); err != nil {
		t.Fatalf("parse codex JSON: %v\nblock:\n%s", err, block)
	}
	required := []string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"}
	expectedEvent := map[string]string{
		"SessionStart": "session_open", "UserPromptSubmit": "activity",
		"PreToolUse": "activity", "PostToolUse": "activity",
		"Stop": "activity",
	}
	for _, ev := range required {
		entries, ok := settings.Hooks[ev]
		if !ok || len(entries) == 0 {
			t.Errorf("event %q missing or has no entries", ev)
			continue
		}
		for i, entry := range entries {
			if (ev == "PreToolUse" || ev == "PostToolUse") && (entry.Matcher == nil || *entry.Matcher == "") {
				t.Errorf("event %q entry %d: matcher must be set on tool-use hooks", ev, i)
			}
			if len(entry.Hooks) == 0 {
				t.Errorf("event %q entry %d: nested hooks array empty", ev, i)
				continue
			}
			for j, h := range entry.Hooks {
				if h.Type != "command" {
					t.Errorf("event %q entry %d hook %d: type=%q want command", ev, i, j, h.Type)
				}
				if h.Command == "" {
					t.Errorf("event %q entry %d hook %d: command empty", ev, i, j)
				}
				if h.Timeout <= 0 {
					t.Errorf("event %q entry %d hook %d: timeout must be positive, got %d", ev, i, j, h.Timeout)
				}
				assertUnifiedIntegrationEvent(t, fmt.Sprintf("%s entry %d hook %d", ev, i, j),
					h.Command, "codex", expectedEvent[ev])
			}
		}
	}
	// Stop reports capture activity; completion requires explicit finish.
	if stop := settings.Hooks["Stop"]; len(stop) > 0 && len(stop[0].Hooks) > 0 {
		command := stop[0].Hooks[0].Command
		if !integrationEventCommandOK("codex", "activity", command) {
			t.Errorf("Stop hook must send a capture activity: %s", command)
		}
		if strings.Contains(command, "acd flush --logical") {
			t.Errorf("Codex Stop must not request publication: %s", command)
		}
	}
}

func TestSetup_Codex_AllHooksUseUnifiedEvents(t *testing.T) {
	out, _, _ := runSetupCmd(t, "codex")
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 {
		t.Fatalf("no JSON block")
	}
	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(out[start:end+1]), &settings); err != nil {
		t.Fatalf("parse JSON: %v", err)
	}
	for ev, entries := range settings.Hooks {
		for i, entry := range entries {
			for j, h := range entry.Hooks {
				expected := "activity"
				if ev == "SessionStart" {
					expected = "session_open"
				} else if ev == "Stop" {
					expected = "activity"
				}
				assertUnifiedIntegrationEvent(t, fmt.Sprintf("%s entry %d hook %d", ev, i, j),
					h.Command, "codex", expected)
			}
		}
	}
}

func TestSetup_Codex_ActivityHooksUseOneEvent(t *testing.T) {
	out, _, _ := runSetupCmd(t, "codex")
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 {
		t.Fatalf("no JSON block")
	}
	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(out[start:end+1]), &settings); err != nil {
		t.Fatalf("parse JSON: %v", err)
	}
	for _, ev := range []string{"UserPromptSubmit", "PreToolUse", "PostToolUse"} {
		entries := settings.Hooks[ev]
		if len(entries) == 0 {
			t.Errorf("event %q missing", ev)
			continue
		}
		for i, entry := range entries {
			for j, h := range entry.Hooks {
				assertActivityEvent(t, fmt.Sprintf("%s entry %d hook %d", ev, i, j), h.Command, "codex")
			}
		}
	}
}

// --- opencode ---------------------------------------------------------------

func TestSetup_OpenCode_ActivityHooksUseUnifiedEvent(t *testing.T) {
	body := snippetBody(t, "opencode/hooks.snippet.yaml")
	for _, id := range []string{"acd-wake-tool-before", "acd-wake-tool-after"} {
		block := yamlHookBlock(t, body, id)
		assertUnifiedIntegrationEvent(t, id, block, "opencode", "activity")
	}
}

// Claude Stop only wakes protection.
func TestSetup_ClaudeCode_StopOnlyWakesProtection(t *testing.T) {
	out, _, _ := runSetupCmd(t, "claude-code")
	start := strings.Index(out, "{")
	end := strings.LastIndex(out, "}")
	if start == -1 || end == -1 {
		t.Fatalf("no JSON block")
	}
	jsonBlock := out[start : end+1]

	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(jsonBlock), &settings); err != nil {
		t.Fatalf("parse JSON: %v", err)
	}
	stop := settings.Hooks["Stop"]
	if len(stop) == 0 || len(stop[0].Hooks) == 0 {
		t.Fatalf("Stop hook missing")
	}
	cmd := stop[0].Hooks[0].Command
	if !integrationEventCommandOK("claude-code", "activity", cmd) {
		t.Errorf("Stop hook must send a capture activity, got: %s", cmd)
	}
	if strings.Contains(cmd, "acd touch") {
		t.Errorf("Stop hook still calls legacy `acd touch` — rewire incomplete: %s", cmd)
	}
	assertUnifiedIntegrationEvent(t, "Stop", cmd, "claude-code", "activity")
}

func TestSetup_OpenCode_IdleOnlyWakesProtection(t *testing.T) {
	body := snippetBody(t, "opencode/hooks.snippet.yaml")
	// YAML harnesses use a comment-prefixed marker `# acd-managed: true`
	// at the top of the snippet. The `# ` prefix is load-bearing — a
	// hand-edited bare `acd-managed: true` is intentionally NOT
	// detected (see internal/cli/doctor.go). Catch a regression that
	// drops or alters the marker on the OpenCode YAML template.
	const yamlMarker = "# acd-managed: true"
	if !strings.Contains(body, yamlMarker) {
		t.Errorf("opencode snippet missing %q marker:\n%s", yamlMarker, body)
	}
	if strings.Contains(body, "- id: acd-touch-idle") {
		t.Errorf("opencode snippet still has legacy `acd-touch-idle` id; expected `acd-wake-idle`:\n%s", body)
	}
	block := yamlHookBlock(t, body, "acd-wake-idle")
	if !integrationEventCommandOK("opencode", "activity", block) {
		t.Errorf("opencode idle hook must send a capture activity:\n%s", block)
	}
	if !strings.Contains(block, "session.idle") {
		t.Errorf("opencode acd-wake-idle must bind to session.idle event:\n%s", block)
	}
}

func TestSetup_Pi_IdleOnlyWakesProtection(t *testing.T) {
	body := snippetBody(t, "pi/hooks.snippet.yaml")
	// Same YAML marker contract as opencode (P2 #18).
	const yamlMarker = "# acd-managed: true"
	if !strings.Contains(body, yamlMarker) {
		t.Errorf("pi snippet missing %q marker:\n%s", yamlMarker, body)
	}
	if strings.Contains(body, "- id: acd-touch-idle") {
		t.Errorf("pi snippet still has legacy `acd-touch-idle` id; expected `acd-wake-idle`:\n%s", body)
	}
	block := yamlHookBlock(t, body, "acd-wake-idle")
	if !integrationEventCommandOK("pi", "activity", block) {
		t.Errorf("pi idle hook must send a capture activity:\n%s", block)
	}
	if !strings.Contains(block, "session.idle") {
		t.Errorf("pi acd-wake-idle must bind to session.idle event:\n%s", block)
	}
}

func TestSetup_OpenCode_HooksHaveNoShellLogging(t *testing.T) {
	body := snippetBody(t, "opencode/hooks.snippet.yaml")
	for _, id := range []string{"acd-start", "acd-wake-tool-before", "acd-wake-tool-after", "acd-wake-idle", "acd-stop"} {
		block := yamlHookBlock(t, body, id)
		if strings.Contains(block, "mkdir -p") || strings.Contains(block, "-hook.log") {
			t.Errorf("%s: hook must leave diagnostics to the integration command:\n%s", id, block)
		}
	}
}

func TestSetup_Pi_HooksHaveNoShellLogging(t *testing.T) {
	body := snippetBody(t, "pi/hooks.snippet.yaml")
	for _, id := range []string{"acd-start", "acd-wake-tool-before", "acd-wake-tool-after", "acd-wake-idle", "acd-stop"} {
		block := yamlHookBlock(t, body, id)
		if strings.Contains(block, "mkdir -p") || strings.Contains(block, "-hook.log") {
			t.Errorf("%s: hook must leave diagnostics to the integration command:\n%s", id, block)
		}
	}
}

func TestSetup_OpenCode_ActivityHooksUseOneEvent(t *testing.T) {
	body := snippetBody(t, "opencode/hooks.snippet.yaml")
	for _, id := range []string{"acd-wake-tool-before", "acd-wake-tool-after"} {
		block := yamlHookBlock(t, body, id)
		assertActivityEvent(t, id, block, "opencode")
	}
}

// --- pi ---------------------------------------------------------------------

func TestFinishIntegrationHintsPiNeedsNoSession(t *testing.T) {
	body := snippetBody(t, "pi/hooks.snippet.yaml")
	for _, id := range []string{"acd-start", "acd-wake-tool-before", "acd-wake-tool-after", "acd-wake-idle", "acd-stop"} {
		block := yamlHookBlock(t, body, id)
		for _, forbidden := range []string{"--session-id", "--watch-pid", "uuidgen", "finish", "logical_boundary"} {
			if strings.Contains(block, forbidden) {
				t.Fatalf("%s has obsolete hook action %s", id, forbidden)
			}
		}
	}
}

func TestSetup_Pi_ActivityHooksUseOneEvent(t *testing.T) {
	body := snippetBody(t, "pi/hooks.snippet.yaml")
	for _, id := range []string{"acd-wake-tool-before", "acd-wake-tool-after"} {
		block := yamlHookBlock(t, body, id)
		assertActivityEvent(t, id, block, "pi")
	}
}

// --- shell ------------------------------------------------------------------

// TestSetup_Shell_RawHasSeparatorAndParses verifies that `acd setup shell
// --raw` emits a blank-line separator between the direnv and zshrc
// snippets and that the concatenated body parses as bash. Regression
// target: P3-21 (shell --raw output must be safe to redirect into a
// startup file even if either snippet's last line lacks a trailing
// newline).
func TestSetup_Shell_RawHasSeparatorAndParses(t *testing.T) {
	out, _, err := runSetupCmd(t, "shell", "--raw")
	if err != nil {
		t.Fatalf("acd setup shell --raw exit=%v\nout:\n%s", err, out)
	}
	// Both snippets must be present.
	direnv := snippetBody(t, "shell/direnv.envrc.snippet")
	zshrc := snippetBody(t, "shell/zshrc.snippet.sh")
	if !strings.Contains(out, strings.TrimSpace(direnv)) {
		t.Errorf("--raw output missing direnv snippet:\n%s", out)
	}
	if !strings.Contains(out, strings.TrimSpace(zshrc)) {
		t.Errorf("--raw output missing zshrc snippet:\n%s", out)
	}
	// There must be at least one blank line between the two snippets so
	// the boundary is unambiguous regardless of trailing-newline policy.
	// We anchor on the zshrc snippet's first line and look for "\n\n"
	// preceding it.
	zshrcStart := strings.Index(out, "# acd-managed: true\n# Add to ~/.zshrc")
	if zshrcStart < 0 {
		t.Fatalf("--raw output: zshrc anchor not found:\n%s", out)
	}
	prefix := out[:zshrcStart]
	if !strings.HasSuffix(prefix, "\n\n") {
		t.Errorf("--raw output must have a blank-line separator before zshrc snippet, got prefix tail %q", tailString(prefix, 20))
	}
	// The concatenated body must parse as bash.
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not on PATH; skipping syntax check")
	}
	cmd := exec.Command(bash, "-n", "-c", out)
	if combined, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("bash -n on concatenated --raw shell snippet failed: %v\n%s", err, combined)
	}
}

func tailString(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

func TestSetup_Shell_BashSyntaxCheck(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not on PATH; skipping syntax check")
	}

	// Check direnv snippet.
	direnvBody := snippetBody(t, "shell/direnv.envrc.snippet")
	cmd := exec.Command(bash, "-n", "-c", direnvBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("bash -n on direnv snippet failed: %v\n%s", err, out)
	}

	// Check zshrc snippet.
	zshrcBody := snippetBody(t, "shell/zshrc.snippet.sh")
	cmd2 := exec.Command(bash, "-n", "-c", zshrcBody)
	if out, err := cmd2.CombinedOutput(); err != nil {
		t.Errorf("bash -n on zshrc snippet failed: %v\n%s", err, out)
	}
}

func assertActivityEvent(t *testing.T, label, command, harness string) {
	t.Helper()
	assertUnifiedIntegrationEvent(t, label, command, harness, "activity")
}

func assertUnifiedIntegrationEvent(t *testing.T, label, command, harness, event string) {
	t.Helper()
	if strings.Count(command, "acd internal integration event") != 1 ||
		!strings.Contains(command, "--harness "+harness) ||
		!strings.Contains(command, "--event "+event) {
		t.Errorf("%s: missing unified %s event for %s: %s", label, event, harness, command)
	}
	for _, forbidden := range []string{
		"acd internal integration stdin-extract",
		"acd internal integration cursor-extract",
		"acd internal session open",
		"acd internal hint",
		"exit 1",
		"mkdir -p",
	} {
		if strings.Contains(command, forbidden) {
			t.Errorf("%s: contains obsolete hook logic %q: %s", label, forbidden, command)
		}
	}
}

func yamlHookBlock(t *testing.T, body, id string) string {
	t.Helper()
	start := strings.Index(body, "- id: "+id)
	if start < 0 {
		t.Fatalf("hook id %q not found in:\n%s", id, body)
	}
	rest := body[start+len("- id: "+id):]
	next := strings.Index(rest, "\n  - id:")
	if next >= 0 {
		return rest[:next]
	}
	return rest
}

// --- error cases ------------------------------------------------------------

func TestSetup_UnknownHarness_NonZeroExit(t *testing.T) {
	_, stderr, err := runSetupCmd(t, "unknown")
	if err == nil {
		t.Fatal("expected non-zero exit for unknown harness, got nil")
	}
	if !strings.Contains(stderr, "supported") && !strings.Contains(stderr, "Supported") {
		t.Errorf("stderr should list supported harnesses, got: %q", stderr)
	}
	// stderr should list each supported harness name.
	for _, h := range supportedHarnesses {
		if !strings.Contains(stderr, h) {
			t.Errorf("stderr missing supported harness %q: %q", h, stderr)
		}
	}
}

func TestSetup_ApplyFlag_NonZero(t *testing.T) {
	out, stderr, err := runSetupCmd(t, "claude-code", "--apply")
	if err == nil {
		t.Fatalf("--apply should fail, got nil\nstdout:\n%s", out)
	}
	if out != "" {
		t.Errorf("--apply should not render snippet stdout, got:\n%s", out)
	}
	if !strings.Contains(stderr, "unknown flag: --apply") {
		t.Errorf("--apply stderr should explain rejection, got: %q", stderr)
	}
}

func TestSetup_NoArg_AutoDetectsSingleHarness(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	chdirForTest(t, initCLIResolverRepo(t))

	settings := filepath.Join(home, ".claude", "settings.json")
	if err := os.MkdirAll(filepath.Dir(settings), 0o700); err != nil {
		t.Fatalf("mkdir settings dir: %v", err)
	}
	if err := os.WriteFile(settings, []byte(`{"_acd_managed": true}`), 0o600); err != nil {
		t.Fatalf("write settings: %v", err)
	}

	out, stderr, err := runSetupCmd(t, "--dry-run")
	if err != nil {
		t.Fatalf("expected auto-detected setup to exit 0, got: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(out, "Target: claude-code") {
		t.Errorf("transactional plan did not include detected claude-code integration:\n%s", out)
	}
}

func TestSetup_DryRunJSONWorksOutsideGitAndStaysGlobal(t *testing.T) {
	roots := withIsolatedHome(t)
	outside := t.TempDir()
	chdirForTest(t, outside)

	root := newRootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&bytes.Buffer{})
	root.SetArgs([]string{"setup", "--dry-run", "--json", "--integrations=none"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	plan := decodeSetupPlanEnvelope(t, out.Bytes())
	if plan.Scope != "global" || plan.Repo != "" || plan.RepositoryID != "" ||
		plan.WorktreeID != "" || len(plan.Repositories) != 0 || len(plan.Registry.Repos) != 0 {
		t.Fatalf("global setup plan=%+v", plan)
	}
	if _, err := os.Stat(filepath.Join(outside, ".git", "acd")); !os.IsNotExist(err) {
		t.Fatalf("setup preview created repository state: %v", err)
	}
	if _, err := os.Stat(roots.RegistryPath()); !os.IsNotExist(err) {
		t.Fatalf("setup preview created registry: %v", err)
	}
}

func TestSetup_RepoFlagWarnsAndDoesNotEnableRepository(t *testing.T) {
	roots := withIsolatedHome(t)
	repo := makeUnregisteredStartRepo(t)
	root := newRootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&bytes.Buffer{})
	root.SetArgs([]string{"--repo", repo, "setup", "--dry-run", "--json", "--integrations=none"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	plan := decodeSetupPlanEnvelope(t, out.Bytes())
	if plan.Scope != "global" || len(plan.Warnings) != 1 ||
		!strings.Contains(plan.Warnings[0], "acd on --repo "+repo) {
		t.Fatalf("plan=%+v", plan)
	}
	if _, err := os.Stat(state.DBPathFromGitDir(filepath.Join(repo, ".git"))); !os.IsNotExist(err) {
		t.Fatalf("setup preview created repository state: %v", err)
	}
	if _, err := os.Stat(roots.RegistryPath()); !os.IsNotExist(err) {
		t.Fatalf("setup preview created registry: %v", err)
	}
}

func decodeSetupPlanEnvelope(t *testing.T, body []byte) installer.Plan {
	t.Helper()
	var envelope struct {
		State productState   `json:"state"`
		Data  installer.Plan `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decode setup plan: %v\n%s", err, body)
	}
	if envelope.State != productStateReady {
		t.Fatalf("setup state=%q want ready", envelope.State)
	}
	return envelope.Data
}

func TestSetup_NoArg_AutoDetectsRepoLocalCodex(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	repo := t.TempDir()
	if out, err := exec.Command("git", "-C", repo, "init").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	if out, err := exec.Command("git", "-C", repo, "symbolic-ref", "HEAD", "refs/heads/main").CombinedOutput(); err != nil {
		t.Fatalf("set main: %v: %s", err, out)
	}
	hooks := filepath.Join(repo, ".codex", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooks), 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	if err := os.WriteFile(hooks, []byte(`{"hooks":{"PreToolUse":[{"hooks":[{"type":"command","command":"acd hook-stdin-extract session_id cwd? && acd start --harness codex && acd wake"}]}]}}`), 0o600); err != nil {
		t.Fatalf("write hooks.json: %v", err)
	}
	chdirForTest(t, repo)

	out, stderr, err := runSetupCmd(t, "--dry-run")
	if err != nil {
		t.Fatalf("expected repo-local codex auto-detect to exit 0, got: %v\nstderr:\n%s", err, stderr)
	}
	if strings.Contains(out, "Target: codex") {
		t.Errorf("transactional setup must not treat repo-local hooks as a user-level owned integration:\n%s", out)
	}
}

func TestSetup_NoArg_MultipleDetectedListsHarnesses(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	chdirForTest(t, initCLIResolverRepo(t))

	files := map[string]string{
		filepath.Join(home, ".claude", "settings.json"): `{"_acd_managed": true}`,
		filepath.Join(home, ".codex", "hooks.json"):     `{"hooks":{}}`,
	}
	for path, body := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	out, stderr, err := runSetupCmd(t, "--dry-run")
	if err != nil {
		t.Fatalf("transactional setup should merge all detected integrations: %v\nstderr:\n%s", err, stderr)
	}
	for _, want := range []string{"claude-code", "codex"} {
		if !strings.Contains(out, "Target: "+want) {
			t.Errorf("multi-detect plan missing %q: %q", want, out)
		}
	}
}

// --- alias tests ------------------------------------------------------------

func TestSetup_InitAliasIsRemoved(t *testing.T) {
	roots := withIsolatedHome(t)
	var out, stderr bytes.Buffer
	root := newRootCmd()
	root.SetOut(&out)
	root.SetErr(&stderr)
	root.SetArgs([]string{"init", "claude-code"})
	if err := root.Execute(); err == nil || !strings.Contains(err.Error(), `unknown command "init"`) {
		t.Fatalf("retired init accepted: %v", err)
	}
	if strings.Contains(out.String(), "acd-managed") {
		t.Fatal("retired command printed install snippet")
	}
	for _, path := range []string{roots.RegistryPath(), roots.ManagedBinaryPath()} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("retired command mutated %s: %v", path, err)
		}
	}
}

// TestSetup_HelpHidesInitAlias verifies that the root --help output contains
// "acd setup" in the Setup section and does not list "acd init" as a separate
// visible command row.
//
// The retired command must remain absent from root and setup help.
func TestSetup_HelpHidesInitAlias(t *testing.T) {
	root := newRootCmd()
	var outBuf, errBuf bytes.Buffer
	root.SetOut(&outBuf)
	root.SetErr(&errBuf)
	root.SetArgs([]string{"--help"})
	// Execute returns ErrNoCommand; that's expected for root --help.
	_ = root.Execute()

	got := outBuf.String()

	// The Setup section must mention "acd setup".
	if !strings.Contains(got, "setup       Safely install or upgrade ACD") {
		t.Errorf("root help missing 'acd setup' in Setup section:\n%s", got)
	}

	// There must be no standalone "acd init   Print harness install snippets"
	// row — the alias must not appear as a separate entry in the Setup table.
	if strings.Contains(got, "acd init   ") {
		t.Errorf("root help contains a standalone 'acd init' row; alias should be hidden from root help listing:\n%s", got)
	}
}

func TestSetup_HelpHidesCompatibilitySyntax(t *testing.T) {
	cmd := newSetupCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--help"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("setup help: %v", err)
	}
	if got := out.String(); strings.Contains(got, "Aliases:") || strings.Contains(got, "[harness]") {
		t.Fatalf("setup help exposed compatibility syntax:\n%s", got)
	}
}

func TestSetupProgressShowsPhaseAndHeartbeat(t *testing.T) {
	var out bytes.Buffer
	progress := newSetupProgress(&out, false, 5*time.Millisecond)
	progress.Update(installer.Progress{Phase: "bridge", Detail: "Scanning registered repositories"})
	time.Sleep(25 * time.Millisecond)
	progress.Close()

	got := out.String()
	if !strings.Contains(got, "Setup: Scanning registered repositories\n") {
		t.Fatalf("missing phase progress: %q", got)
	}
	if !strings.Contains(got, "Setup: scanning registered repositories") {
		t.Fatalf("missing heartbeat: %q", got)
	}
	if strings.Contains(got, "(0s elapsed)") {
		t.Fatalf("zero-duration heartbeat: %q", got)
	}
}

func TestSetupProgressIsSilentForQuietOrJSON(t *testing.T) {
	var out bytes.Buffer
	progress := newSetupProgress(&out, true, time.Millisecond)
	progress.Update(installer.Progress{Phase: "bridge", Detail: "Scanning registered repositories"})
	progress.Close()
	if out.Len() != 0 {
		t.Fatalf("silent progress wrote %q", out.String())
	}
}

func TestSetupProgressCollapsesRepositoryUpdates(t *testing.T) {
	var out bytes.Buffer
	progress := newSetupProgress(&out, false, 0)
	progress.Update(installer.Progress{Phase: "readiness", Detail: "Checking repository protection"})
	for _, detail := range []string{"Repositories ready: 0 of 2", "Repositories ready: 2 of 2", "Checking saved changes 1 of 2: /first/repository", "Checking saved changes 2 of 2: /second/repository"} {
		progress.Update(installer.Progress{Phase: "readiness", Detail: detail})
	}
	progress.Update(installer.Progress{Phase: "completed", Detail: "Setup completed"})
	progress.Close()
	if got, want := out.String(), "Setup: Checking repository protection\nSetup: Setup completed\n"; got != want {
		t.Fatalf("repository checks flooded output:\n%s", got)
	}
}

func TestSetupHelpExplainsMacOSSessionAccess(t *testing.T) {
	cmd := newSetupCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--help"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(strings.Fields(out.String()), " ")
	for _, required := range []string{"macOS", "Full Disk Access is not required", "Fresh setup uses Local mode", "without credentials or network access", "Intent mode and AI provider settings are optional", "acd setup agents"} {
		if !strings.Contains(got, required) {
			t.Fatalf("setup help missing %q:\n%s", required, got)
		}
	}
}
