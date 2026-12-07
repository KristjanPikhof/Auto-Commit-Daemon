package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/central"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/git"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"
)

type integrationRepoState string

const (
	integrationRepoInactiveNoGit        integrationRepoState = "inactive_no_git"
	integrationRepoInactiveUnregistered integrationRepoState = "inactive_unregistered"
	integrationRepoInactiveDisabled     integrationRepoState = "inactive_disabled"
	integrationRepoInactiveUnactivated  integrationRepoState = "inactive_unactivated"
	integrationRepoActive               integrationRepoState = "active"
	integrationRepoIndeterminate        integrationRepoState = "indeterminate"
)

type integrationRepoDecision struct {
	State    integrationRepoState
	Root     string
	Worktree git.Worktree
	Record   central.RepoRecord
	Roots    paths.Roots
	Err      error
}

type integrationEvent struct {
	Harness   string
	Kind      string
	Repo      string
	SessionID string
	WatchPID  int
}

var supportedIntegrationHarnesses = map[string]struct{}{
	"antigravity": {},
	"claude-code": {},
	"codex":       {},
	"cursor":      {},
	"opencode":    {},
	"pi":          {},
}

var supportedIntegrationEvents = map[string]struct{}{
	"session_open":     {},
	"activity":         {},
	"soft_boundary":    {},
	"logical_boundary": {},
	"session_close":    {},
}

func newInternalIntegrationEventCmd() *cobra.Command {
	var event integrationEvent
	cmd := &cobra.Command{
		Use:    "event",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			event.Repo, _ = cmd.Flags().GetString("repo")
			return runIntegrationEventWithOutput(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout(), event, sendInternalHint)
		},
	}
	cmd.Flags().StringVar(&event.Harness, "harness", "", "Integration name")
	cmd.Flags().StringVar(&event.Kind, "event", "", "Normalized integration event")
	cmd.Flags().StringVar(&event.SessionID, "session-id", "", "Optional integration session identity")
	cmd.Flags().IntVar(&event.WatchPID, "watch-pid", 0, "Optional integration process id")
	_ = cmd.MarkFlagRequired("harness")
	_ = cmd.MarkFlagRequired("event")
	return cmd
}

func runIntegrationEvent(ctx context.Context, in io.Reader, event integrationEvent) error {
	return runIntegrationEventWithSender(ctx, in, event, sendInternalHint)
}

type integrationHintSender func(context.Context, string) error

func runIntegrationEventWithSender(ctx context.Context, in io.Reader, event integrationEvent, send integrationHintSender) error {
	return runIntegrationEventWithOutput(ctx, in, nil, event, send)
}

func runIntegrationEventWithOutput(ctx context.Context, in io.Reader, out io.Writer, event integrationEvent, send integrationHintSender) error {
	if _, ok := supportedIntegrationHarnesses[event.Harness]; !ok {
		return fmt.Errorf("acd internal integration event: unsupported harness %q", event.Harness)
	}
	if _, ok := supportedIntegrationEvents[event.Kind]; !ok {
		return fmt.Errorf("acd internal integration event: unsupported event %q", event.Kind)
	}
	// Antigravity expects every hook command to return a JSON object on stdout.
	if event.Harness == "antigravity" && out != nil {
		defer func() {
			_, _ = io.WriteString(out, "{}\n")
		}()
	}

	normalized, err := normalizeIntegrationEvent(in, event)
	if err != nil {
		logIntegrationSessionOpenFailure(event, err)
		return nil
	}

	// Hooks report file activity. Session endings never select a publication
	// target, and session/prompt identities are unnecessary for protection.
	err = send(ctx, normalized.Repo)
	if err != nil {
		logIntegrationSessionOpenFailure(normalized, err)
	}
	return nil
}

func normalizeIntegrationEvent(in io.Reader, event integrationEvent) (integrationEvent, error) {
	event.Harness = strings.TrimSpace(event.Harness)
	event.Kind = strings.TrimSpace(event.Kind)
	event.Repo = strings.TrimSpace(event.Repo)
	event.SessionID = strings.TrimSpace(event.SessionID)

	if event.Repo == "" && (event.Harness == "codex" || event.Harness == "cursor" || event.Harness == "antigravity") {
		payload, err := decodeHookStdinPayload(in, "acd internal integration event")
		if err != nil {
			return event, err
		}
		switch event.Harness {
		case "cursor":
			event.Repo, err = resolveCursorIntegrationRepo(payload)
		case "antigravity":
			event.Repo, err = resolveAntigravityIntegrationRepo(payload)
		default:
			event.Repo, err = integrationPayloadRepo(payload)
		}
		if err != nil {
			return event, err
		}
	}

	if event.Repo == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return event, fmt.Errorf("acd internal integration event: get working directory\nDetails: %w", err)
		}
		event.Repo = cwd
	}
	return event, nil
}

func integrationPayloadRepo(payload map[string]any) (string, error) {
	value, present := payload["cwd"]
	if !present || value == nil {
		return "", nil
	}
	repo, ok := value.(string)
	if !ok {
		return "", errors.New("acd internal integration event: cwd must be a string")
	}
	return validateHookEmitScalar("cwd", repo, "acd internal integration event")
}

func resolveCursorIntegrationRepo(payload map[string]any) (string, error) {
	if roots, ok := payload["workspace_roots"].([]any); ok {
		for _, item := range roots {
			root, ok := item.(string)
			if !ok || strings.TrimSpace(root) == "" {
				continue
			}
			root, err := validateHookEmitScalar("workspace_roots", root, "acd internal integration event")
			if err != nil {
				return "", err
			}
			candidate, err := nearestGitMarkerRoot(root)
			if err == nil && candidate != "" {
				return candidate, nil
			}
		}
	}
	if cwd, err := integrationPayloadRepo(payload); err != nil {
		return "", err
	} else if cwd != "" {
		return canonicalHookPath(cwd), nil
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("acd internal integration event: get working directory\nDetails: %w", err)
	}
	return canonicalHookPath(wd), nil
}

func resolveAntigravityIntegrationRepo(payload map[string]any) (string, error) {
	cwd, err := integrationPayloadRepo(payload)
	if err != nil {
		return "", err
	}
	cwd = strings.TrimSpace(cwd)
	if cwd != "" {
		if candidate, gitErr := nearestGitMarkerRoot(cwd); gitErr == nil && candidate != "" {
			return candidate, nil
		}
	}
	firstWorkspace := ""
	if raw, present := payload["workspacePaths"]; present && raw != nil {
		roots, ok := raw.([]any)
		if !ok {
			return "", errors.New("acd internal integration event: workspacePaths must be an array")
		}
		for _, item := range roots {
			root, ok := item.(string)
			if !ok || strings.TrimSpace(root) == "" {
				continue
			}
			root, err := validateHookEmitScalar("workspacePaths", root, "acd internal integration event")
			if err != nil {
				return "", err
			}
			if firstWorkspace == "" {
				firstWorkspace = root
			}
			if candidate, gitErr := nearestGitMarkerRoot(root); gitErr == nil && candidate != "" {
				return candidate, nil
			}
		}
	}
	if cwd != "" {
		return canonicalHookPath(cwd), nil
	}
	if firstWorkspace != "" {
		return canonicalHookPath(firstWorkspace), nil
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("acd internal integration event: get working directory\nDetails: %w", err)
	}
	return canonicalHookPath(wd), nil
}

func evaluateIntegrationRepo(ctx context.Context, repo string) integrationRepoDecision {
	root, err := nearestGitMarkerRoot(repo)
	if err != nil {
		return integrationRepoDecision{State: integrationRepoIndeterminate, Err: err}
	}
	if root == "" {
		return integrationRepoDecision{State: integrationRepoInactiveNoGit}
	}

	roots, err := paths.Resolve()
	if err != nil {
		return integrationRepoDecision{State: integrationRepoIndeterminate, Root: root, Err: err}
	}
	reg, err := central.Load(roots)
	if err != nil {
		return integrationRepoDecision{State: integrationRepoIndeterminate, Root: root, Roots: roots, Err: err}
	}
	record, ok := reg.FindRepo(root)
	if !ok {
		return integrationRepoDecision{State: integrationRepoInactiveUnregistered, Root: root, Roots: roots}
	}
	if record.LifecycleDisabled() {
		return integrationRepoDecision{State: integrationRepoInactiveDisabled, Root: root, Record: record, Roots: roots}
	}
	if !registryRecordHasCanonicalIdentity(record) {
		decision := integrationRepoDecision{Root: root, Record: record, Roots: roots}
		if record.CommonDir == "" && record.RepositoryID == "" && record.WorktreeID == "" {
			decision.State = integrationRepoInactiveUnactivated
			return decision
		}
		decision.State = integrationRepoIndeterminate
		decision.Err = errors.New("acd internal integration event: registered repository has invalid canonical identity")
		return decision
	}

	worktree, err := git.ResolveWorktree(ctx, root)
	if err != nil {
		return integrationRepoDecision{State: integrationRepoIndeterminate, Root: root, Record: record, Roots: roots, Err: err}
	}
	if !registryRecordActivatedForWorktree(record, worktree) {
		return integrationRepoDecision{
			State: integrationRepoIndeterminate, Root: root, Worktree: worktree,
			Record: record, Roots: roots,
			Err: errors.New("acd internal integration event: registered repository identity does not match the worktree"),
		}
	}
	return integrationRepoDecision{
		State: integrationRepoActive, Root: root, Worktree: worktree,
		Record: record, Roots: roots,
	}
}

func nearestGitMarkerRoot(repo string) (string, error) {
	if strings.TrimSpace(repo) == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return "", fmt.Errorf("acd integration gate: get working directory\nDetails: %w", err)
		}
		repo = cwd
	}
	abs, err := filepath.Abs(repo)
	if err != nil {
		return "", fmt.Errorf("acd integration gate: resolve %q\nDetails: %w", repo, err)
	}
	abs = filepath.Clean(abs)
	if real, resolveErr := filepath.EvalSymlinks(abs); resolveErr == nil {
		abs = filepath.Clean(real)
	}
	info, err := os.Stat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("acd integration gate: inspect %s\nDetails: %w", abs, err)
	}
	if !info.IsDir() {
		return "", nil
	}

	for dir := abs; ; dir = filepath.Dir(dir) {
		_, err := os.Lstat(filepath.Join(dir, ".git"))
		if err == nil {
			return dir, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("acd integration gate: inspect %s\nDetails: %w", filepath.Join(dir, ".git"), err)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", nil
		}
	}
}

func logIntegrationSessionOpenFailure(event integrationEvent, cause error) {
	if event.Kind != "session_open" || cause == nil {
		return
	}
	path := harnessHookLogPath(event.Harness)
	if path == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer file.Close()
	line, err := json.Marshal(map[string]string{
		"ts": time.Now().Format(time.RFC3339), "level": "error",
		"msg": "integration event failed", "harness": event.Harness,
		"event": event.Kind, "repo": event.Repo, "cause": cause.Error(),
	})
	if err == nil {
		_, _ = file.Write(append(line, '\n'))
	}
}
