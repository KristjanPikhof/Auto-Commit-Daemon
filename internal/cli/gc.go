package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"time"

	"github.com/spf13/cobra"

	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/central"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/daemon"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/identity"
	"github.com/KristjanPikhof/Auto-Commit-Daemon/internal/paths"

	_ "modernc.org/sqlite"
)

// gcStaleAge is the threshold beyond which a dead-daemon entry is pruned
// per §7.11. 30 days matches the spec.
const gcStaleAge = 30 * 24 * time.Hour

// gcDrop is one entry that gc removed (or would remove). Reason is one of
// "repo-missing" | "state-db-missing" | "daemon-dead-30d".
type gcDrop struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

// gcReport is the §7.11 JSON shape: dropped[] + kept count, plus legacy
// duplicate merges performed before pruning.
type gcReport struct {
	Dropped []gcDrop                        `json:"dropped"`
	Merged  []central.LegacyDuplicateChange `json:"merged"`
	Kept    int                             `json:"kept"`
}

func newGCCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "gc",
		Short: "Remove stale repository registrations",
		Long: `Remove registry entries for repositories that are missing, have no ACD
database, or have been stopped for at least 30 days.

The command does not edit repository databases or protected changes. Run
acd repo list first to review every registration.`,
		Example: `  acd repo list
  acd repo gc
  acd repo gc --json`,
		RunE: func(cmd *cobra.Command, args []string) error {
			jsonOut, _ := cmd.Flags().GetBool("json")
			return runGC(cmd.Context(), cmd.OutOrStdout(), jsonOut)
		},
	}
}

func runGC(ctx context.Context, out io.Writer, jsonOut bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	roots, err := paths.Resolve()
	if err != nil {
		return fmt.Errorf("acd gc: resolve paths\nDetails: %w", err)
	}

	var report gcReport
	now := time.Now()
	err = central.WithLock(roots, func(reg *central.Registry) error {
		merged, err := reg.CleanupLegacyDuplicates(ctx)
		if err != nil {
			return err
		}
		report.Merged = merged
		kept := make([]central.RepoRecord, 0, len(reg.Repos))
		for _, rec := range reg.Repos {
			if reason, drop := gcReason(ctx, rec, now); drop {
				report.Dropped = append(report.Dropped, gcDrop{Path: rec.Path, Reason: reason})
				continue
			}
			kept = append(kept, rec)
		}
		reg.Repos = kept
		report.Kept = len(kept)
		return nil
	})
	if err != nil {
		return fmt.Errorf("acd gc\nDetails: %w", err)
	}

	if jsonOut {
		// Ensure non-nil slices so JSON renders [] not null.
		if report.Dropped == nil {
			report.Dropped = []gcDrop{}
		}
		if report.Merged == nil {
			report.Merged = []central.LegacyDuplicateChange{}
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	if len(report.Dropped) == 0 {
		fmt.Fprintf(out, "No old registrations to remove. Kept %d repositories.\n", report.Kept)
		return nil
	}
	fmt.Fprintf(out, "acd gc: pruned %d entries, kept %d\n", len(report.Dropped), report.Kept)
	for _, d := range report.Dropped {
		fmt.Fprintf(out, "  - %s  (%s)\n", d.Path, d.Reason)
	}
	return nil
}

// gcReason inspects a repo record and returns (reason, true) when it is a
// pruning candidate. Order: repo dir > state.db > dead daemon.
func gcReason(ctx context.Context, rec central.RepoRecord, now time.Time) (string, bool) {
	missing, err := central.AssessMissingRepo(ctx, rec)
	if err == nil && missing.Missing {
		return missing.Reason, missing.SafeToRemove
	}
	if err != nil {
		return "", false
	}
	if !fileExists(rec.StateDB) {
		return "state-db-missing", true
	}
	// A quiet worker may have an old heartbeat even just before it exits.
	// Its last protection scan also counts toward the 30-day grace period.
	pid, lastActivity, err := readDaemonPIDAndActivity(ctx, rec.StateDB)
	if err != nil {
		return "", false
	}
	if pid > 0 && identity.Alive(pid) {
		return "", false
	}
	if lastActivity == 0 {
		// No recorded activity. Only prune if the registry entry is
		// also stale > 30d, otherwise this could be a brand-new repo.
		if rec.LastSeenTS > 0 && now.Sub(time.Unix(rec.LastSeenTS, 0)) > gcStaleAge {
			return "daemon-dead-30d", true
		}
		return "", false
	}
	if now.Sub(time.Unix(int64(lastActivity), 0)) > gcStaleAge {
		return "daemon-dead-30d", true
	}
	return "", false
}

// readDaemonPIDAndActivity reads the singleton daemon_state row from a
// read-only DSN, never running migrations or touching the file.
func readDaemonPIDAndActivity(ctx context.Context, dbPath string) (pid int, activityTS float64, err error) {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("mode", "ro")
	dsn := paths.DatabaseURI(dbPath, q)
	conn, err := sql.Open("sqlite", dsn)
	if err != nil {
		return 0, 0, fmt.Errorf("open\nDetails: %w", err)
	}
	defer conn.Close()
	if err := conn.PingContext(ctx); err != nil {
		return 0, 0, fmt.Errorf("ping: %w", err)
	}
	row := conn.QueryRowContext(ctx,
		`SELECT pid, MAX(heartbeat_ts, COALESCE((SELECT updated_ts FROM daemon_meta WHERE key = ?), 0))
FROM daemon_state WHERE id = 1`, daemon.MetaKeyProtectionObservationEpoch)
	if err := row.Scan(&pid, &activityTS); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("scan\nDetails: %w", err)
	}
	return pid, activityTS, nil
}
