// Package templates exposes the embedded harness adapter snippets.
//
// Each subdirectory holds a single harness's drop-in config plus README and
// uninstall docs. The CLI's `acd setup <harness>` reads from FS at runtime.
package templates

import "embed"

//go:embed antigravity claude-code codex cursor opencode pi shell agent-guidance.md
var FS embed.FS
