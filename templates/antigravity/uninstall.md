# Uninstall acd from Antigravity

1. Prefer `acd uninstall`, which removes only the verified ACD-owned `"acd"`
   hook group from `~/.gemini/config/hooks.json`. The shipped template
   (`templates/antigravity/hooks.json`) wires three events under `"acd"`:
   `SessionStart`, `PostToolUse`, and `Stop`. If the file contains only the
   `"acd"` group you can delete it outright. If you merged custom named hooks,
   remove only the `"acd"` object (or hook entries whose command contains
   `acd internal integration event --harness antigravity`).
2. Preview the transactional uninstall, which checkpoints enabled repositories
   before stopping the supervisor:
   ~~~bash
   acd uninstall --dry-run
   ~~~
3. Remove protected data only through `acd uninstall --purge-data`, after
   reviewing the exact plan and supplying its second confirmation.

The hook log lives at `~/.local/state/acd/antigravity-hook.log`; remove it if
you want a fully clean slate.

Do not confuse this with repo-local `.agents/hooks.json`; acd never installs
there. If you added acd entries under a project `.agents/` tree manually, remove
them separately.

Purge removes ACD state and private refs across registered worktrees. Project
Git branches, commits, staging, and working files stay unchanged.

Uninstall takes a final checkpoint before stopping protection; it never calls
`acd finish` or publishes pending work. Saved checkpoints and history remain
unless you explicitly approve data removal.
