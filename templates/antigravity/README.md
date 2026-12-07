# Antigravity integration

Install or update:

~~~bash
acd setup --integrations=antigravity
~~~

ACD merges its owned `"acd"` hook group into the user-level
`~/.gemini/config/hooks.json` with three events: `SessionStart`, `PostToolUse`,
and `Stop`. Repo-local `.agents/hooks.json` is not owned or changed. Unrelated
named hook groups remain untouched.

Antigravity runs hooks from the directory containing `hooks.json` and passes the
agent working directory (`cwd`) and `workspacePaths` on stdin. ACD resolves
those paths to the nearest Git worktree and emits an empty JSON object on stdout
so Antigravity receives a valid JSON hook response. `PreToolUse` is
intentionally not wired so ACD never alters Antigravity tool permission
decisions.

Hooks only wake checkpoint protection; Stop never publishes commits. Watching
and bounded polling protect changes when hooks are absent or temporarily fail.

The integration ignores repositories where ACD protection is off. This check is
read-only and happens before ACD opens repository state or contacts a worker.

If a host launcher runs Antigravity with an isolated config directory instead of
`~/.gemini/config/`, keep `~/.gemini/config/hooks.json` as a regular file and
link the isolated file to it (`ln -s ~/.gemini/config/hooks.json
<isolated-config-dir>/hooks.json`), or merge the `"acd"` block directly into
that directory's `hooks.json`. Use `acd doctor` for drift and
`acd uninstall --dry-run` for safe removal.

## Recommended agent instructions

Add the [shared ACD guidance](../agent-guidance.md) to your global or repository
`AGENTS.md` (or `GEMINI.md`), or your tool's equivalent instruction file. Run
`acd setup agents` for the guided preview, or `acd setup agents --manual` for
commands and the instruction copy. Adding the section to a file requires an
explicit choice.

## Agent task completion

Once the requested job and relevant checks are complete, call `acd finish` in
that repository/worktree only if existing user and repository instructions
authorize committing:

~~~bash
acd finish --repo /path/to/worktree
~~~

The purpose is optional context, not a commit message. Describe the problem,
approach, and constraints, plus decisions the diff cannot explain. A longer
quoted argument can span paragraphs and multiple completed changes. Intent
examines it with the code, chooses boundaries and writes reasons. Follow the
[shared agent guidance](../agent-guidance.md). Review the actual commit
boundaries and reasons before handoff. Keep prompt transcripts, secrets, and
customer data out of the context. Hooks do not send or store prompt text.

Advanced `--message` supplies an exact message for one intentional batch and
disables splitting. Reserve it for a user-supplied message or an explicitly
requested single batch.

Local mode creates one complete batch without AI and is the default. Intent
uses the approved provider to group completed goals. Either mode supports
imperative messages (`Fix setup retries`) or Conventional Commits
(`fix: handle setup retries`).

Let ACD choose the commit boundary. Do not stage files, run manual Git commits,
poll for background commits, or retry finish automatically. Report the finish
result; a failed request needs an explicit retry after its reported cause is
resolved. Protection continues independently.
