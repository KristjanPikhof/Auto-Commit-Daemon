# Changelog

## Unreleased

### Added

- Antigravity harness integration (`acd setup --integrations=antigravity` and
  `acd setup agents`) merges an ACD-owned `"acd"` hook group into
  `~/.gemini/config/hooks.json` for `SessionStart`, `PostToolUse`, and `Stop`,
  resolves repository paths from Antigravity's `cwd` and `workspacePaths` stdin
  payload, returns `{}` JSON on stdout, and integrates with `acd doctor` and
  `acd uninstall`.

- `acd setup agents` guides tool selection, previews hook and runtime changes,
  and provides copy-ready commands and `AGENTS.md` instructions. Users can
  apply a marked instruction section to a chosen file and explicitly enable
  repository protection. Regular setup points to the guide.

- `acd finish [PURPOSE]` freezes a fresh complete checkpoint, checks the whole
  proposed chain privately, and publishes through one branch update.
- Finish supports exact messages, checked previews, explicit staged consent,
  durable request progress, reconnect, and retry of the same frozen target.
- Local finish works offline as one complete batch. Intent plans completed goals
  from approved redacted diffs within a persisted deadline.

### Changed

- `acd setup -h` and `acd setup agents -h` list all supported hook integrations
  and their target config paths, explain behavior for unlisted tools, and
  normalize `HOME` when shortening paths. Integration setup previews reject
  symlinked hook targets early, and `acd doctor --repo` detects repo-local
  harness configs for the requested repository.

- On macOS, Intent can verify a public HTTPS provider against the system CA
  bundle when the native verifier returns an internal error. Repositories
  no longer need a separate CA file for this failure.

- On macOS, reading a protected file during a scan no longer schedules
  another scan when only the file’s access time changed.

- ACD skips full scans for writes and permission changes to files the last
  scan excluded and Git still ignores. Tracked files, hard links, replaced
  files, creates, deletes, and renames still trigger protection scans.

- Each protection scan uses one Git process to check batches of blob IDs.
  Missing blobs still get written and verified before the checkpoint completes.

- Idle workers no longer write a heartbeat every second. Status checks the
  worker directly, and the supervisor watches for registry changes and exits.

- Repeated launches share a supervisor and one worker per Git common directory.
  On macOS, setup checks that old workers have exited before replacing them.

- Measure parallel subtests in shard timings and refresh the recorded workloads
  so long tests no longer appear to take almost no time.
- Correct finish integration fixtures, wait for checkpoint contents during
  branch transitions, and keep temporary Git locks out of copied test repos.
- Prepare the Go compiler dependencies once before source-check test deadlines,
  while retaining real compilation and the existing timeout checks.
- Split hosted AI support tests into two shards per platform so setup and the
  complete suite fit the existing five-minute job limit.
- Run five hosted integration shards per platform so cold toolchain setup and
  compilation fit the existing five-minute job limit without dropping tests.
- Require Go 1.27.4 for source builds, CI, and releases to include the
  standard-library security fixes that unblock vulnerability checks.
- Shorten the shared agent guidance around when to use ACD, finishing checked
  milestones, supplying useful context, and protecting shared work and staging.
- Let history start and save validate large plans within the requested
  budget instead of a fixed 30-second connection limit. Keep worker errors
  visible and show the tree-check phase before acceptance.
- Order new Xcode source files and declared resource inputs before their
  build references, while preserving reviewed commit memberships.
- Give focused split reviews exact approved diffs when they fit, and
  distinguish added shared-test coverage from real compatibility breaks.
- Give focused split reviews the full commit-message rules and one bounded
  correction for invalid replies, without reusing global correction output.
- Preserve untouched newer merges when rewriting an earlier linear range,
  including their exact side parents, message, author and final tree.
  Refuse a merge whose side branch would retain the selected old commits.
- Independently partition oversized whole-version Intent commits before
  publication, even when the original plan supplies a size explanation.
  Apply the same measured split review to new Intent history rewrites.
- Add boundary context and explicit time budgets to history rewrite.
- Keep new history plans compact by rebuilding candidate trees from pinned
  Git evidence, so larger repositories can retain useful smaller boundaries.
- Fill omitted files in large Intent plans in bounded batches using the
  existing goals and saved reviews. Report assignment progress separately
  from review and global planning.
- Ignore empty path assignments in Intent replies and report the invalid goal
  number if a nonempty assignment cannot be used.
- Use exact change assignments ahead of file and directory defaults. This
  lets Intent split one file's versions while grouping its neighboring files.
- Let an explicit retry fill missing size explanations for an already checked
  whole-version plan before rebuilding and verifying the chain.
- Let Intent assign whole files and coherent directories in one selection.
  ACD expands the selections and checks coverage before verifying the chain.
  A provider's uncertainty about coverage no longer appears as a proven
  conflict in the saved versions.
- Let Intent keep inseparable saved edits together when project checks are
  off. Keep the rest of the work in separate, verified commits.
- Replace Fast and Full with one optional project check. Setup defaults to
  `none`. Existing checks keep their selected command and timeout, and saved
  requests keep their verification identity.

- Let checked Intent finishes split a named recorded file version by exact
  lines in the existing correction call when it blocks independent commits.
  Keep other recorded changes and completed reviews, and verify the full chain.
- Show checkpoint scan totals and retained versions during Intent finish.
  Distinguish evidence preparation, planning, commit checks, and publication,
  and explain when the Intent attempt runs out of time.
- Read Intent checkpoints in batches so a branch with more than 256 saved
  checkpoints can finish. Verify the complete commit chain before publishing it
  in one branch update.
- Simplify Intent verification, error handling and finish guidance.
  Use one candidate verifier and keep preview flags with their commands,
  preserving checks, deadlines and command output.
- Give each candidate check its approved command timeout in new generated
  Intent requests. Use the saved attempt deadline for the whole chain so several
  valid checks do not exhaust a single command's budget during preparation.
- Measure each new generated Intent commit against a 200-line review target.
  Require smaller complete steps or a concrete explanation in the Git body
  when a larger change must stay together. Show measured sizes in previews and
  combine size and project-check feedback within the existing single correction.
  Preserve older frozen requests and exact-message behavior.
- Reject placeholder explanations such as "fix both" in new generated plans.
  When available versions cannot support useful boundaries, explain how to
  start a new finish with project checks or smaller completed milestones.
  Clarify the splitting capabilities of each verification setting.
- Use Responses with high reasoning for `gpt-6.1-terra` global planning
  and medium reasoning for evidence reviews,
  retaining the configured model and endpoint. Keep strict tools, bounded
  calls, cancellation and private checkpoints; never fall back to another API.
- Preserve exact selectable code in global planning. Source requests up to
  128 KiB go directly to planning; larger inputs receive bounded reviews of
  mechanisms and prerequisites alongside the complete annotated source.
  Keep duplicate per-line coordinates local; retain every edit ID in its code.
  Plan all independent outcomes before ownership, without a remainder goal.
  Allow tested feature prerequisites before their separate UI integration when
  the frozen caller line couples feature wiring to a new layout.
- Assign source ownership within each file instead of overlapping per-goal
  ranges or one long global list. Preserve the global correction for useful
  planning feedback. Map compiler locations to already-approved frozen edit IDs
  without sending source lines or signatures.
  New requests can stage new Go and Swift files from exact frozen lines, so
  independent features need not share a commit with Settings or layout work.
  Collect all candidate failures within the existing budget for one correction;
  never pin or publish a rejected chain. Older frozen requests keep their rules.
- Keep finish context optional in Local and Intent. Accept longer handoffs with
  decisions and constraints for the planner to examine alongside code changes.
  Require reasons in AI-generated messages; preserve advanced exact overrides
  and original Local history messages without requiring an explanatory body.
  Keep exact overrides outside the main examples and clarify agent guidance.
- Let new final-only Intent requests split existing text files by purpose using
  exact frozen lines when approved project checks are configured. Check every
  intermediate commit before publication and use the existing bounded correction
  for failed source checks without sharing raw command output. Preserve older
  request identities and prepared recovery proofs.
- Run three support packages at once in the default local gate and refresh CLI
  shard weights from measured runtimes. Keep the two-test limit within each
  package and all existing cases.
- Run local Git support cases in two sequential shards with measured weights.
  Keep three support processes, share compiler artifacts across isolated test
  homes, and avoid repeated Git fixture setup commands without dropping cases.
- Wrap generated Intent message bodies without changing their wording, so long
  lines do not consume a provider correction. Keep exact user messages unchanged
  and continue to reject invalid structure and overlong subjects.
- Require generated Intent messages to include the planner's specific decision
  reason in the published body. Separate distinct problems, keep cohesive
  features complete, and explain when recorded versions cannot support a useful
  split instead of publishing a mixed batch. Keep older saved plans readable.
- Confirm unchanged paths referenced in approved diffs so Intent can recognize
  an existing resource without receiving unrelated names or unchanged content.
- Retain named interfaces and consumers in evidence reviews so planning can
  keep definitions before their callers. Cover a real undefined-field split
  with compiler checks before branch publication.

- Refresh integration-test timings from complete Ubuntu and macOS CI runs so
  the four shards share the current workload and leave room for runner setup
  and cleanup within the five-minute job limit.

- Run AI package tests separately from the other support packages in hosted CI
  so cold builds have room within the five-minute job limit. Keep all tests,
  race checks, and the full local gate.

- Allow finish evidence summaries up to 4,096 characters per fragment. Keep
  behavior and dependency details for the global planner without forcing a
  one-sentence summary. Combined provider request limits still apply.

- Enforce strict function schemas for OpenAI-compatible finish requests, using
  a supported summary length pattern and bounded evidence-review guidance.
  Keep local validation and complete summaries. Report exhausted planning time
  as `provider_deadline` and suggest a longer explicit retry of the saved target.
- Allow up to 128 bounded evidence-review calls and a 2 MiB global catalogue for
  large Intent finishes. Keep raw-diff reviews at 512 KiB, omit local cache
  digests from provider context, and retain complete local review proof.
- Recheck saved publication chains in bounded Git batches so thousands of
  commits do not require thousands of extra process launches during publication
  or preservation. Keep exact tree and parent verification.

- Require Go 1.27.3 or later for source builds and use Go 1.27.3 in CI and
  releases, fixing the certificate verification vulnerability GO-2026-6809.
- Update `golang.org/x/sys` to v0.49.0 and `modernc.org/sqlite` to v1.61.0,
  with the matching `modernc.org/libc` v1.79.0 and required indirect dependencies.
- Update `actions/upload-artifact` to v7.0.2 and `goreleaser/goreleaser-action`
  to v7.3.0, keeping both actions pinned to their release commit hashes.

- Save validated finish evidence reviews durably and reuse them on explicit
  retry only when the exact frozen evidence, provider configuration, and review
  instructions match. Report completed and reused fragments. Add
  `acd finish --timeout 15m` to give a new attempt a bounded planning budget
  without changing provider settings or the saved target. Reconnection never
  extends an active deadline.

- Correct an invalid evidence review once without repeating accepted reviews.
  Cap each review at 32 fragments. Keep the bounded call budget and deadline,
  reserve context room for bounded feedback, and identify the exact fragment
  and summary constraint on failure.
  Run at most four immutable reviews concurrently to keep smaller observation
  batches within the existing deadline; reserve budgets and write state serially.

- Review large Intent batches in bounded evidence calls before one global commit
  plan. Preserve every diff byte, recorded identity, and whole-target verification;
  fragments never prescribe commits. Reserve review calls durably under the
  same deadline as one global plan and at most one global correction. Retain
  review provenance and report review counts separately. Small finishes keep
  their direct planning path. Reuse blob metadata within a finish so repeated
  versions do not repeat identical Git reads.

- Remove the separate 128 KiB per-file diff limit. Bound complete textual
  evidence for finish and history planning with `ai.max_input_bytes`, defaulting
  to 8 MiB and configurable from 128 KiB through 64 MiB. Each encoded provider
  exchange remains bounded by its context and configured input limits. Keep
  complete redacted diffs and whole-target verification.

- Require approved redacted code diffs for all Intent planning, including
  previews, exact messages, and history message rewrites. Intent setup includes
  sharing in its approval review. Existing privacy settings survive upgrade;
  disabled sharing needs approval before a new Intent request. Local stays
  offline, and binary-only finish still needs context or an exact message.
- Plan useful Intent steps within a feature and include a grounded reason or
  practical impact in generated messages. Help explains that `--message`
  disables splitting; previews show proposed boundaries.
- Freeze current checkpoint versions for safe same-file Intent steps. Preserve
  selected versions through retention and retry without absorbing later saves;
  order the commits by their dependencies and each commit's versions by recorded
  order. Keep exact-message and staged-selection requests on final-only evidence.

- Allow repeated setup in repositories created with the finish workflow while
  background checkpoints continue.
- Restore compact repository rows in `acd list`. The default prints one
  scrollable snapshot; use `--watch` for live refresh and `--verbose` for details.
  Linked worktrees have distinct labels even when their repository names match.

- File edits, hooks, idle time, and shutdown save checkpoints without AI,
  credentials, project checks, or new publication. Startup can settle a previously
  authorized prepared mutation only from its exact saved proof. `acd off` saves
  a final checkpoint.
- Fresh installations use Local mode and imperative messages. Explicit Intent,
  message styles, privacy, and verification choices survive upgrade; legacy Event
  settings become Local batches.
- Remove continuous replay, waiting candidates, drains, automatic history repair,
  fallback publication, experiments, and their obsolete settings and command aliases.
  The first-release `commit-all` compatibility command delegates only to finish.
- Remove unused Git repair engines, the retired history request queue, and their
  obsolete tests. Keep archive recovery and current history safety checks.
- Remove unused legacy message-rewrite and environment-loading paths with their
  stale tests. Keep current history safety and finish read-pool coverage.
- Settings Save/Apply is reviewed and synchronous without a provider probe.
  Connection tests remain separate explicit actions.
- History rewrite shares the completed-goal model, retains saved-plan review and
  apply, authors and exact versions, and supports offline Local rewriting.
- Status, list, history, doctor, and diagnostics distinguish saved work, branch
  commits, recovery preservation, active requests, and required user action.

### Fixed

- Retain validated evidence reviews after a retry preview and when another
  parallel review fails, so explicit retries do not repeat completed reviews.
- Honor the finish attempt's saved deadline in provider exchanges. An explicit
  longer budget no longer hits the provider's shorter configured timeout.
- Report partial evidence-review progress without treating an unknown total as
  complete. Size failures identify the reported bound instead of suggesting
  that one setting can change every limit.
- Preserve bounded, redacted OpenAI-compatible rejection messages so a failed
  finish explains the provider error instead of hiding it behind HTTP status.

- Explain remaining uncommitted files after finish, show the saved snapshot's
  time, and print repeated project-check results once. Read only relevant paths
  from retained checkpoint versions during Intent preparation.
- Read long process command lines completely during ownership checks and
  diagnostics, so unrelated processes cannot prevent safe recovery.
- Treat deadline-cancelled Git reads in `acd list` as incomplete checks. Keep
  those rows visible with unknown coverage and counts instead of false
  repository failures and doctor instructions.
- Include required code-sharing approval when saving an existing Intent
  configuration, so users can review and approve it without reselecting Intent.

- Keep old failed finish requests out of current status and retry suggestions
  when current work is already committed. Retain request details in verbose
  output and JSON. Separate optional commands from required actions, report
  automatic retries as automatic, and collapse repeated setup progress.

- Record finish completion before releasing Git locks, avoiding a race that left
  successful commits marked as needing attention.
  Retain the filesystem cause when acquiring a Git lock fails.

- Keep macOS setup hook changes tied to their reviewed preview. Changed hooks
  require a fresh preview, and choosing no hooks stays an empty selection.

- Show interrupted finish recovery in doctor, status, list, and JSON even while
  protection is scanning. Explicit support recovery preserves the saved request
  and releases its block without changing current files, branches, or staging.
- Retain recorded publication success when a later recovery attempt encounters
  branch movement or changed Git state.

- Shorten console messages, help, settings labels, and next steps. Keep technical
  causes in diagnostic details and preserve machine-readable values.
- Keep repositories requiring action visible in `list`, show their next step,
  and use readable repository blocks. Redirected watch output has no screen
  control characters. Quiet startup hides the optional waiting line.
- Report completed history rewrites, show uninstall plans before confirmation,
  and warn when forced stop cannot confirm the latest save. Show status errors
  once and direct blocked finish requests to doctor rather than retry.
- Distinguish project commands that ran, reused results, structure-only checks,
  and unconfigured checks. The uninstall script uses the reviewed CLI workflow.

- Keep stopped repositories stopped during uninstall instead of waiting for
  absent workers or restarting a prepared finish.
- Ask for a missing API key before saving Intent settings for an OpenAI-compatible
  provider. Setup previews distinguish required, reused, and newly entered
  credentials; upgrades reject first-setup flags instead of silently ignoring them.
- Honor root and nested Git ignore rules during fresh finish scans, including
  scans without a supplied ignore checker. Excluded checkpoint entries cannot
  enter a new finish target.
- Preserve tracked files omitted by sparse checkout when finishing changes,
  including repositories that use a sparse index. Do not count those omitted
  files as saved deletions in status.
- Keep restarted protection workers running after maintenance or restart
  requests end, and stop them with their supervisor.
- Keep state databases at the requested path when repository names contain
  `?`, `#`, or literal percent escapes.
- Treat captured filenames literally in Git tree and index lookups.
- Verify the exact private ref before reusing an unchanged checkpoint as
  protection evidence, and report invalid pins in read-only status views.
- Save prepared history rewrite proof with full SQLite synchronization before
  moving a Git branch.
- Reject unsupported provider response versions in messages-only history
  planning through the same bounded correction used for invalid goals.
- Report ambiguous finish and history publication as requiring action while
  continuing to report healthy checkpoint protection separately.
- Require Go 1.26.9 or later for the standard-library security fixes.
- Exclude compiler index caches under `-Xcc/` from capture and watching.
- Honor checkpoint deadlines and retain project command output, exit status, and
  descendant cleanup during verification.
- Preserve live worktree files, the native index, excluded tracked entries, and
  submodule entries while building and publishing an explicit finish target.
- Keep later edits protected and outside accepted requests. Worker restarts fail
  interrupted planning retryably and recover prepared publication only from exact
  saved branch/index evidence without another provider request.
- Preserve legacy captured versions and immutable migration/retention provenance.
  Read-only commands do not activate migrations or consult providers.
- Batch legacy object and private-ref checks during upgrades and worker startup,
  so large saved histories do not delay checkpoint protection with one Git
  transaction per archived commit.
- Reuse immutable legacy commit pins when later checkpoints change the inventory,
  while retaining each manifest's exact snapshot and provenance.
- Read original commit IDs from saved rewrite group members during upgrades,
  instead of treating each member's JSON object as a commit ID.
- Keep a healthy worker running when `acd on` is repeated, and wait for the
  selected worktree's worker to become ready before confirming protection.
- Leave the last completed `acd list` dashboard visible after Ctrl-C.
- Keep lengthy legacy errors out of routine human status output. Full evidence
  remains in JSON diagnostics.
- Separate legacy archive attention from current protection, finish publication,
  and history rewrite. Rewriting reads the selected current Git commits;
  prepared finish recovery uses its own exact publication proof.
- Make purge uninstall include verified new checkpoints and remove owned ACD
  runtime files, repository state, and private archives across registered worktrees.
  Preserve project Git history, staging, and live files; report unavailable targets.
- Reject symlink ancestors during scans, including directories replaced between
  enumeration and reading, while saving readable siblings in partial checkpoints.
- Reject symbolic private pins and hold Git's native ref lock through checkpoint
  completion. Preserve valid legacy objects even when another archived ID is malformed.
- Allow a newly reviewed settings Save to replace interrupted approval without
  using pending settings or accepting a stale review.
- Remove obsolete drain RPC routes and use current commands in archived recovery
  guidance.
- Replace retired test fixtures with real protection and explicit-finish scenarios,
  use observable lifecycle milestones, and balance the retained local/hosted lanes.

## v2026-10-04

### Fixed

- Stream large regular files into durable Git objects instead of stopping
  checkpoint protection at the capture buffer threshold. Binary planner input
  contains metadata only.
- Save readable work in explicit partial checkpoints when eligible files cannot
  be read. Retain the last complete checkpoint and prevent incomplete restore
  or barrier proofs. Independent documentation can continue publishing past
  held queue prefixes in Event mode.
- Bound Intent provider work with a restart-safe deadline and use local messages
  for safe fallback groups without a second call to an unavailable provider.
  Local messages recover from rejected symbol-only subjects, and native planner
  metadata preserves text-diff truncation.
- Preserve validated Intent groups and their dependency order during offline
  recovery. Message repair keeps candidate membership and purpose intact.
- Report capture health consistently across status, list, doctor, diagnose, and
  recovery. Recovery no longer reports healthy publication state as complete
  protection or claims a repair was applied when nothing changed.
  Capture retries keep manual pauses and other required actions visible; status
  and list agree on checkpoint stalls, including scans with empty queues.
- Keep verification recovery visible when checkpoint coverage is incomplete.
  Stopped workers no longer appear to be actively scanning for checkpoints.
- Preserve published captures referenced by completed publication drains during
  retention, preventing foreign-key failures.

### Changed

- Repository schema v29 stores checkpoint coverage, eligible capture failures,
  and provider deadlines. Existing checkpoints retain complete coverage.
- `capture.max_file_bytes` now controls buffering rather than file eligibility.
- Update Bubble Tea to 2.0.10, which skips terminal queries when input is disabled.
- Update CI artifact uploads to `actions/upload-artifact` 7.0.1.

## v2026-09-27

### Changed

- Intent planner guidance favors complete, purposeful steps: separate useful
  preparatory refactors from features when safe, keep supporting tests and
  edits together, and explain broader behavior changes from available evidence.
  Both planner versions identify goals before grouping files, require a reason
  for each split, and keep available corrections with their unpublished change.
  Examples cover caller/helper order, document links, and shared screen updates.

- The default OpenAI-compatible model is `gpt-6-luna` across setup, settings,
  and provider requests. Explicitly configured models keep their saved values.

- `acd config` and `acd config edit` open an editable settings menu with visible
  global/repository scope, masked API-key entry, and one reviewed Save action.
  Global saves queue inherited changes for enabled repositories. Editing one
  field preserves other overrides; individual fields can return to inheritance.
  The old settings lab UI was removed; `acd settings` opens the same editor.

- First setup recommends AI semantic commits with Everyday checks. Local automatic
  commits remain explicit and offline. Unattended first setup requires a provider
  choice; upgrades and configuration editing preserve existing choices.
- Default status separates current checkpoint coverage, branch commits, and recovery.
  `--verbose` keeps operational details available. JSON adds publication outcomes
  while retaining the deprecated publication booleans for compatibility.
- Commit-all previews paths, queued work and staging consumption, and rechecks
  interactive approval against the frozen checkpoint membership. New paths
  arriving during protection require a refreshed confirmation. Bare restore
  offers a terminal checkpoint picker.
- Commit-all preserves staging added while checkpoint protection is pending.
  Schema v27 saves the approved index identity for checks under Git's index
  lock, including after restart. Older requests require renewed staging review.
- Schema v28 records recovery reason codes and evidence hashes separately from
  display errors.
  Correcting credentials can resume the selected enabled AI repository through
  validated runtime activation, preserving its settings and privacy approvals.
- Production integration tests run in four required shards on both Linux and
  macOS. Measured test manifests include tests, examples, and fuzz targets with
  their seed corpora.
  Obsolete command implementations and their redundant tests were removed;
  supported compatibility commands use current operations.

### Fixed

- Balanced Intent no longer applies evidence-fallback size limits to a valid
  repaired semantic plan. Forced aging can continue a wider existing group
  without turning the repaired plan back into an invalid wait.
- Existing runs stopped by that error can retry automatically once when saved
  plan and membership evidence proves the cause. Recovery retains the frozen
  target and repeats checkpoint and publication checks.
- Commit-all reads saved progress when a worker socket disappears without
  mistaking a saved run for a working process. Doctor shows the recorded cause
  instead of pointing back to itself, and diagnose JSON reports blocked
  publication as `needs_action` even when the files are protected.

- Repository discovery resolves worktree and Git paths in one Git call, reducing
  startup work for hooks and commands.
- Cancelled recovery transactions let Git release its ref locks before stopping,
  so a later recovery attempt can proceed.
- Checkpoint waits keep their timeout reason and rejected-checkpoint details
  when the deadline interrupts a Git or database lookup.
- Slow external-history checks now record their timeout even when Git reports
  a killed process, so the affected capture does not remain pending indefinitely.
- Internal setup and readiness checkpoints no longer make idle repositories
  appear recently active in `acd list`. Slow optional Git checks retain known
  activity and unfinished work instead of dropping those rows.
- Slow AI and project verification no longer prevent new checkpoint protection.
  Evaluation results are checked against current ownership before publication.
  External Git movement can now resolve through `recovery_published` or
  `recovery_archived` decisions before the old publication race path runs.
- Temporary AI failures keep work protected and retry with durable capped backoff.
  They no longer silently produce deterministic messages or exhaust semantic
  correction attempts. Explicit provider changes use verified recovery.
- Planner-error and singleton rates use actual sample counts. Small samples remain
  visible without raising a full-window warning.


## v2026-09-15

### Changed

- `acd list` shows repositories active in the last hour and keeps unfinished
  work visible. Hook activity survives session closure, idle warnings no longer
  fill the compact view, and rows keep their positions during terminal refreshes.
  `--all` and JSON remain exhaustive; compact exit status follows visible rows.
- Updated `golang.org/x/sys` to `v0.48.0` and `modernc.org/sqlite` to `v1.58.0`,
  with their supporting dependencies.

### Fixed

- Setup now configures a Git identity in its scratch repository so the isolated
  publication self-test can create commits without the user's global Git config.

- Checkpoint maintenance failures report the actual error instead of claiming
  storage is over budget. Retries back off to fifteen minutes, survive restarts,
  and clear the failure after recovery. Interrupted pruning retains its ref
  proofs, and maintenance warnings no longer hide publication safety blocks.

## v2026-09-02

### Changed

- Updated `charm.land/bubbles/v2` from `v2.2.0` to `v2.2.1`, which includes
  an upstream fix for word-left navigation at a textarea boundary.
- GitHub Actions now runs CLI and daemon test shards in dedicated Ubuntu and
  macOS jobs. Support and timing-sensitive tests run separately, while repeated
  daemon, Git, and state tests use smaller Ubuntu shards. Pull request jobs have
  a five-minute limit and superseded runs stop automatically.
- `acd history rewrite` now groups adjacent, same-author commits by intent and
  proposes one message per resulting commit. The preview shows the selected and
  resulting counts, member commits, and grouping reasons. Use
  `--messages-only` to preserve every existing commit boundary. Saved plan
  editors can change adjacent group boundaries without allowing commit reorder,
  omission, mixed authors, or empty net changes.
- Grouped rewrite apply maps every old member OID to its new grouped commit,
  verifies the final tree before moving the branch, and reconciles ACD records
  with a set-based many-to-one update. Existing saved message-only plans remain
  usable. Repository state schema is now v26.
- History rewrite checks Intent mode and the commit message provider before it
  prints the selected commits. If setup blocks planning, the error names the
  effective provider and its scope, confirms that Git history is unchanged,
  and shows how to configure the repository or use valid global defaults.
  Interactive setup now uses the same provider names, explains that Local
  rules do not support history rewrite, and keeps internal preset and runtime
  details out of the normal preview.

### Fixed

- Harness integrations now use one fail-open event command. It checks the
  nearest Git root against the read-only registry before it opens repository
  state or contacts the supervisor. Hooks silently ignore unregistered,
  disabled, unactivated, and non-Git workspaces, including nested repositories
  under a registered parent. Active tool events no longer send duplicate
  session-open and wake requests, and session-start failures remain available
  in the harness log without interrupting the coding tool.
- Intent replay now starts from the repaired tree after a history repair and
  rejects any generated commit tree that changes paths outside its frozen
  captures. A later candidate can no longer put replaced file states back into
  the branch.
- ACD can now settle a frozen publication target left by the older replay bug
  when the immediate external child is fully explained by one or more adjacent,
  completed Intent repairs and the remaining frozen captures. It locks the
  proof and live branch, then updates the capture ledger, shadow, and branch
  token together. Newer captures stay pending, descendant commits are
  preserved, and the live index and worktree are never changed.
- Repeated plan preflight failures stop at `needs_action` after semantic
  recovery and local recovery fail against the same evidence. Status now marks
  an overdue `retrying` phase as stalled instead of reporting endless work.
- Intent dependency graphs now keep every hard ordering edge and trim only
  excess soft evidence. Drains stopped by the older shared edge limit resume
  automatically; a real hard-edge overflow or cycle still needs attention.
- Intent candidate retries now extend a deterministic successor chain instead
  of exhausting 128 lifetime IDs. An older drain stopped at that limit resumes
  only after ACD proves the complete terminal history and frozen target.
- A frozen semantic-message outage no longer waits forever after a failed probe
  at the longest provider backoff. If a newer deterministic Intent runtime is
  already applied, ACD preserves the whole unpublished chain on a recovery ref
  and recaptures the live work for that runtime. Remote replacements still
  require an explicit retry or force recovery instead of being assumed healthy.

## v2026-08-30

### Changed

- Repository state schema is now v25. Version 24 records the exact captures
  owned by each new Intent repair. Version 25 freezes the commit strategy,
  message format, configuration revision, and provider for every publication
  drain, so restart recovery cannot reinterpret Intent work as Event work.
  Historical repair rows remain legacy evidence without invented membership.
- `acd list` and `acd status` now show the commit mode, full protected queue,
  active drain or recovery target, current publication phase, and time since
  durable queue progress. Planning, replanning, provider calls, provider
  waits, verification, publication, and automatic recovery are visible without
  reading daemon logs.
- Worker activity hints now wake immediately once and coalesce follow-up hints
  during a burst. Transient waits back off, idle safety polling can
  stretch to two minutes, and bounded checkpoint retention runs hourly. This
  reduces idle CPU use without weakening capture coverage.
- The README and setup guides now explain the normal workflow from file changes
  to protected checkpoints, Intent grouping, semantic local commits, and clean
  Git history. They also explain that ACD rejects, retries, or rebuilds an
  invalid AI plan while the checkpoint remains protected. Release archives
  include the workflow image, and installer output now directs users to run
  `acd setup` once, then `acd on` and `acd status` in each repository.

### Fixed

- Intent mode now fails closed when an explicitly configured semantic provider
  cannot be built. Missing credentials, invalid provider settings, and provider
  outages wait for recovery instead of silently creating deterministic or
  generic filename-based commit messages.
- Status metadata now follows the active runtime revision, so hot-applied
  Intent thresholds and provider details no longer look like stale startup
  settings. Completed historical drains no longer appear as current work, and
  recoverable verification failures show automatic replanning instead of a
  false request for user action. Status and list now treat protected recovery
  snapshots as resolved, while active failed or blocked captures cannot be
  reported as published while ACD asks for recovery. Detailed diagnostics now
  describe the aggregate as all protected checkpoints resolved in Git instead
  of implying that only the latest checkpoint matters.
- ACD can now prove and adopt a completed ACD-owned Intent repair after a crash
  or restart. Frozen publication targets do not absorb later captures, and the
  remaining queue continues without an `acd off` and `acd on` cycle.
- A repeatedly failed Intent candidate no longer hides later captures that may
  complete it. ACD looks ahead for companion paths, replans the bounded
  completed checkpoints in capture order, and keeps recovery active until the
  frozen target is resolved.
- Provider cooldowns, temporary verification resource failures, and live-index
  reconciliation races now preserve the exact target and retry with backoff.
  These waits no longer create a false action request or a tight replay loop.
- Intent repair now preserves the live capture baseline, and replay recognizes
  file updates that are already applied. Partial repairs no longer recapture
  unchanged dirty files or stall on duplicate operations from an older drain.
- The supervisor now starts at most two repository workers at once and releases
  a startup slot after two minutes if its initial checkpoint is still retrying.
  One unhealthy repository cannot block the rest of the fleet. Compatible
  setup also waits through the bounded fleet readiness window and replaces a
  rebuilt binary when its content changed but its source identity did not.

## v2026-08-27

### Fixed

- Exact-chain recovery now retires any Intent candidate that still refers to
  a recovered or already published capture. Later edits are planned from the
  current branch state instead of stale before-state history.

## v2026-08-25

### Changed

- Race tests now split the two largest packages into isolated processes and
  spread repeated stress checks across CI runners. Timing-sensitive cases still
  run with the race detector, but without competing workloads.
- Intent planning now validates a local hard-dependency baseline before it
  reserves a provider attempt. Native v2 providers can refine that baseline,
  while invalid local state records a skipped call with its finding codes.
- Planner diagnostics now separate provider attempts from replay-error repeats
  and report preflight, cache rebuild, and provider-skip outcomes.
- Updated Lip Gloss to 2.0.6 and ANSI to 0.11.8 for terminal rendering fixes.
  SQLite 1.56.0 includes the upstream journal rollback correction, and CI and
  release workflows now use `actions/checkout` 7.0.1.
- Updated Bubbles to 2.2.0, Bubble Tea to 2.0.9, and SQLite to 1.57.0. The
  terminal updates fix screen cleanup and keyboard restoration, while the
  SQLite update adds optional connection hardening without changing existing
  DSNs.
- `acd setup` now installs or upgrades the shared runtime without enabling the
  current repository. Run `acd on` in each repository you want to protect; it
  registers, migrates, and enables only that repository. Other mutation
  commands stop and ask for setup when the managed runtime is out of date.

### Fixed

- Intent planning now removes dependency edges after their captures leave the
  active window. Long-lived branches no longer exhaust the 4,096-edge limit
  and stall `commit-all` on already-published history.
- Unordered soft dependency evidence is now normalized before it reaches the
  publication graph. References to earlier generated artifacts no longer stop
  `commit-all` with a reverse-edge error.
- Published-event retention now keeps captures while a restore checkpoint is
  live and retires their membership after its private ref is pruned. Cleanup
  no longer loops on foreign-key errors or leaves stale dependency history.
- Publication barriers now choose the newest eligible checkpoint even when a
  migration resets observation epoch numbering. An older high-numbered
  checkpoint can no longer cause a false `HEAD` mismatch.
- Forced `commit-all` no longer reuses a cached non-forced waiting plan. Plan
  identity now covers the complete planning snapshot, including forced aging
  and hashed captured diffs.
- Invalid planner output now keeps proven groups, repairs safe dependency and
  forced-aging findings locally, and returns to a validated local grouping
  after bounded corrections. Recoverable preflight failures enter local drain
  recovery instead of immediately requiring manual action.
- Publication barriers now require a new completed checkpoint for the exact
  worktree, branch, observation, and `HEAD`. A same-branch commit can no longer
  make stale checkpoint proof eligible for publication.
- ACD now completes stale publication runs when every frozen event is already
  published or safely recovered. Workers reconcile them during startup and
  normal recovery, while `acd support recover` provides the same repair when a
  worker cannot run.

## v2026-08-18

### Added

- `acd setup` now guides a fresh user through Everyday or Maximum Speed,
  imperative or Conventional Commit messages, and a local or OpenAI-compatible
  provider. It reviews and tests the exact provider with synthetic content
  before the rollback-safe install starts.
- First setup can store an OpenAI-compatible bearer token in the protected user
  credential file, honor `ACD_AI_API_KEY`, approve warned HTTP endpoints, and
  save fingerprint-bound global defaults for current and future repositories.
- ACD now creates rootless checkpoint commits and GC-safe private refs before
  work that can change repository or service state. It records checkpoint
  coverage, publication links, retention, and data needed for crash recovery.
- `acd restore` now starts with a mandatory preview. It records the filesystem
  exactly before and after the restore, leaves `HEAD` and the index alone, and
  supports undo, rollback, and forward repair.
- Setup, migration, and uninstall now run as transactions with rollback and an
  isolated self-test. Registry v2 identifies Git common directories and linked
  worktrees, while state schemas v20 through v23 store operations, checkpoints,
  publication drains, adaptive Intent planning runs, and resolved semantic
  plans. Uninstall keeps
  repository data unless the user separately confirms a purge.
- A single user-level supervisor now owns one worker per Git common directory.
  macOS terminals and agent applications share it through peer UID checks, with
  no Full Disk Access requirement. Linux continues to use systemd.
- Intent publication drains now survive disconnects and daemon restarts. They
  freeze the approved target, retain checkpoint membership, and stop only when
  publication finishes or reaches a proven safety block.
- Adaptive Intent planning now records attempts and outcomes across restarts.
  It keeps valid groups while unresolved captures are replanned and records a
  completed outcome even when provider cooldown prevents a remote call. A
  completed plan is revalidated and reused while its fingerprint is unchanged.

### Changed

- `acd list` is again the compact live dashboard for protection health and
  commit progress. It keeps repositories that need action or are working on
  screen, fills the five-row default view with recent activity, and uses paused
  repositories only when space remains. `SAFE`, `DRAIN`, `LEFT`, and `STATUS`
  replace the registration-oriented table; `--all` shows every enabled
  repository and `--verbose` adds operational details. `acd repo list` remains
  the static maintenance inventory.
- Dashboard collection now reads the registry and supervisor once per frame,
  then reads repository databases concurrently with strict time limits and no
  Git scans or migrations. Slow repositories cannot hold up the full view, and
  refresh timing starts after each completed frame. JSON output remains
  exhaustive and adds worker, operational, blocker, activity, and publication
  drain fields without removing existing fields.
- The public CLI now has ten root commands, five product states, one JSON result
  envelope, and hidden compatibility aliases. Help, configuration, status, and
  rewrite output now use direct wording and give the next safe action.
- `acd on` now checkpoints the repository, replaces the managed worker, waits
  for readiness, and runs safe exact-chain recovery. Forward schema upgrades
  must pass the checkpoint barrier first. `acd off` waits for the worker to
  stop, and doctor reports the worker error with the matching repair command.
- `acd commit-all --yes` now checkpoints staged state before using it, keeps the
  worktree unchanged, and follows one frozen target until it completes or hits
  a safety block. Background publication still never consumes staged changes.
- New repositories use deterministic Intent/Fast with structural verification.
  This default needs no provider credential or diff egress. The v19 to v20
  cutover preserves the effective publication settings of existing repos.
- Intent planning waits for the repository settle window, then allows one
  effective remote correction. It repairs only proven missing dependencies and
  falls back to validated local groups when the response remains invalid.
  Logical flushes, durable boundaries, forced aging, and maximum age can still
  release a window.
- Status, diagnose, and doctor now separate active recovery from a real safety
  block. They report checkpoint progress, publication drains, planner attempts,
  local fallback, staged consent, worker health, and sanitized errors. A fresh
  worker completing its checkpoint is shown as normal progress.
- Session-start and active integration hints now fail closed. Idle, stop, and
  close hints log the real failure but return success. Filesystem polling
  remains the protection path when a hint is missing.
- Linked worktrees now keep planner rejects in their own Git directories, and
  shared logs identify both the worktree and Git directory. Exact-chain repair
  checkpoints each enabled worktree, stops the shared worker for the repair,
  and restores protection afterward.

### Fixed

- Fixed deterministic Intent fallback collapsing valid published candidates
  when new captures had a same-file hard dependency. ACD now offers an eligible
  private suffix to one bounded semantic repair replan. If replanning fails, it
  preserves the existing commit OIDs and publishes only the new captures after
  generating a meaningful locked message. Provider outages leave the new
  candidate waiting across restarts instead of publishing `Update <path>`.
- Setup can reuse checkpoint ownership from an earlier attempt when the same
  event appears in a retained recovery snapshot. Re-running setup no longer
  fails because that event already belongs to a checkpoint.
- Compatible runtime replacement is journaled and bounded, so ordinary source
  rebuilds do not repeat every repository migration scan and self-test.
- Intent drains now distinguish queued work from real progress. An expired or
  unsafe history repair retires only the blocking candidate, keeps published
  commits unchanged, and releases its pending events for forward recovery.
  Large queues can no longer prevent recovery just because another replay pass
  is available.
- Forward recovery now returns to pending-only Intent planning after every
  local unlock. When planning stalls, ACD publishes the smallest safe hard
  dependency component, including a single event when needed, then replans the
  remaining target from the new `HEAD`. An unavailable provider keeps recovery
  local until its circuit allows another probe.
- Recovery now resumes blocked publication drains and follows recaptured events
  across rewritten bases. Repeated transitions that already reached their
  recorded result are accepted only after the existing proof checks pass.
- The supervisor now removes deleted worktrees only after proving that their
  ACD state has no unresolved protected work. Unsafe stale registrations are
  disabled instead of restarting missing workers, and manual registry cleanup
  uses the same proof.
- `acd history rewrite` now trusts the disabled repository lifecycle and the
  canonical writer lock instead of stale daemon modes or reused PIDs. Apply
  holds exclusive ownership through Git and state reconciliation, then repairs
  stale running metadata only after proving that ACD is off.

## v2026-08-07

### Fixed

- Fixed settings authoring and previews resolving repository, profile, and
  global scopes against the wrong lower-precedence layers. Persisted fields
  now share validation and encoding before they are saved.
- Fixed duplicate file signatures allowing more than one deletion to pair
  with the same rename target. Rename classification now remains deterministic
  without reusing a matched destination.
- Fixed sensitive-path checks using separate configuration paths for one-off
  and daemon matchers. A nonempty `ACD_SENSITIVE_GLOBS` value now consistently
  replaces the default deny and allow lists.
- Fixed `acd rewrite-commits` ignoring saved repository, profile, and global
  settings. Plan generation now uses the effective configured strategy,
  provider, model, format, timeout, and protected credential instead of reading
  only compatibility environment variables.
- Isolated verification subprocess environment directories from repository and
  Git ancestry. Temporary Git-negative tests can no longer discover the
  candidate repository through `TMPDIR`.
- Fixed `acd configure` appearing blocked after final approval. It now reports
  numbered progress, exposes sanitized verification failure output, and avoids
  delayed terminal capability replies corrupting short-terminal shell prompts.
- Removed the regular wizard's free-form verification command question.
  Everyday runs no project command; repository Strict Review detects a full
  command and asks only for exact approval in the final preview.
- Fixed Intent Everyday getting stuck in `needs_attention` after successful
  setup. Structural verification now relies on ACD's atomicity and
  materialization gates instead of waiting for a repository command.
- Fixed planner fallback repeatedly rejecting hard-linked work from an
  existing candidate. Balanced and Fast now continue or merge the persisted
  candidate without losing dependency order or leaving it permanently waiting.
- Fixed a hard dependency bridge joining two recent candidates. ACD now keeps
  one canonical candidate, records the merged lineage, and can rebuild a
  private suffix when one semantic candidate owns non-contiguous old commits.
  Reordered candidates must be visible in the current dependency evaluation,
  remain structurally independent, and pass exact pre-CAS verification.
- Fixed repeated replay failures appearing as active health. Status, diagnose,
  doctor, and events now report the bounded error, repeat count, blocked
  capture, candidate IDs, and fallback size. Identical log lines are rate
  limited and recovery is reported explicitly.
- Fixed Balanced fallback splitting a source change from its exact test or
  migration companion when the planner window ended between them. One-to-one
  persisted companions now rejoin the candidate and use bounded repair;
  ambiguous matches stay pending for planner review.

### Added

- Added global Everyday work and Maximum speed setup experiences with adaptive
  provider reuse, first-time endpoint and model prompts, and one
  fingerprint-bound approval. Repository setup additionally offers Strict
  Review and `--wait`.
- Added durable background configuration validation. Capture remains active
  while replay and repair wait, and failed checks preserve the desired
  revision, last-known-good runtime, sanitized output, and retry state.
- Added Intent v2 semantic candidates, dependency-aware non-contiguous
  grouping, explicit atomicity gates, exact candidate-tree verification, and
  preset-aware planner fallback.
- Added versioned Fast, Balanced, and Quality presets for Event and Intent
  strategies. Runtime revisions retain preset identity, version, and
  customization state.
- Added `acd configure` for guided strategy, preset, provider, credential,
  diff-consent, verification, repair, and activation setup. Dry-run previews
  the complete transaction without calls, commands, writes, starts, or hook
  changes.
- Added protected XDG credential storage and `acd auth set|status|remove`.
  `ACD_AI_API_KEY` remains higher priority, and secrets stay out of settings,
  SQLite, logs, traces, status, diagnostics, and fingerprints.
- Added bounded automatic repair for eligible private ACD commit suffixes.
  Repair uses backup refs, atomic ref compare-and-swap, durable old-to-new
  mappings, restart reconciliation, and strict staging and ref-containment
  checks.
- Added durable candidate lineage for dependency-driven merges. The v17 ledger
  keeps source candidate status and published commit identity without storing
  raw diffs.
- Added a crash-recoverable self-publication journal. ACD records exact event
  and candidate ownership before changing a branch, then can reconcile the
  `prepared`, `git_applied`, and `completed` phases after restart.
- Added one canonical-writer fence under the Git common directory. Linked
  worktrees and state-directory replacements cannot start a second ACD writer,
  and status, diagnose, and doctor report ownership, publication phase,
  heartbeat, wake progress, and non-destructive remediation.
- Added native Intent v2 protocols for OpenAI-compatible and capability-aware
  subprocess providers. Legacy subprocess results remain available through
  the reported `v1_compat` adapter.

### Changed

- Consolidated duplicated scheduling, capture, replay, AI response,
  verification, settings, and self-publication recovery paths so shared
  outcomes are finalized consistently. Added regression coverage for replay
  probe timeouts in Event and Intent modes.
- Made bare `acd configure` a one-time global setup with Everyday and Maximum
  Speed only. Everyday uses internal structural gates and never detects or
  runs project tests; Strict Review and full command validation require an
  explicit `--repo`.
- Added fingerprint-bound global setup approvals so untouched repositories can
  inherit reviewed provider, diff-egress, and repair permissions without
  globally authorizing repository-controlled shell commands.
- Existing Intent repositories migrate to `intent.balanced@3`. Missing
  provider, diff-context, credential, or approved verification prerequisites
  now stop replay with `needs_attention` while capture continues. ACD no longer
  silently resumes v1 or metadata-only Intent planning.
- Intent candidates now survive planner windows and publish in dependency
  order. Same-path and object dependencies remain ordered, while independent
  `A1, B1, A2` sequences can publish as `A=[1,3]` and `B=[2]` when scratch
  materialization proves independence.
- Balanced fallback now publishes only bounded hard-dependency components or
  an unambiguous test/source or migration companion. Known generated-output
  dependencies remain hard edges. Ambiguous groups, groups above 32 captures,
  and groups above 12 paths stay pending for planner review. Import, symbol,
  hunk, module, activity, and time similarity cannot merge fallback components.
- Increased the default per-request AI provider timeout from 30 seconds to
  5 minutes for slower approved endpoints. Correction retries remain bounded
  by `intent.retry_on_invalid`.
- Codex Stop now records `acd touch --soft-boundary`. Logical flushes remain
  hard evaluation boundaries; neither boundary bypasses atomicity,
  verification, branch, pause, Git-operation, conflict, or replay safety.
- Repository state is now SQLite `SchemaVersion=19`. Version 18 adds the
  immutable self-publication journal without backfilling historical commits.
  Version 19 persists prepare-time candidate completion semantics so restart
  recovery does not reinterpret a landed target from current settings.
  Pre-v18 status, diagnose, and doctor reads report self-publication as
  unavailable without migrating or writing the database.

## v2026-07-26

### Changed

- Reworked the README workflow diagram to explain capture, event and intent
  grouping, safe replay, and automatic recovery in one first-look flow. Added
  a matching standalone Mermaid source for reuse.
- Updated pinned `actions/setup-go` from `v6.5.0` to `v7.0.0` across CI,
  CodeQL, and release workflows.
- Updated maintenance dependencies: `modernc.org/sqlite` from `v1.53.0` to
  `v1.54.0` (SQLite 3.53.3), and `github.com/mattn/go-isatty` from `v0.0.22`
  to `v0.0.24`.

### Fixed

- Recovery now preserves relevant earlier captures published after the first
  unresolved base advanced, follows transitive rename dependencies, and
  strips the operation prefix already represented by the recovery seed.
  Context discovery is a linear path-closure scan bounded to 4,096 events,
  4,096 traversed ancestry commits, and 64 remaining tree proofs.
  Published-event pruning preserves the same closure while isolating
  oversized exact pairs. This prevents false before-state mismatches without
  correlated ledger scans or unbounded Git proof fan-out.

## v2026-07-24

### Added

- Added the Go-native `acd settings` configuration lab with rich and accessible
  terminal modes, repository/global/profile scopes, source and shadow labels,
  strict synthetic provider testing, and explicit risk confirmations. The TUI
  pins Bubble Tea 2.0.8, Bubbles 2.1.1, Lip Gloss 2.0.5, and Huh 2.0.3 while
  preserving static CGO-disabled builds.
- Added immutable desired/applied config revisions, safe-boundary activation,
  last-known-good revert, bounded experiments, and descriptive revision/profile
  comparisons. The runtime settings ledger uses SQLite `SchemaVersion=14`.

### Changed

- The settings lab now starts accessible sessions with **Test current
  settings**, offers a short **Quick provider setup** before **Advanced
  settings**, accepts both `t` and `T`, and resolves provider-risk confirmations
  inside the current keyboard-only session. Synthetic tests no longer require
  activation-only diff egress consent.
- `acd status` and `acd diagnose` now add saved generation, desired/applied/
  last-known-good revision, profile, activation failure, boundary, and
  experiment progress without changing existing fields or pre-v14 read-only
  behavior.
- Provider, model, commit, and intent settings can now be saved without shell
  sourcing. Existing environment variables remain compatible, and API keys
  remain environment only.

### Fixed

- No-session `acd stop` now reads daemon control state without opening the
  migration path, so an older binary can safely stop a newer daemon without
  altering its repository database. Session-aware stops remain schema-aware
  because they update client rows.
- Saved restart-required settings now resolve repository, profile, global, and
  environment precedence when the daemon starts, including raw sensitive path
  filters and repository-specific client TTL.
- Rejected runtime revisions now restore the last-known-good bundle after a
  daemon restart. Active experiments block unrelated apply/revert requests and
  fail atomically before queuing their baseline cleanup.
- The settings UI now tests cleared overrides with their inherited value,
  preserves unrelated dirty drafts, refreshes runtime state on a timer, and
  clears dirty state after a successful experiment start.
- Provider setup now falls back before loading a custom CA when the API key is
  missing, closes custom transports, and sanitizes wrapped cancellation and
  deadline errors without breaking `errors.Is`.
- Bare health keeps backpressure and terminal replay barriers visible during
  rewind grace; `waiting` now covers both intent batching and rewind grace.
- Recovery now limits published context to suffix paths and groups
  noncontiguous members by commit, preventing false provenance mismatches
  after intent-mode deferrals and branch rewinds.

## v2026-07-13

### Added

- Bare `acd` now gives a read-only health summary and one recommended next
  action. `acd on` and `acd off` provide idempotent everyday controls while
  preserving per-repo state.
- Intent mode now persists planner circuit health. Transport failures open the
  circuit immediately, repeated invalid plans open it after three failures,
  and deterministic planning keeps commits moving during 30-second, 2-minute,
  and 10-minute cooldowns.
- Recovery snapshots and hidden `refs/acd/recovery/*` refs now preserve exact
  unpublished branch-generation chains before ACD changes their queue state.

### Changed

- Replay, branch transitions, dead-branch cleanup, `acd fix`, and `commit-all`
  now reconcile whole unpublished chains. A stable exact `HEAD` match is proven
  as published; any unresolved chain is archived without changing the live
  worktree, index, or branch.
- `acd fix --force` now selects archive-only recovery. It no longer purges
  terminal barriers or retargets captures to a different branch generation.
- `acd status` and `acd diagnose` now show planner circuit state, failures,
  deterministic bypasses, and the next automatic provider probe.
- Updated pinned GitHub Actions dependencies: `actions/setup-go` from `v6.4.0`
  to `v6.5.0`, and `goreleaser/goreleaser-action` from `v7.2.2` to `v7.2.3`.
- Updated `golang.org/x/sys` from `v0.46.0` to `v0.47.0`.
- Raised the minimum Go toolchain to 1.26.5 to include the standard-library
  fix for GO-2026-5856.

### Fixed

- `commit-all --dry-run`, JSON consent refusal, and declined confirmation now
  leave ACD state and recovery refs unchanged and do not start the AI provider.
- `acd fix` backups now include committed SQLite WAL frames and pass
  `PRAGMA quick_check` before recovery mutation continues.
- `acd fix` and `commit-all` now recheck branch, Git-operation, and manual-pause
  safety at mutation boundaries instead of relying on an earlier plan snapshot.
- `commit-all` now exits non-zero when unpublished events remain, instead of
  reporting a partial drain as successful.
- Intent `commit-all` now reuses the planner circuit across replay passes, so a
  provider outage falls back once instead of repeating the remote timeout.
- Recovery now proves grouped same-path commit prefixes cumulatively and keeps
  each hidden evidence ref locked through its SQLite lifecycle transition.
- Published-event retention now preserves same-base recovery prefixes. Schema
  v13 adds a covering index so the safety check remains bounded at ledger cap.
- Recovery now treats captured filenames as literal Git pathspecs without
  trimming legal whitespace or interpreting pathspec-magic characters.
- Planner circuit state now initializes only after daemon-lock ownership,
  caller cancellation wins provider-error races, and persisted errors redact
  URL paths that may contain credentials.
- Daemon shutdown now cancels and joins the asynchronous startup recovery sweep
  before releasing the daemon lock or returning database ownership.

## v2026-06-26

### Added

- Intent mode now has a short `ACD_INTENT_SETTLE_WINDOW` burst delay after the
  pending-count gate, so rapid related edits can reach one planner-visible
  window before AI grouping runs.
- `acd events --json`, `acd status --json`, and `acd diagnose --json` now expose
  privacy-safe planner-window summaries showing offered, selected, deferred,
  forced, hidden, and grouped seqs without requiring prompt-trace parsing.

### Changed

- Intent planning can partition one visible window into multiple ordered commit
  groups, letting unrelated close-together changes and independent same-file
  edits publish as separate atomic commits.
- The intent planner prompt now explicitly asks for ordered `commit_groups`
  when one visible window contains multiple independent commit intents.
- Consecutive same-path captures are planner-visible by default. Set
  `ACD_INTENT_PATH_COALESCE=1` to restore the legacy folding behavior.
- Updated maintenance dependencies: `modernc.org/sqlite` from `v1.52.0` to
  `v1.53.0`, and pinned `actions/checkout` from `v6.0.3` to `v7.0.0`.

## v2026-06-21

### Changed

- Updated pinned GitHub Actions dependencies: `actions/checkout` from `v5.0.1`
  to `v6.0.3`, and `goreleaser/goreleaser-action` from `v6.4.0` to `v7.2.2`.
- Raised the minimum Go toolchain to 1.26.4 for building from source and
  updated pinned dependencies, including `modernc.org/sqlite v1.52.0`, as part
  of a security and toolchain maintenance bump.

### Fixed

- Codex 0.141+ rejects unknown top-level hook fields, so JSON hook templates for
  Codex, Claude Code, and Cursor no longer emit `_acd_managed`. ACD now detects
  JSON installs from ACD hook command signatures while still recognizing legacy
  `_acd_managed` files for migration and doctor guidance.
- `acd doctor` now reports schema-clean Codex and Claude Code installs as
  drifted when their active hooks are missing, instead of treating a
  `SessionStart`-only install as healthy.
- JSON harness uninstall docs now match all ACD lifecycle hooks, including
  stop/flush/touch commands that do not carry a `--harness` flag.
- The same-SHA rewind regression test now uses explicit daemon wakes instead of
  idle ticks, avoiding slow Ubuntu race-test timing failures while keeping the
  assertion focused on cross-tick rewind detection.

## v2026-06-06

### Added

- Optional `ACD_COMMIT_FORMAT=conventional` output for scope-less Conventional
  Commit subjects, while keeping the existing imperative format as the default.
- Commit format validation and deterministic fallback handling across event,
  intent, provider, subprocess, and rewrite-plan flows.

## v2026-06-05

### Added

- Per-repo lifecycle controls: `acd repo disable`, `acd repo enable`,
  `acd repo manage`, and `acd list --interactive`. Disabled repos preserve
  `.git/acd` state, are hidden from normal `acd list` snapshots, and make hook
  calls skip cleanly with `repo_disabled`.
- `acd diagnose` and `acd fix` now surface tracked generated-cache delete
  floods, clean the ACD queue without mutating Git, and print explicit
  `git add -u` plus `git commit` follow-up commands for the repository cleanup.

### Fixed

- Capture now protects deleted tracked files under safe-ignore generated trees
  instead of queuing delete floods, and reconciles shadow state so the same
  generated deletes do not reappear on the next scan.

## v2026-06-01

### Changed

- `acd rewrite-commits` now has explicit `--from-sha`, `--from-nr`,
  `--range-nr`, and `--range-sha` selectors, plus stderr-only progress modes
  for plan generation and apply.

## v2026-05-29

### Changed

- README and the docs folder were rewritten into shorter, task-focused guides
  with diagrams and clearer recovery paths.
- OpenAI-compatible provider defaults now use `gpt-5.4-mini`.
- `ACD_INTENT_RETRY_ON_INVALID` now accepts a retry count and defaults to `2`,
  giving invalid intent plans one more correction attempt before fallback.
- `acd list` now shows the intent batch-wait countdown in `wait` rows, so
  sparse queues show when the age trigger will commit without extra commands.

### Fixed

- `acd fix --force` now purges failed replay barriers with pending successors,
  so stuck queues can recover through the supported `acd fix` flow instead of
  the hidden `purge-events --failed` compatibility command.

## v2026-05-28

### Changed

- **`acd list` (breaking on TTY):** Interactive terminals default to a live
  compact dashboard (`REPO`/`DAEMON`/`PEND`/`BLK`/`HEAD`/`STATUS`). `REPO` is
  the last two path segments (e.g. `Development/Auto-Commit-Daemon`); duplicate
  labels get a `#` hash suffix. Compact status tokens include `blk`, `wait`,
  `miss`, `bad`. Pipes and non-TTY stdout get a one-shot compact table. Use
  `--once` for one snapshot on a TTY, `--verbose` for the wide table, `--json`
  for JSON (one-shot on TTY). `--watch` is an explicit alias. `--watch` with
  `--json` is rejected.
- **`acd rewrite-commits --plan-only`:** Ends with `Plan saved. Git history
  unchanged.` and a `Next:` block (`--show-plan`, `--apply-plan --dry-run`,
  `--apply-plan --yes`). Declining apply prints `No rewrite performed.`

### Added

- **Cursor harness:** `acd setup cursor` prints user-global install steps;
  `acd setup cursor --raw > ~/.cursor/hooks.json` writes strict JSON for a
  fresh install. Cursor hook commands are inline in `hooks.json`, so no helper
  script is required. Redirecting `--raw` output **replaces the entire hooks file**;
  merge the five lifecycle events manually when you already have custom hooks.
  Approve hooks in Cursor **Settings → Hooks** after install.

### Fixed

- Daemon shutdown now reports stopped-state persistence failures and lifecycle
  tests read stopped state through a fresh DB handle, reducing macOS CI flakes.

## v2026-05-25

### Added

- Homebrew tap support now allows installing `acd` with
  `brew install KristjanPikhof/tap/acd`.
- `acd rewrite-commits` now offers reviewable AI-assisted commit-message
  rewrites for current-branch linear history, with saved plans, dry runs,
  backup refs, and recovery guidance.

### Fixed

- OpenAI-compatible responses now reject unexpected tool calls instead of
  accepting the wrong function output.

## v2026-05-20

### Changed

- Recovery views now separate waiting queues from blocked repos, so `acd list`,
  `acd status`, and `acd diagnose` point to the right next command.
- Intent mode now rewrites generic planner commit messages while preserving the
  accepted grouping, and status/diagnose expose message-quality rewrite and
  fallback reasons.
- Forced-aging singleton intent windows now run through non-deterministic
  providers and the message-quality gate, falling back deterministically when
  rewrite or provider output is unsafe.
- Intent message-quality checks now catch token-only and filename-only subjects,
  and prompt tracing includes intent rewrite requests.

### Fixed

- `acd fix --force --yes` now self-verifies cleanup and reports remaining
  blockers instead of looking successful when a barrier still needs attention.

## v2026-05-18

### Added

- Explicit repo lifecycle commands: `acd repo init`, `acd repo list`, and
  `acd repo remove`. Autodiscovery stays on by default, but can be disabled
  with `~/.config/acd/config.json` or `ACD_REPO_AUTODISCOVERY`.
- Singleton intent windows now use the per-event commit-message provider,
  keeping one-capture commits cheaper while still emitting
  `replay.intent.singleton_shortcircuit` traces.

### Changed

- AI-generated commit messages now use a semantic subject plus wrapped `- `
  context bullets.
- Plain `acd wake` now only refreshes heartbeat and nudges capture/replay. Use
  `acd flush --logical` to force the current intent window through the batch
  gate.
- Hook wake acknowledgements moved to debug logs with periodic summaries.

### Fixed

- Planner overlap between `selected_seqs` and `deferred_seqs` is now rejected
  reliably, retried with a typed error, then safely falls back with reject
  logging.
- Intent grouping rationale stays in `grouping_reason` instead of leaking into
  commit bodies.
- Planner reject logging is wired at daemon startup, including 5 MiB rotation.

## v2026-05-16

Intent planner reliability, explicit flush boundaries, and safer recovery.

### Added

- `acd flush --logical` forces the current intent window through the batch
  gate for registered sessions. Claude Code, OpenCode, and Pi idle hooks now
  use it; Codex Stop stays on `acd touch`.
- Intent mode now handles same-path coalescing, retry-on-invalid planner
  output, forced singleton commits, and typed planner validation errors.
- Planner rejects are written to `<gitDir>/acd/planner-rejects.jsonl` with
  5 MiB rotation. Raw model output is redacted unless
  `ACD_INTENT_REJECTS_RAW=1`.
- New tuning knobs: `ACD_PATH_QUIESCENCE_SECONDS`,
  `ACD_RECENT_COMMIT_AFFINITY_SECONDS`, `ACD_INTENT_PATH_COALESCE`, and
  `ACD_INTENT_RETRY_ON_INVALID`.
- `acd status --json` and `acd diagnose --json` now report planner error
  rates, singleton commit rates, intent diff cap, and path-quiescence gates.

### Changed

- `ACD_INTENT_DEFER_LIMIT` now defaults to `1`; set it to `2` to restore the
  previous tolerance.
- Intent planner requests get a dedicated 16 KiB diff budget through
  `ai.IntentStageDiffCap`; per-event commit messages still use the smaller
  event diff cap.
- Missing deferred reasons are normalized into visible decision records, and
  spurious deferred-reason entries are dropped with one warning.

### Fixed

- Path quiescence now preserves FIFO ordering, checks every path in multi-op
  captures, avoids extra metadata writes, and keeps its tracker bounded.
- `acd flush --logical` now requires an existing registered client; unknown
  sessions return `refused_reason=unknown_session`.
- Planner-reject logging now redacts raw responses by default and rotates
  atomically.
- Forced singleton plans now run the same safety validation as planner output.
- `acd status` no longer over-subtracts stale path-quiescence counts, and
  planner-error warnings wait for a full 100-decision window.
- Blocked replay barriers self-heal when the captured after-state already
  matches `HEAD`, recording `handled_external_after_block`.
- Codex install detection now includes repo-local `.codex/hooks.json` and
  `.codex/config.toml`.

### Recovery

- `acd fix` is the recovery entrypoint. `--yes` applies safe repairs, and
  `--force` can purge replay barriers with pending successors. The command
  backs up `state.db` and refuses to run while a live daemon owns it.
- `acd diagnose --json` reports `auto_resolvable_blocked_count` and
  `barrier_with_successors_count`.

### Deprecated

- `acd recover` and `acd purge-events` remain hidden, deprecated aliases.
  Use `acd fix` and `acd fix --force` instead.

### Docs

- README now covers recommended configs, recovery, migration, and the new
  environment variables.

## v2026-05-13

### Added

- `acd start`, `acd status`, `acd diagnose`, `acd events`, `acd logs`,
  `acd prompt`, `acd recover`, and `acd daemon run` now resolve subdirectories
  to the canonical Git worktree root via a shared `git.ResolveWorktree` helper.
  Starting ACD from `repo/subdir` refreshes the existing repo daemon and
  central-registry row instead of creating a duplicate subdirectory entry.
  Non-Git directories are refused with a clear error (`ErrNotWorktree`).
- `acd start` gains a registry-backed early short-circuit that resolves
  canonical repo identity from a fresh central-registry row plus the session's
  start-cache before invoking `git rev-parse`. Existing path-vs-hash lookup
  also prefers exact path matches so stale legacy duplicates no longer shadow
  the canonical row.
- `acd gc` now merges legacy duplicate registry rows that share a Git
  toplevel or `state.db` before pruning. `acd gc --json` adds a `merged[]`
  array of `{kept_path, dropped_path, reason}` entries alongside the existing
  `dropped[]` and `kept` fields.
- `acd setup opencode` and `acd setup pi` now print the canonical default hook
  paths (`~/.config/opencode/hook/hooks.yaml` and
  `~/.pi/agent/hook/hooks.yaml`). `acd doctor` detects acd-managed hooks at
  those paths and points remediation guidance at them. Older hook paths
  (`~/.config/opencode/hooks.yaml`, `~/.pi/hook/hooks.yaml`) remain detected
  as a secondary fallback during migration.
- `acd doctor` now surfaces the actual file that carries the acd marker when
  it differs from the canonical primary. JSON adds a `matched_path` field on
  each harness report; human output prints a `marker found at` line. Drift
  scans run against the matched file, and remediation switches to a
  merge-only nudge toward the canonical path so users on a legacy fallback
  are never told to overwrite a non-canonical file they hand-authored.
- `README.md`, `templates/opencode/README.md`, and `templates/pi/README.md`
  now document the `# acd-managed: true` marker requirement and explain how
  to recover when `acd doctor` reports detection as `no` despite the hook
  file existing. The README harness table splits "hook support" (native vs
  external engine) from install location for clearer onboarding.

## v2026-05-10

### Added

- `acd diagnose` now reports the most recent dead-branch cleanup. JSON output
  includes `dead_branch_prune_last_run_ts`,
  `dead_branch_prune_last_count`, and `dead_branch_prune_last_refs`; human
  output prints a `Dead-branch prune:` row after a cleanup removes rows.

### Fixed

- Deleted feature branches no longer leave phantom replay blockers behind.
  ACD prunes stale `pending`, `blocked_conflict`, and `failed` rows for dead
  branch refs during runtime branch changes and daemon startup. Paused repos
  are left untouched, and `ACD_KEEP_DEAD_BRANCH_BARRIERS=1` keeps the old rows
  for forensic inspection.

## v2026-05-08

### Added

- `acd commit-all` can capture and replay a dirty worktree without starting the
  persistent daemon. It is meant for cold starts, repos where the daemon was off,
  and onboarding existing work into ACD history. It supports `--dry-run`, `--yes`,
  `--json`, and `--repo`, refuses unsafe git states, and uses the active commit
  strategy instead of adding a separate strategy flag.
- `acd start` short-circuits repeated active-hook calls through a per-session
  cache file at `<gitDir>/acd/start-cache-<sessionhash>.json`. The hot path
  returns in roughly 50 ms instead of the cold-path budget of 1 s, while the
  cold path is unchanged. The cache stores a daemon fingerprint (start time
  plus argv hash) so PID reuse on long-running boxes cannot serve a stale fast
  path for an unrelated process. Each hot-path call also refreshes
  `daemon_clients.last_seen_ts` so the refcount sweeper does not evict a
  session that lives entirely on the fast path.
- `acd doctor` flags installed snippet drift. It warns when active hook bodies
  in `~/.claude/settings.json`, `~/.codex/hooks.json`,
  `~/.config/opencode/hooks.yaml`, or `~/.pi/hook/hooks.yaml` lack both the
  `acd start` and `acd wake` calls or the log fallback, and prints
  per-harness remediation pointing at `acd setup <harness>` with merge
  instructions.
- `acd doctor` tails the Codex hook log (last 50 lines or 5 minutes) and
  surfaces the error count plus the first failing line. Output also reports
  config read errors separately from marker-missing on EACCES/EIO via a new
  `config_read_error` field in the JSON view.
- `acd setup <harness> --raw` validates JSON for `.json` snippet targets
  before emitting. Invalid templates exit non-zero with the byte offset
  instead of letting users redirect malformed JSON into
  `~/.codex/hooks.json`.

### Changed

- **Codex hooks v2 is a breaking setup change.** `acd setup codex` now writes
  `~/.codex/hooks.json` instead of the legacy TOML hook snippet. To migrate,
  run `acd setup codex` and merge the printed JSON into `~/.codex/hooks.json`
  manually. If the file contains only the acd block you can redirect directly:
  `acd setup codex --raw > ~/.codex/hooks.json`. **Warning:** the redirect
  replaces the entire file. If you have custom non-acd hooks in
  `~/.codex/hooks.json`, back up the file first and merge by hand instead of
  using `>`. After writing the file, remove the old `# acd-managed: true` block
  from `~/.codex/config.toml`, then approve the new hooks with `/hooks` inside
  Codex. Codex re-flags all hook entries as review-required after every
  `hooks.json` content change, so re-run `/hooks` after any re-install too.
  `acd doctor` now warns when both old and new Codex hook configs are installed,
  because Codex will run both. Codex hooks are enabled by default; if
  `~/.codex/config.toml` pins feature flags, keep lifecycle hooks enabled with
  `[features].hooks = true` (`codex_hooks` is only a deprecated alias). See
  [templates/codex/README.md](templates/codex/README.md) for full details.
- Codex hooks now read `cwd` from hook stdin, no longer require
  `CODEX_PROJECT_DIR`, and use `acd hook-stdin-extract session_id cwd?` for the
  hook payload. The helper also supports multiple fields and optional fields.
  Codex hook bodies capture helper exit explicitly: a failing
  `acd hook-stdin-extract` now logs `[ts] active hook failed exit=N
  cmd=acd-hook-stdin-extract` to the hook log instead of being swallowed by a
  trailing `|| exit 0`.
- Claude Code, Codex, OpenCode, and Pi active hooks now run idempotent
  `acd start` before `acd wake`. ACD can recover after a manual `acd stop`
  without waiting for a brand-new harness session. **Migration:** if you ran
  `acd stop --all` and the daemon does not restart automatically when the next
  prompt or tool event fires, your installed snippet is stale. Re-run
  `acd setup <harness>` and merge the updated hooks block into your installed
  config. **Warning:** redirecting `acd setup <harness> --raw > <config-path>`
  replaces the entire file. Back it up first if you have custom non-acd
  entries. See the per-harness READMEs
  ([claude-code](templates/claude-code/README.md),
  [codex](templates/codex/README.md),
  [opencode](templates/opencode/README.md),
  [pi](templates/pi/README.md)) for merge instructions. Run `acd doctor` to
  identify which harness needs updating.
- Pi SID fallback is now per-process unique (`pi-$$-$(date +%s)`) instead of
  a shared `unknown`. Multiple Pi sessions without `PI_SESSION_ID` no longer
  collapse onto the same client, so the first `session.deleted` does not tear
  down the daemon while other sessions are still active.
- `acd doctor` drift remediation suggests `acd setup <harness>` (merge into
  config) by default, with the `--raw` redirect form only after backing up
  the target file. README and per-harness READMEs for claude-code, opencode,
  and pi now carry the same overwrite warning the codex template already
  shipped.
- `templates/codex/uninstall.md` documents surgical removal of the five acd
  hook entries and the `_acd_managed` flag instead of deleting
  `~/.codex/hooks.json` outright. The previous wording destroyed merged
  custom hooks.
- `acd setup shell --raw` writes a blank line between the direnv and zshrc
  snippets so callers can split them into separate files cleanly.
- `acd status`, `acd diagnose`, and `acd doctor` now report the effective commit
  strategy from daemon metadata first, then `ACD_COMMIT_STRATEGY`, then the
  default. Unknown daemon values fall back to the environment-derived strategy
  and emit a warning instead of leaking into user output.

### Fixed

- `acd commit-all` now force-reseeds `shadow_paths` from `HEAD` and drops
  stale pending capture events before capture. It no longer reports a clean
  worktree when an earlier daemon session had absorbed unreplayed edits into
  shadow state. Human and JSON output now show the reseed note and
  `dropped_stale_pending` count.
- `acd doctor` YAML drift detection now actually fires for OpenCode and Pi
  configs. The previous parser misread nested `actions` items as new
  top-level hook entries, dropped the parent association, and silently
  emitted zero drift for every real config.
- `acd doctor` `parseLogTimestamp` now matches the bracketed timestamp shape
  hook templates write (`[2026-05-08T12:34:56-0700] ...`). The five-minute
  recency window was effectively disabled before because every line fell
  through to the no-timestamp branch and counted as recent.
- `acd doctor` no longer flags JSONL info lines that contain the substring
  `failed` (for example `failed_blocking_pending=0`). Only wrapper-printf
  failure lines and JSONL `level=error|fatal` are counted as hook errors.
- `acd doctor` distinguishes "config unreadable" from "marker missing" on
  EACCES/EIO. JSON consumers can now read `config_read_error` to tell the
  two cases apart.
- The YAML `acd-managed` marker now requires the `# ` comment prefix. A
  hand-edited config containing bare `acd-managed: true` is no longer
  detected as an acd install, and the marker no longer collides with the
  TOML form as a substring.
- `acd start` short-circuit cache writes use unique temp filenames. Two
  concurrent active hooks no longer collide on a shared
  `start-cache.json.tmp` and corrupt the cache file.
- `acd stop` invalidates the start cache on the `Deferred` path and after a
  failed force-stop escalation. A deferred stop no longer leaves a fresh
  cache for a session that was just deregistered, and a daemon that
  survived `--force` no longer leaves stale caches behind.
- Codex `SessionStart` no longer swallows helper failures. A missing `acd`
  binary, oversized stdin, or malformed JSON now surfaces as a logged
  failure with the real exit code instead of a silent skip.

## v2026-05-06

### Added

- AI intent commit strategy: `ACD_COMMIT_STRATEGY=intent` can ask the
  configured AI provider to group related pending captures into one reviewable
  commit while keeping the existing `event` strategy as the default.
- Intent planning controls: `ACD_INTENT_WINDOW`,
  `ACD_INTENT_MIN_PENDING`, `ACD_INTENT_MAX_PENDING_AGE`,
  `ACD_INTENT_RECENT_COMMITS`, and `ACD_INTENT_DEFER_LIMIT` tune planner
  context, offered capture windows, sparse-queue waits, and starvation
  protection for deferred work.
- Opt-in prompt tracing: `ACD_AI_PROMPT_TRACE=1` plus `acd prompt` lets
  operators inspect local event and intent-planner request diagnostics after
  redaction/truncation, with explicit privacy warnings because traces may still
  contain source code.
- Intent grouping observability in `status`, `diagnose`, `doctor`, `events`,
  and `explain`, including grouped event sequences, deferral reasons,
  forced-aging decisions, and planner validation failures.
- Explainable ACD history: `acd events`, `acd explain`, and richer
  `status`/`diagnose`/`doctor` output now show why work was captured,
  committed, skipped, protected, blocked, or handled by external history.
- `acd fix` can plan and apply safe recovery for blocked or failed replay rows,
  stale external-work cases, expired manual pause markers, and drained
  backpressure.

### Changed

- Renamed `acd init <harness>` to `acd setup <harness>` for clarity. `acd init` kept as hidden alias for one release with stderr deprecation warning; reserved `acd init` for future repo-state initialization.
- Claude Code harness snippet now uses the canonical nested hook schema
  (`hooks: [{type: "command", command: "..."}]` per event, with `matcher: ""`
  on `PreToolUse`/`PostToolUse`). Required by the current Claude Code hooks
  engine; the previous flat `command` shape no longer registers. Re-run
  `acd setup claude-code` and replace the old `hooks` block in
  `~/.claude/settings.json`.
- `acd wake` and `acd touch` now exit cleanly when another short-lived control
  caller already holds `control.lock`, instead of failing the harness hook.
  JSON output adds `skipped: true` and `skipped_reason: "control_lock_held"`
  so callers can distinguish a no-op from a real heartbeat or signal. The
  in-flight caller does the equivalent work and the daemon reconciles on its
  next tick.
- AI provider docs now include setup profiles for compatibility mode,
  reviewer-friendly intent grouping, metadata-only private repos, self-hosted
  providers, explicit diff egress, and subprocess intent-planner plugins.
- Read-only observability commands no longer migrate old repo databases just to
  inspect them. If a decision ledger is missing, they return an empty history
  instead of changing the DB.
- `acd events --watch` now follows decisions appended after watch starts unless
  `--since` is provided.
- Docs now cover explainable history, failed replay barriers, safe-ignore
  restart requirements, intent batch-wait troubleshooting, prompt-trace
  provider setup, local retention behavior, and the current status JSON fields.

### Fixed

- Intent strategy falls back to event-style publishing when configuration is
  invalid or planner output cannot be trusted, so replay safety stays under ACD
  control.
- Intent grouping now treats nested paths as ordered dependencies, so a later
  child path cannot publish ahead of an earlier parent-path capture.
- Git history and supersede probes now use literal pathspecs, so paths
  containing characters such as `*`, `[`, or `:` cannot match unrelated files
  while proving planner context or external supersede history.
- Planner failures from OpenAI-compatible and subprocess providers are recorded
  as `intent_planner_error` decisions before deterministic fallback, and
  planner reason text is normalized before it reaches diagnostics.
- v6 to v7 state database migration now adds `planner_state` without rebuilding
  the existing decision ledger, and intent deferral summaries ignore pending
  rows hidden behind terminal replay barriers.
- Fast-forward during rewind grace now has integration coverage that preserves
  the fast-forwarded worktree before checking for phantom capture events.
- Integration SQLite setup now waits for transient daemon DB locks before
  injecting PID-reuse test rows.
- Decision records keep their original event sequence after old capture events
  are pruned, so historical explanations stay useful.
- Replay no longer marks work as `superseded_external` unless history, `HEAD`,
  and the live worktree prove the queued change is already obsolete. The
  history probe is bounded by the per-event timeout.
- Deleted tracked files under skipped generated or gitignored directories are
  captured as deletes instead of being hidden by the parent directory skip.
- Same-branch fast-forwards, such as `git checkout main && git pull`, now
  refresh ACD's shadow baseline from the new `HEAD` instead of replaying stale
  work captured before the pull.
- Manual pause/resume now preserves self-heal behavior when an external commit
  lands during the pause, so the resumed daemon can mark matching work as
  already published instead of treating it like upstream-only content.
- Branch-transition settling avoids treating a ref move and its worktree update
  as separate local edits.

## v2026-05-03

### Added

- `acd recover --auto` can repair stale live-index entries left by older
  ACD-published commits, and `acd doctor` can report repair candidates.
- Generated dependency and cache directories such as `node_modules/`,
  `target/`, virtualenvs, and common tool caches are ignored by default during
  capture and watcher walks.
- `acd start` now works without `--session-id` for manual current-repo use.
  It registers a stable human client for the repo, so repeated manual starts
  refresh the same row instead of creating a pile of stale clients.
- `acd stop` now works without `--session-id` for manual current-repo use.
  It stops the resolved repo daemon directly.
- `acd list --watch` refreshes the daemon table until Ctrl-C.
- `acd list --watch --interval <duration>` sets the refresh rate.
- `acd logs` tails the current repo's daemon log as raw JSONL.
- `acd logs --lines N` changes the initial tail length.
- `acd logs --follow` streams new daemon log lines as they arrive.

### Changed

- Replay now reconciles the live Git index after publishing commits, guarded by
  path-scoped before-state checks so user-staged changes are not overwritten.
- Root `acd --help` is now compact and grouped by workflow.
- User-facing commands now include more practical help text and examples.
- `acd stop --session-id <id>` is now documented as the harness/refcount path:
  it deregisters one client and stops the daemon only when no peers remain.
- Harness templates keep passing explicit `--session-id`; the new no-flag
  start/stop defaults are for humans at a terminal.
- Updated README and troubleshooting docs with examples for watch mode and
  log tailing, live-index recovery, safe-ignore defaults, and the simpler
  current-repo start/stop flow.

### Fixed

- Daemon runs now wire the per-repo JSONL file logger through the same canonical
  repo hash used by `acd logs` and central stats.
- Published replay events no longer leave the live index stale after ACD moves
  `HEAD`.
- Generated dependency/cache trees no longer show up as capture events or
  watcher load when a repo forgot to gitignore them.
- `acd logs --follow` no longer misses lines appended while switching from
  the initial tail read to follow mode.

## v2026-05-02

### Breaking changes

- Removed `ACD_AI_SEND_DIFF`. Diff egress is now off by default. Set
  `ACD_AI_DIFF_EGRESS=1` to allow network or subprocess AI providers to
  receive redacted diffs.

### Added

- `acd diagnose`, `acd recover`, `acd pause`, `acd resume`, and
  `acd purge-events` give operators first-class recovery controls for replay
  blockers, branch incidents, and manual pause state.
- Recursive fsnotify watching can drive daemon wakeups when enabled.
- Best-effort JSONL trace files record capture, replay, branch-token, pause,
  and daemon-transition decisions.

### Changed

- Replay, fsnotify, git ignore checks, log rotation, and provider shutdown are
  more aggressively bounded so the daemon is less likely to hang.
- Git diff/blob rendering now has stronger caps for large files.
- Process checks use pinned system `ps` paths on macOS and Linux.
- Schema v4 adds faster flush-request lookup and read-heavy state paths use the
  read pool where possible.
- Docs now cover AI diff egress, branch-token handling, recovery workflows, and
  daemon troubleshooting.

### Fixed

- Fixed several edge cases around ambiguous refs, SQLite lock handling,
  rewind grace, malformed pause markers, detached-to-attached branch recovery,
  shadow bootstrap atomicity, and git-operation marker stat errors.

## v2026-04-28

### Added

- Initial public release of `acd`, a per-repo auto-commit daemon for macOS and
  Linux.
- Added daemon lifecycle commands: `start`, `stop`, `wake`, `touch`, and
  `daemon run`.
- Added operator commands: `status`, `list`, `stats`, `doctor`, `diagnose`,
  `recover`, `pause`, `resume`, `purge-events`, `gc`, and `init`.
- Added capture and replay backed by SQLite state, shadow paths, publish state,
  flush requests, daemon metadata, rollups, and the central registry.
- Added commit-message providers: deterministic, OpenAI-compatible, and
  subprocess.
- Added harness setup snippets for Claude Code, Codex, OpenCode, Pi, shell,
  and direnv.
- Added JSONL daemon logs with rotation, XDG paths, repo hashing, process
  fingerprinting, trace support, and install/uninstall scripts.

### Changed

- Pinned Go 1.22 dependencies, including `modernc.org/sqlite v1.36.0`.
- Release packaging is set up. Homebrew publishing remains skipped until tap
  credentials exist.
