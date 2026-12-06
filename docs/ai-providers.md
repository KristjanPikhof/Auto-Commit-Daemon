# AI providers

Local finish is offline. It builds no provider, reads no credentials, launches
no provider process, and sends no source content. Intent requires an explicitly
configured and approved AI provider.

| Mode or provider | Execution | Input |
|---|---|---|
| Local (`deterministic`) | Inside the worker | No provider request |
| Intent (`openai-compat`) | Reviewed HTTP endpoint | Bounded metadata and approved redacted text |
| Intent (`subprocess:<name>`) | Approved local executable | The same bounded planning contract |

Selecting Intent with `deterministic` is invalid. Choose Local for offline work
or configure an AI transport in `acd config`.

## Credentials and configuration

~~~bash
acd config
acd config credentials status
acd config credentials set
~~~

The protected credential store is
`${XDG_CONFIG_HOME:-$HOME/.config}/acd/credentials.json`, under an owner-only
directory with a regular `0600` file. An environment API key takes precedence
over the stored key and is not persisted.

Saving credentials or applying reviewed settings makes no provider request.
Validation checks configuration and permissions locally. An explicitly invoked
connection test through the settings API sends one fixed synthetic request,
uses no repository source, and has a maximum 30-second budget. It does not retry
or become a background readiness check. The command-line editor does not
require a successful connection test to Save.

Provider credential values stay out of repository state, plan fingerprints,
ordinary logs, JSON, diagnostics, and support output. Errors use redacted summaries. When
sharing older opt-in trace files, inspect them first: redacted diagnostic
content can still contain source text. New Finish does not use the retired
planner's raw rejection log or automatic prompt-trace writer.

## Privacy contract

Local sends no code. Intent requires approved redacted code diffs for finish,
previews, and history planning, including messages-only rewrites. Intent setup
includes sharing in its approval review. Existing installations keep their
settings; if sharing is disabled, approve it in `acd config` before starting a
new Intent request. ACD never enables it during upgrade or retry.

Intent metadata includes paths, recorded
operations and versions, object identities, sizes, and file kind. Supplied
purpose and message can also enter the provider request; ACD redacts their
provider copies. The exact valid user message remains local for publication.
Approving text diffs permits their redacted content to be sent to the selected
provider. A local subprocess is also a recipient; being local does not grant
it implicit permission.

Optional completion context explains the problem, approach, and constraints
behind the code, including decisions the diff cannot explain. It may span
paragraphs and multiple completed changes; normal request-size and redaction
limits apply without clipping it. Intent uses the context with the code to
choose boundaries and write reasons. Context is not exact message wording or
proof that checks passed. A binary-only finish
needs context or an exact batch message because its content cannot enter a text
request. When recorded intermediate versions are used, diffs describe each exact
transition, not repeated final diffs. Missing text evidence fails before a
provider call; ACD does not substitute a metadata-only plan.

Checked source selections add line positions and edit IDs to the approved diff
evidence. Frozen file bytes, compiler dumps and scope labels stay local. If a
project check rejects constructed steps, ACD collects the candidate failures
within the same budget for the one available global correction. Feedback can
include step numbers, receiver/member names and file names already visible in
approved redacted code. It never includes raw command output or unapproved names.

Binary or invalid-text blobs are metadata only. Their complete objects remain
available locally for exact tree verification. Limits are independent of
checkpoint storage:

| Input | Maximum |
|---|---|
| Complete textual diff evidence | `ai.max_input_bytes`, 8 MiB by default |
| Each encoded evidence review or its correction | 512 KiB, or the smaller configured budget |
| Global plan or its correction | 2 MiB, or the smaller configured budget |

`referenced_unchanged_paths` confirms which exact path tokens in approved
redacted diffs already exist unchanged in the base and target. For example, an
audio feature can reference an MP3 that was added earlier. The planner needs
to distinguish that existing resource from a missing change. This metadata
adds no unchanged content, object identities, or unreferenced file names and
requires no extra repository scan. It is conservative: unlisted dependencies
are not necessarily missing.

There is no separate per-file rejection limit. Source-selection requests up to
128 KiB go straight to global planning. Larger inputs receive bounded reviews
that identify mechanisms and prerequisites. Selectable code remains complete
in the global request alongside those observations; summaries never replace it. Every approved diff
reaches the provider in full through one of those paths. Fragments never become
commit boundaries. Small non-source requests keep their direct planning path.

`ai.max_input_bytes` accepts 128 KiB through 64 MiB, in bytes, through
`acd config` or `ACD_AI_MAX_INPUT_BYTES`. It bounds aggregate evidence, while
individual reviews stay within 512 KiB and the global catalogue within 2 MiB,
both limited further by that setting. Oversized global metadata, exhausted
review budgets, or unavailable complete evidence fail explicitly. ACD never
clips diffs or omits changes to fit.

The byte budget is an ACD memory and request bound, not a model context limit.
Providers can reject a request below it because their token or payload limit is
smaller. Those failures keep the complete checkpoint protected.

Saved disclosure identifies attempted provider input, redaction, review counts,
fragment digests, and factual observations. Review calls and global planning calls
are reported separately. Encoded
request byte counts measure attempted exchanges; they do not prove the peer
received a payload after a network failure.

## OpenAI-compatible endpoints

Configure the base URL, model, timeout, and optional CA certificate in
`acd config`. Custom endpoint credential disclosure, unencrypted HTTP, and
diff egress have separate approvals. HTTPS is the default. HTTP can expose the
bearer token and content in transit.

On macOS, a worker can get `OSStatus -26276` while checking an HTTPS
certificate that works in a terminal. With the default trust settings, ACD
checks the presented chain and provider hostname against `/etc/ssl/cert.pem`
in that case. If both checks pass, it reconnects before sending the request.
The bundle comes from the Mac, so repositories need no setup. Other certificate
errors stop the request. For a private CA, set `ai.ca_file` in global settings
to use it across repositories.

ACD rejects redirects, embedded URL credentials, query strings, fragments,
control characters, and unsupported schemes. Each exchange performs one HTTP
request with bounded response size and cancellation.

The `gpt-6.1-terra` profile uses `/responses` with high reasoning for global
planning, medium reasoning for evidence reviews, strict function tools and
`store: false`, following [OpenAI's Terra tool guidance](https://developers.openai.com/api/docs/guides/latest-model#gpt-6-astra-gpt-61-terra).
Other models keep their existing Chat Completions contract. A Terra endpoint
must support Responses. Rejection fails the request with its checkpoint
protected; ACD does not retry through another API or model.

Finish requests enable strict function schemas. Evidence summaries can use up
to 4,096 characters per fragment to preserve behavior and dependency details.
Simple fragments can use shorter notes. ACD still validates every reply, including
replies from compatible endpoints that ignore schema enforcement. Invalid
summaries are corrected within the existing budget; they are never truncated.

## Subprocess providers

Subprocess providers are unsandboxed programs with worker privileges. Review
the executable and its protocol before approving it. The retained transport
accepts Finish planning and evidence-review exchanges; old event, candidate, and repair protocols
are not planning alternatives. Cancellation and Close terminate the owned
process group and join its readers within bounded cleanup.

## Failure behavior

Planning replies contain `goals` and `blocked_reason` (empty on success). Each
generated goal includes `purpose`, `boundary`, `reason`, and `message`.
Recorded-version replies also include `change_ids`. Its reason explains the problem or constraint and the chosen
mechanism; the same wording must appear in the message body, allowing wrapping
and bullet formatting. A missing reason or one left only in metadata needs
correction. Advanced exact user messages retain their wording, optional body
and single-batch contract.

Version-five generated finish requests include `review_line_target: 200` and
ask every goal for `large_change_reason`, normally an empty string. ACD measures
added and deleted lines between consecutive candidate trees. A goal above the
target needs a concrete explanation of necessary coupling or indivisible
evidence, with the same wording in its published message body. Size failures
and candidate check failures share the one global correction. Only measured
counts and approved diagnostic names enter that feedback; raw command output
stays local. Earlier frozen requests and exact-message batches keep their
existing contract.

Source-selection requests include `selection_files`, with each change ID and its
first and last selection IDs. Annotated diffs retain every selectable line in
order. Goals omit `change_ids`; the reply supplies `file_ownership`, one entry
per file, with its `change_id` and ordered `runs`. Each run names a `through_id`
and a 1-based `goal` number. It starts after the preceding endpoint; the first
starts at `first_id` and the last must end at `last_id`. A whole recorded change
has matching first and last IDs and needs one run.

This assigns both source edits to the first goal and a resource to the second:

```json
"file_ownership": [
  {"change_id": "camera.swift", "runs": [
    {"through_id": "edit-000002", "goal": 1}
  ]},
  {"change_id": "asset.png", "runs": [
    {"through_id": "asset.png", "goal": 2}
  ]}
]
```

Every file and selection must appear exactly once. ACD rejects unknown files,
duplicate ownership, gaps and endpoints from another file. It does not repair
or deduplicate replies. This format applies to OpenAI-compatible tool calls and
subprocess replies. Older global ownership runs and per-goal memberships retain
their strict validation; formats cannot be mixed.

If the supplied versions cannot separate independent purposes, return no goals
and explain the missing evidence in `blocked_reason`. That explanation ends the
request if the bounded correction cannot resolve it. It never authorizes a
mixed batch or fabricated intermediate content. Earlier saved plans remain
readable without the new reason field.
New requests report a final refusal as `provider_boundaries_unavailable` and
recommend a new finish with usable evidence or approved project checks. They
do not suggest retrying the unchanged input. Malformed replies and transient
provider failures keep their existing retry behavior.

HTTP failures retain the provider's standard `error.message`, with credential
redaction and bounded output. Nonstandard or unreadable responses report the
HTTP status and a generic rejection; ACD never prints an arbitrary error body.

Intent allows at most 128 bounded evidence reviews, one global planning exchange,
and at most one combined correction under a single persisted deadline.
Each review contains at most 32 fragments to bound response size and ID tracking.
An invalid review may be corrected once with its complete original evidence
and bounded validation feedback. Accepted reviews are retained. These corrections
consume the same 128-call budget and deadline; transport and protocol failures are terminal.
At most four evidence exchanges run concurrently; each is durably reserved
before transmission, and cancellation joins all exchanges before closing the transport. `ai.timeout` defaults to five minutes; `acd finish --timeout 15m`
sets a longer bounded planning window for a new attempt. Transport
failure, missing credentials, invalid output, or deadline exhaustion fails the
request. There is no automatic retry timer or Local fallback.

An exhausted attempt reports `provider_deadline` and suggests an explicit retry
with more time, up to one hour. The default remains five minutes. Retrying a
saved request keeps its target; starting a new finish captures current work.

Messages-only history planning follows the same rule. Invalid response framing,
including an unsupported protocol version, requires correction or fails the
request even when the enclosed goals are valid.

Completed checkpoints remain protected. Correct the cause and explicitly retry
with `acd finish --retry REQUEST_ID`, or choose Local in reviewed settings and
start a new finish. Retry keeps the frozen target; it does not include later
edits. Validated finish reviews are saved durably and reused by explicit retry
only when the frozen evidence, provider configuration, and review instructions
still match. A fresh global plan always sees all evidence. Status, list, and
doctor never contact a provider.

For large batches, subprocess protocol version 1 uses
`request_type: "finish_evidence"` with `finish_request.evidence_review.parts`.
Return `{"version":1,"finish_evidence":{"observations":[{"id":"part-1","summary":"Describe the recorded behavior and relevant dependencies."}]}}`.
Every supplied part ID must appear exactly once, with a summary of at most 4,096
characters. Unsupported review operations fail the explicit request; they do not
fall back to another provider or Local. Ordinary `finish_plan` exchanges keep
their existing protocol.
