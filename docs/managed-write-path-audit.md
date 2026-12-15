# Experimental managed write-path audit

This inventory covers application write entry points in the current source,
not proof of cross-Pod durability. The experimental flag enables all of them;
it is not a production safety boundary. Do not replay an unknown write.

| Path | Current write boundary and limitation |
| --- | --- |
| Kernel public, typed object, workflow, reactive and conductor commands | `kernel.executeRhiza` builds one batch including `command_ledger`, effects, journal, activities, projections and outbox. The first statement is a conditional SELECT, not a ledger INSERT. Request IDs are generated at commit and no cross-process original is retained. Typed inputs and internally generated envelopes are not resolvable by the public result endpoint. |
| Workspace creation | One batch has absence guards, workspace INSERT and `workspace_creation_requests` INSERT, with a random request ID. Linearizable result lookup is available but a missing row is unknown, not permission to retry. |
| Adapter inbound | A separate single `INSERT OR IGNORE` with affected-row guard and a random request ID; no shared original-intent recovery protocol. |
| Conductor inbound, reduced/rejected status and outbox publication | Existing `appended` callbacks are resolved through a linearizable command-ledger read only; missing or ambiguous results remain unresolved and are not resubmitted. Network event publication precedes recording publication and is not exactly once. |
| Reactive evaluation and dispatch status | Only a confirmed fresh insertion by this process can be claimed for submission; claim happens before execution. Unknown results remain `dispatched`. Existing `pending`/`dispatched` rows are resolved by ledger only, and missing results require reconciliation. An interrupted process can therefore leave never-submitted work pending indefinitely. |
| Workflow scheduler and protocol callbacks | Submit kernel commands from background/internal paths; scheduling, invocation and external effects are not an atomic transaction with command results. |
| Managed startup schema migrations | `Host.Migrate` runs before serving; outcome recovery across process replacement is not established by the result APIs. |
| Standalone SQLite / direct embedded Rhiza | Separate storage modes; the managed experiment and its result-lookup guarantees do not prove their crash-recovery semantics. |

Single-node tests exercise competing command and workspace keys and rollback on
ledger uniqueness failure. They do not prove managed three-Pod atomicity,
unknown handling after replacement, or exactly-once external effects.
The reactive pending limit counts `pending`, `dispatched`, and
`retryable_failed`, but its count and subsequent insertion are separate
operations: it is not a strict cross-Pod concurrency quota.

Command and typed-object JSON payloads preserve number tokens in canonical
stored JSON. `object_field_index.value_number` is a REAL auxiliary index and
can round large integers; the canonical JSON is the source of truth, not that
index. Other legacy hashes and numeric schema/adapter paths have not been
established as lossless by the command-intent v2 change.
