# Read-only mutation result resolution

`POST /api/v1/kernel/command-result` accepts the exact original command
envelope, including its idempotency key, workspace, command ID and effective
causation fields. `POST /api/v1/workspace-creation-result` accepts the original
workspace creation body. Both use the server principal, currently hardcoded to
`local` rather than independently authenticated, and a linearizable ledger read. The latter uses
the same name/key normalization and request hash as workspace creation.

The response `status` is `committed` only for a matching completed record,
`conflict` for a different stored intent under the same business key, and
`unknown` for a missing or unreadable result. Storage errors return HTTP 503
with `unknown`. A missing record is not evidence that the original was never
submitted; do not automatically submit again, change its ID, or perform an
external effect based on `unknown`. Callers must retain the original intent and
cluster identity independently. The endpoints do not submit or recover SQL.

New command payload hashes use `sha256:v2:` with JSON object keys sorted and
number tokens preserved without float conversion; numeric spellings are
significant. Duplicate-key JSON uses exact original bytes (`sha256:v2:raw:`).
Legacy command hashes cannot establish the intent and resolve to `unknown`;
they are not migrated or rewritten. The original effective causation includes
headers applied at submission: a mismatch resolves to `unknown`. Typed object
routes construct an envelope on the server and their result is `unknown` via
the command endpoint, even if a caller reconstructs a plausible envelope.
Conductor callback intent and result digests also use a separate v2 hash;
legacy callback hashes are unresolved, not proof of a matching result.

This covers result lookup only for kernel commands and workspace creation.
Adapter, conductor, reactive, schema migration, and other writes are not covered
by this result contract; outbox delivery and external effects are not exactly
once. Managed startup is disabled by default; the explicit
`COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true` override is for isolated tests
only. It does not establish cross-process submission safety or cluster
generation binding. Local single-node tests do not establish Pod recovery.
