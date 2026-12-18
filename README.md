# Compos

Compos is a Work OS Kernel: users model work with objects, relationships,
state machines, and automations, and every business change is executed as a
validated Kernel command.

This feature branch uses this runtime split:

- Go owns the API server, Kernel command runtime, embedded SQL runtime, and search syncer.
- `github.com/mrchypark/rhiza` is the embedded canonical SQL/Graph/KV runtime;
  `github.com/ncruces/go-sqlite3` is the local/test storage driver.
  Compos pins Rhiza v0.42.0, which provides SQL, Graph, KV,
  atomic statement batches, and bounded native graph traversal in that same
  embedded runtime. Local SQLite mode uses WAL, immediate write transactions, per-connection
  foreign keys, a busy timeout, RFC3339 timestamps, schema identity checks, and
  online backups. Rhiza mode owns commits, checkpoints, and recovery.

Before upgrading existing Rhiza data, preserve a backup. Compos `-backup` is
unsupported in Rhiza mode; backup planning must consider each node's local state
and the shared object store. Consistent backup and restore procedures for each
topology remain unverified pending confirmation from the Rhiza maintainers.
For this Compos upgrade to Rhiza v0.42.0, use a fresh Local data directory or a new cluster with an
unused archive prefix. Mixed-version peers, in-place rolling upgrades, and reuse
of old WAL or archive state are unsupported. Keep existing clusters on their
current format and binary version; perform a logical export and import into a new
installation when moving existing data. v0.40.0 makes compression and inline
archive tails opt-in for new clusters only; older readers cannot open the new
format, and Compos leaves both options disabled. Inline tails are also unsupported
for Local, managed, learner, reconfiguration, seal/fork and automatic archive GC.
v0.39.0 adds fixed non-voting learners for local reads and quorum read barriers
without adding voters; it is not selective Graph replication. v0.39.1 removes the
default HA archive batch delay; set `RHIZA_OBJSTORE_BATCH_DELAY=2ms` only when
the previous environment default is required (Local remains 2ms). v0.41.0 adds
optional managed Graph property indexes with indexed-recovery safeguards. See the
[v0.28.0 storage-format notes](https://github.com/mrchypark/rhiza/releases/tag/v0.28.0),
[v0.39.0 release notes](https://github.com/mrchypark/rhiza/releases/tag/v0.39.0),
[v0.40.0 storage-format notes](https://github.com/mrchypark/rhiza/releases/tag/v0.40.0),
and the [v0.42.0 release notes](https://github.com/mrchypark/rhiza/releases/tag/v0.42.0).

The legacy PocketBase-backed application implementation has been removed from
this greenfield tree. Accounts and workspace-to-person identity mapping belong
outside Compos. Compos issues no sessions and implements no authorization policy.
New product work must follow the ADRs and specs under `docs/`.

The product's highest-level vocabulary and boundaries are defined by the
[Compos Constitutional Architecture](docs/architecture/constitutional-architecture.md).

## Non-Negotiables

- The Kernel is the only canonical writer.
- A user action, API call, or automation is a command intent until the Kernel
  validates and commits it.
- Automations may emit command intents; they must not write database rows.
- `object_instances` are the canonical storage model for business
  objects.

## Target Layout

- `cmd/server`: Go API server.
- `cmd/search-syncer`: Meilisearch projection worker.
- `internal/kernel`: Go Kernel command runtime.
- `internal/store`: canonical DDL and local SQLite connection policy.
- `docs/adr`: binding architectural decisions.
- `docs/specs`: runtime and interface contracts.

## Current Implementation Notes

- `RHIZA_APP_MODE=direct RHIZA_LOCAL=true RHIZA_CLUSTER_ID=compos RHIZA_NODE_ID=node-1 RHIZA_DATA_DIR=./data go run ./cmd/server` starts an
  in-process Rhiza SQL node. No standalone database server is started.
  `COMPOS_BIND` selects the bind address. In SQLite mode only,
  `COMPOS_SQLITE_PATH` selects the database and
  `go run ./cmd/server -backup /safe/path/backup.sqlite` takes an online backup
  and exits; direct SQLite backup is disabled in Rhiza mode.
  The [direct example](deploy/rhiza-direct/compos.example.yaml) uses
  `RHIZA_OBJSTORE_DURABILITY=async`, the default without `RHIZA_PVC_CONFIG`.
  Direct multi-member clusters also support async. The [managed profile](deploy/rhiza-managed/runtime.example.json)
  selects async explicitly via `Storage.objstore_durability`.
  An async ACK does not prove remote persistence. Check `App.Close()` errors:
  a ready Local instance syncs on orderly close, not on every async ACK.
  Rhiza-mode Kernel
  commands and workspace provisioning commit as deterministic atomic batches.
- `COMPOS_CONDUCTOR_URL` enables delivery of connector/native Function requests
  from the durable outbox to Conductor. `COMPOS_CONDUCTOR_TOKEN` authenticates
  outbound delivery. Incoming callback and connector requests are accepted by
  the authless server and must be network-restricted by the deployment gateway.
  The server stores callback evidence,
  then uses an internal idempotent Kernel command to append the terminal
  Function result and evaluate Task completion.
- The public executable registry is `internal/kernel/registry.go` and contains
  generic object, relation, automation, and deletion commands.
- SQLite is a declared local/test single-node support mode. Embedded Rhiza owns
  production canonical commits, checkpoint bootstrap, replicated logs, and
  recovery. A non-Local single voter needs its original data root. **Never
  restore it onto a blank disk or switch it to Local**.
- For [single-node DR](docs/rhiza-dr.md#new-installation), create a new store
  with `RHIZA_LOCAL=true` and `RHIZA_OBJSTORE_DURABILITY=async`
  with an independent object store from the first open. Configure no peer
  listener, membership or enrollment. This is not HA or writer fencing.
  Only published data can be restored. A crash can lose acknowledged writes.
  For planned recovery, drain writes, shut down cleanly, check for close errors and
  prevent restart. The entire data root must be absent, not an empty directory.
  Reopen via `rhiza.Open` with the same configuration and archive binding.
  See [Local recovery and Kiri checks](docs/rhiza-dr.md).
- For isolated three-voter experiments, see the [operator guide](docs/rhiza-operator-integration.md)
  and [three-Pod managed example](deploy/rhiza-managed/compos.example.yaml).
  The operator-provided `RHIZA_CLUSTER_UID` selects managed mode automatically.
  Startup still requires `COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true`.
  The managed example requires three voters and leaves automatic recovery OFF.
  [Embedded GuardOnly in v0.42.0](docs/rhiza-operator-integration.md#embedded-guardonly)
  requires a fresh NoPVC installation. It cannot reconstruct the original
  command after Pod loss, and async recovery can lose acknowledged writes.
  These are distinct installations, not a scale-up or migration path.
- Compos has no authentication or authorization mode. HTTP routes accept requests
  without credentials and attribute every request to the fixed principal `local`.
  Protected deployments must enforce access control and authenticate callers at
  the trusted network boundary before traffic reaches Compos. Compos does not
  receive or propagate caller identity. Kernel actors are attribution metadata.
  Workspace creation records `local` as the creator principal for attribution
  and starts with an empty domain model.
  There is no dev fallback, local account/session API, membership table, or
  capability management endpoint, and no principal-person auth binding.
- See `docs/adr/0002-go-sqlite-runtime.md` for schema, JSON, concurrency,
  relation-schema, indexing, time, automatic-number, and backup decisions.
- Knowledge content and its lifecycle belong to an external system. Compos retains
  immutable Ontology revisions through `spec.publish` and Task `ontology_context`.
  Domain Event instances use schema-validated `event.emit`; Functions validate
  and emit pinned Event revisions. Composite Functions execute pinned Workflows.
  Object search uses the external Meilisearch projection populated by
  `cmd/search-syncer`; the server enforces the workspace filter on every request.
  Restarting the syncer rebuilds the active workspace from an object-only snapshot,
  clearing obsolete search documents before indexing current objects.
- Fresh databases use 22 application tables and schema identity
  `compos-go-sqlite-authless-v7`. Old identities are rejected; there is
  no automatic auth compatibility migration or live-data conversion.
  Search removes hits without a valid `object_id` in the server, so existing
  indexes work without a syncer restart or new filter settings. Responses report
  `returnedHits` for the filtered page and omit engine totals and facets.

Object-type naming is a breaking contract: every definition must provide a
plural slug in `key` plus explicit `singular` and `plural` names. There is no
separate slug field, alias, fallback, or inflection.
Object type and object instance IDs remain the stable persisted identifiers and
are never derived from display names.

## Docker

Build the runtime images:

```bash
docker build --target server -t compos-server:local .
docker build --target search-syncer -t compos-search-syncer:local .
```

Run the supported single-node server on `127.0.0.1:7878` with a Docker volume:

```bash
docker volume create compos-data
docker run --rm \
  -p 127.0.0.1:7878:7878 \
  -e COMPOS_BIND=0.0.0.0:7878 \
  -e COMPOS_SQLITE_PATH=/data/compos.sqlite \
  -v compos-data:/data \
  compos-server:local
```

This starts the standalone SQLite runtime. Put `/data` on durable storage and
schedule verified backups outside the node. The server does not perform user
authentication; place it behind the deployment's trusted gateway if access control
is required.

The `search-syncer` image consumes the server's object projection and writes
the Meilisearch index. See
[the storage and deployment contract](docs/reverse-spec/05-storage-deployment.md)
and [the API/search contract](docs/reverse-spec/06-api-search.md) for their
required environment and data prerequisites.

For local CRUD with the same credential-free default, run the server directly:

```bash
go run ./cmd/server \
  -bind 127.0.0.1:3000 \
  -database ./compos.sqlite
```

Requests then use `http://127.0.0.1:3000` without credentials and are audited as
the fixed principal `local`. The SQLite path is standalone only. For new direct
deployments use `RHIZA_APP_MODE=direct` and `RHIZA_DATA_DIR`.
Direct HA requires multiple `RHIZA_CLUSTER_MEMBERS` entries and a shared object store. Managed deployments
use the [operator's runtime profile](docs/rhiza-operator-integration.md) instead.

## License

Compos is licensed under the [Apache License 2.0](LICENSE). See the
[third-party notices](THIRD_PARTY_NOTICES.md) and
[third-party license texts](THIRD_PARTY_LICENSES.txt) for dependencies and
remaining notice review.

## Server binaries

The `verify server binaries` workflow builds `composd` for Linux and macOS on
amd64 and arm64, with CGO disabled. It tests SQLite and Rhiza writes,
reads and restart recovery using each extracted archive on a matching runner.
These archives contain the server; `compos-search-syncer` is a separate binary.
After all jobs pass, the `composd-candidate` workflow artifact contains four archives,
their licenses, `SHA256SUMS`, and `SOURCE_SHA`. A pull request run normally
builds GitHub's synthetic merge commit, recorded in `SOURCE_SHA`; it is a
candidate, not a release. Verify the downloads with
`sha256sum -c SHA256SUMS` (or an equivalent SHA-256 tool) to check integrity,
not reproducibility. Run `composd` as in
the direct server example above.

After a coordinated merge, confirm the `test compos` workflow passed and dispatch the
`verify and publish server GHCR` workflow without publishing on the intended
main commit. Review the applicable third-party notices for all four targets.
Once those gates pass and publication is coordinated, create a release tag at
that exact commit and dispatch `verify server binaries` on main with the existing
tag and the successful test and GHCR run IDs. The workflow rebuilds and tests all
four archives, verifies their checksums and source SHA, checks both runs and the
tag against that commit, then publishes a GitHub release containing those
archives, `SHA256SUMS`, and `SOURCE_SHA`. Leave the tag input empty to build a
candidate without publishing. Candidates from earlier runs are not published;
the release uses only the candidate built in its own run. Protect the release
tag from updates and deletion with an active tag ruleset that has no bypass
actors. The ruleset must explicitly include the full tag ref (or `~ALL`) and
have no exclusions; wildcard includes and exclusions are rejected. Configure
the `RELEASE_RULESET_TOKEN` Actions secret with a repository-scoped credential
that has write access to the ruleset, so GitHub returns its bypass actors. The
release fails closed if the secret, ruleset details, or protection is missing.
The workflow's `GITHUB_TOKEN` cannot replace this credential: a GitHub Actions
diagnostic with the release job's permissions received rules and ref conditions
but not `bypass_actors`, so the guard rejected the protected tag. Candidate
builds with an empty tag input do not require this credential.
The workflow checks protection before creating and before publishing the draft;
ruleset administrators must keep the protection active throughout the release.
A failed publication can leave a draft release;
inspect it before retrying.
