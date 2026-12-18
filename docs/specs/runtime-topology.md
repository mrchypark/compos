# Runtime Topology

## Current supported topology

```mermaid
flowchart LR
    Client["HTTP client"] -->|"credential-free API"| Server["Go API server"]
    Server --> Kernel["Go Kernel"]
    Kernel -->|"atomic SQL"| Store["SQLite or embedded Rhiza"]
    Store --> Events["projection events"]
    Events --> Syncer["search-syncer"]
    Syncer --> Search["Meilisearch object projection"]
```

The Go server and Kernel are the only canonical runtime. `standalone/sqlite`
supports one active server per database. `standalone/rhiza` runs one embedded
Rhiza node. `ha/rhiza` uses multiple Rhiza members and a shared object store.
No standalone database server is started. New `RHIZA_APP_MODE=direct`
environment deployments default to `async` without a PVC config. The
managed example sets `Storage.objstore_durability=async` explicitly.
[Local DR](../rhiza-dr.md) uses `RHIZA_OBJSTORE_DURABILITY=async`. Drain writes
and check shutdown errors. Only published data is restored; acknowledged
writes can be lost if the writer stops before publication.
The operator-injected `RHIZA_CLUSTER_UID` selects managed mode automatically;
startup requires `COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true`.

With `Local=false` and no members configured, Rhiza uses a QuePaxa
single voter with quorum one; copies of one identity in separate data directories
form independent quorums and do not automatically fence one another. For this
configuration and Rhiza Local mode, deployments using object storage must ensure
a single writer and stop the previous process and all outstanding operations
before replacement. Release recovery tests do not verify deployment enforcement.
Switching existing Compos data to Local mode is unsupported because compatibility
has not been verified. HA relies on quorum and authenticated learner/membership
replacement, not physical process kill. Rhiza v0.39.0 fixed learners are
non-voting: they can serve local reads and obtain a quorum read barrier for
strong reads, while local results may be stale; they do not add voters and are
not selective Graph replication.

After HA quorum loss, a write timeout or `ErrCommitUnknown` has an unknown
outcome. At the Rhiza API boundary, retain the same request ID and use
`ResolveExecute` after recovery; do not blindly retry the write. Compos does not
currently expose that resolution operation, so its handling of unknown outcomes
requires separate verification before claiming this recovery path is supported.

The CLI, local request ledger, embedded web console, Rust operator, Helm chart,
and CRDs have been removed. Kubernetes deployment is direct manifest or an
external deployment system.

## Write path

1. An HTTP client sends a Kernel command.
2. The server applies fixed principal attribution `local`; credential and
   authorization checks are outside Compos.
3. The Kernel validates command shape, schema, relations, state transitions and
   compare-and-set preconditions.
4. SQLite commits in one transaction. Rhiza commits canonical state, command
   ledger, activities, outbox and projection events in one bounded SQL batch.
5. The HTTP response depends only on the canonical commit. External execution
   and search indexing may still be pending.

## Read and projection path

Canonical object and command reads use SQL. Meilisearch is an external derived
index rebuilt by `search-syncer`; it is not a source of business truth. The
server enforces the workspace filter and removes hits without a valid
`object_id`. Knowledge belongs outside Compos; generic Ontology specs remain.

## Forbidden paths

- Direct business-state database mutation outside the Kernel boundary.
- More than one active server process for a SQLite database.
