# ADR 0003: Embedded Rhiza SQL/Graph/KV HA

## Status

Accepted for the Go/Rhiza feature branch. It is not a statement that this
runtime has merged to the repository default branch or completed multi-node
production acceptance.

## Decision

Compos may open `github.com/mrchypark/rhiza` directly inside each Go server
process. Rhiza is a package, not a separately deployed database server; its
public HTTP adapter is not started. A fixed Rhiza quorum owns canonical SQL
commit order and each Compos process reads its node-local SQLite
materialization.

SQLite mode keeps the interactive transaction handlers. Rhiza mode plans each
Kernel command from linearizable reads, reasserts every consumed condition in
one atomic `Statements` command, and commits only through the quorum. Runtime
support writes such as workspace provisioning, callback ingress, and outbox
status use the same replicated statement boundary.

Direct mode uses `RHIZA_APP_MODE=direct`, `RHIZA_DATA_DIR` and the official
`RHIZA_*` settings, including `RHIZA_CLUSTER_MEMBERS` for fixed membership.
In managed mode the operator supplies `RHIZA_CLUSTER_UID` for automatic
detection. Compos still requires `COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true`.
Multi-node clusters require shared object storage and peer tokens.

Rhiza Core v0.55.2 materializes SQL, Graph, and KV together in one embedded runtime.
Compos does not start a second Rhiza process or select a build profile. The
Knowledge reconciler and Concept graph APIs described in the original design
were subsequently removed when Knowledge ownership moved externally. Existing
graph data is retained; Compos starts no dedicated graph projection worker.

Rhiza v0.39.0 adds fixed non-voting learners for local reads and quorum read
barriers; learners do not add voters and are not selective Graph replication.
v0.40.0 makes archive compression and inline tails opt-in for new clusters only.
Compos keeps them disabled: older readers cannot open the new format, and inline
tails are unsupported for Local, managed, learners, reconfiguration, seal/fork
and automatic archive GC. The optional v0.41.0 managed Graph property indexes
belong to managed Graph profiles; this SQL/KV integration does not configure or
manage them.

Direct SQLite backup is disabled in Rhiza mode. Rhiza checkpoints and the
shared object store own recovery. The S3-backed integration gate starts three
embedded nodes, stops one, and requires the remaining quorum to commit.
Rhiza Core v0.55.2 includes object-storage checkpoints, certified QLog compaction,
archive/checkpoint garbage collection, and anti-entropy. It does not recreate a
registered voter's missing local identity. The S3-backed gate also races two quorum writers on one unique key,
stops a voter, commits with the remaining quorum, then verifies that a new empty
directory is rejected after remote voter registration. It restarts the original
data directory, requires catch-up, and performs a write. Rhiza deliberately does
not recover a registered voter's missing local identity from object storage, so
this direct-mode test does not exercise managed NoPVC replacement. The same restriction
applies to a non-Local single voter: retain its original root. Never bootstrap
it on a blank disk or convert it to Local.

New direct environment deployments use `RHIZA_APP_MODE=direct` and
`RHIZA_OBJSTORE_DURABILITY=async` by default without a PVC config. The managed
example explicitly selects async in its runtime profile. An async ACK does
not establish archive persistence. Local DR restores only published data;
acknowledged writes may be lost. Drain writes and verify clean shutdown
before planned handoff. This is not HA. A new
store must use `RHIZA_LOCAL=true` (`rhiza.Config.Local=true`) with
`RHIZA_OBJSTORE_DURABILITY=async` and independent archive storage
from its first open, without listeners, membership or enrollment. Enforce one
writer externally. Stop the prior writer and drain all operations before
opening a replacement. Only when the entire data root is absent (not merely
empty), call `rhiza.Open` with the original configuration and archive binding.

Multi-node failover and upgrade require fresh storage and a new archive prefix;
in-place or mixed-version upgrades remain unsupported. Legacy Compos schema migration, recovery certificate
signing/key rotation, and peer mTLS remain outside the contract.

SQLite-only mode remains available for deterministic local tests and
single-node development. It is not SQL HA.
