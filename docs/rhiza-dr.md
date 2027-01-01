# Async Rhiza Local archive recovery (Compos)

The [general direct deployment](../deploy/rhiza-direct/compos.example.yaml)
uses `RHIZA_APP_MODE=direct`, where
`RHIZA_OBJSTORE_DURABILITY` defaults to `async` for non-PVC-config input.
This also supports multi-member direct mode. The archive can lag acknowledged
writes. A ready Local instance runs `syncLocalBackup` during orderly
`App.Close()`; check the returned error and preserve the original root on
failure. **Recovery restores only published data.** A crash or forced stop
can bypass synchronization and lose writes that already received an ACK.
Managed mode takes its policy from the [separate profile](../deploy/rhiza-managed/runtime.example.json),
which explicitly sets `Storage.objstore_durability` to `async`.

Only for a **new single writer**, from the first open, with Rhiza Core v0.57.0.
`RHIZA_LOCAL=true` selects direct `rhiza.Config.Local`; no peer address,
membership, enrollment, managed identity or SQLite configuration. Never switch an
existing non-Local store to Local or reopen a non-Local single voter on a blank
disk. Managed three-replica replacement is not automatic generation DR.

Keep archive compression and inline tails disabled for this path. Rhiza v0.40.0
introduced both as opt-in for new clusters only, and this procedure does not enable them;
older readers cannot open the new format. Inline tails are unsupported for Local,
managed, learners, reconfiguration, seal/fork and automatic archive GC. Rhiza
v0.39.0 fixed learners are non-voting readers and do not replace the single Local
writer. v0.41.0 Graph property indexes are optional and do not change Local
SQL/KV recovery.

## New installation

Use a clean shell and a Compos binary built with Local support
([configuration](../cmd/server/storage_config.go)). An older binary could ignore
the environment settings. Provision an independent durable archive mount, accessible only to
this deployment. Verify the mount, permissions, and that both the dedicated
archive and the new data path are unused. Do not nest either under the other.

```sh
# From the repository root; substitute the actual mounted paths.
go build -o ./compos-dr-server ./cmd/server
(
  set -eu
  DATA_DIR=/srv/compos/node
  ARCHIVE_DIR=/mnt/compos-dr/archive
  test -d "$ARCHIVE_DIR" && test -w "$ARCHIVE_DIR" || exit 1
  test ! -e "$DATA_DIR" && test ! -L "$DATA_DIR" || exit 1
  set -a
  . ./deploy/rhiza-dr/direct.env
  RHIZA_OBJSTORE_DURABILITY=async
  exec ./compos-dr-server -bind 127.0.0.1:7878
)
```

Set `RHIZA_OBJSTORE_DURABILITY=async` after loading the [direct profile](../deploy/rhiza-dr/direct.env).
For an object service instead, **replace** the filesystem provider and
`RHIZA_OBJSTORE_DIR` lines. Set `RHIZA_OBJSTORE_BUCKET` to a dedicated
bucket/container. The table uses the common prefix `RHIZA_OBJSTORE_`.
Inject secrets at runtime; do not commit them.

| PROVIDER | Additional settings |
| --- | --- |
| s3 | ENDPOINT (host[:port], no scheme), REGION, ACCESS_KEY, SECRET_KEY; optional SESSION_TOKEN. TLS by default. Use VersityGW for local development. |
| gcs | For Application Default Credentials (ADC), leave SERVICE_ACCOUNT unset. Supply credentials through the workload identity or set `GOOGLE_APPLICATION_CREDENTIALS` to a mounted credential file. |
| azure | AZURE_STORAGE_ACCOUNT and AZURE_CONNECTION_STRING (one credential method). |

`GOOGLE_APPLICATION_CREDENTIALS` has no Compos prefix. Do not set
`STORAGE_EMULATOR_HOST` for live GCS. The [GCS test fixture](../internal/store/release_provider_test.go)
sets both variables for a loopback emulator and temporary external-account ADC
with a local token endpoint. It does not test live IAM or cloud credentials.

Keep provider, location, optional PREFIX, cluster/node IDs and binding stable.
Never reuse the archive for another writer. A local directory on the node's
own disk is a test fixture, not protection from disk loss.

## Recovery

1. Block traffic and external effects. Drain in-flight work. For planned recovery,
   shut down normally and check the exit status and close errors. If shutdown fails,
   preserve the root and verify publication before proceeding. Disable restarts
   and fence its storage access. If termination or exclusive ownership is
   uncertain, stop here. Local does not coordinate competing writers.
2. Preserve the complete old data root offline and protect the archive. Verify
   the expected archive exists at the correct binding before opening. A missing
   mount or wrong bucket can look like a fresh installation.
3. With the **whole data root absent**, not partially cleared or recreated,
   start one instance with the same settings and data path. Compos calls
   the Rhiza runtime to restore the published archive; no separate import is needed.
4. Check `/readyz` and read known pre-failure business records against an
   independent record of acknowledged writes. Readiness alone is insufficient.
   On mismatch stop the replacement, preserve both roots and logs, and
   investigate before selecting any writer. Never merge roots or retry
   uncertain commands automatically. Reconcile external effects separately.

## Verification

- [Local verification](../scripts/dr-verify.sh) runs against the server. The acceptance
  check is to create a workspace, drain and stop the server cleanly, verify
  successful exit, move the entire disposable data root aside and reopen.
  Query the read-only result endpoint with the original key and compare the
  workspace ID without replaying the write. This checks orderly recovery,
  not survival of every ACK after a crash.
- Separate single-node release tests exercise Local archive recovery:
  [ArchiveRecovery](../internal/store/release_recovery_test.go) checks a
  linearizable read after close, [Replay](../internal/store/release_replay_probe_test.go)
  checks request replay after graceful close, and
  [CrashRecovery](../internal/store/release_crash_test.go) exercises abrupt
  termination under its own test settings. None restores a non-Local voter.
- From the repository root, run
  `sh scripts/release/storage-gate-floci.sh "$(mktemp -d)" full` with Docker,
  Go, curl and jq. The [gate](../scripts/release/storage-gate.sh) requires all
  16 combinations (including the official App async test, four tests × filesystem, S3, GCS and Azure). It uses
  digest-pinned Floci emulators, loopback endpoints and disposable SDK
  buckets/containers. Missing, skipped or failed cases block the gate.

## Kiri: isolated Kubernetes checks

Use only an approved disposable Kiri environment. The [runner](../scripts/kiri-rhiza-e2e.sh)
uses Docker context `kiri` and builds a Linux arm64 binary from the working
tree. Direct mode uses the Kiri Kubernetes context. Managed mode uses a fresh, privileged k3s container on Kiri with its own API and CRDs.
It needs kubectl, Helm, yq v4, jq, curl with AWS SigV4, Docker, Go, shasum
and tar. Run each mode separately from the repository root:

```sh
sh scripts/kiri-rhiza-e2e.sh direct async
# Only with permission for the operator, Chaos Mesh and cluster RBAC:
sh scripts/kiri-rhiza-e2e.sh managed async
```

Both modes default to `async` when the second argument is omitted.
**Direct** uses the official `RHIZA_*` environment with a disposable S3
gateway. The [direct helper](../scripts/kiri-rhiza-direct.sh) deletes the
original Pod, verifies clean process termination and checks for archive
objects after close. This is not an async crash test. A different Pod UID with
fresh emptyDir storage must return the same committed workspace ID through
the read-only result endpoint. The VersityGW Pod stays alive throughout;
this is not gateway loss, node loss or a fencing test.

**Managed** uses the [experimental operator contract](rhiza-operator-integration.md)
and [three-voter topology](../deploy/rhiza-managed/compos.example.yaml), not
Local recovery. The disposable k3s cluster hosts the pinned Rhiza operator,
Floci S3 and three NoPVC voters. The test verifies a concurrent
write and manual GuardOnly recovery using a
stable Service. A new UID and three Ready voters, preserved published data,
a successful new write, and rejection of old-generation access are required.
Async ACK does not establish publication. The runner requires HTTP 200 and the
same committed workspace ID; an unknown result does not verify restoration.
Set `COMPOS_TEST_CHAOS=1` to also run bounded Chaos Mesh one- and two-voter
outages before the manual drill. Neither proves automatic failover or
cross-Pod intent coordination. See
[Embedded GuardOnly prerequisites and stop conditions](rhiza-operator-integration.md#embedded-guardonly).
Never apply the Local empty-root procedure to a managed voter.

Each run prints a fresh namespace and evidence directory. Inspect the retained
results and cleanup status even on failure. Verify the test namespace, faults,
temporary RBAC and imported image are gone; never remove shared CRDs.

These checks do not establish cloud parity, power-loss behavior, automatic
failover, point-in-time restore, or exactly-once external effects.
