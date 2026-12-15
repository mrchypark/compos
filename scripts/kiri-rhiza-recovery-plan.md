# Kiri Rhiza recovery experiments

Run `sh scripts/kiri-rhiza-e2e.sh managed async` or
`sh scripts/kiri-rhiza-e2e.sh direct async` for a fresh isolated run.
The second argument defaults to `async`, matching all deployment profiles.
`before-ack` is an explicit comparison option only.
The printed evidence directory contains source hashes,
run parameters, and cleanup status. For managed runs check the official chart
snapshot, Helm manifest, operator-image.json, runtime-summary.json and voter
observations. Existing cluster CRDs are not installed or upgraded.

Direct uses RHIZA_APP_MODE=direct and Local with VersityGW. Check both
terminal exit codes, the post-close object listing, distinct Pod UIDs and
the matching committed result recovered on a new empty volume. This tests
orderly shutdown, not survival of async ACKs after an abrupt crash.
Managed tests exercise quorum loss and restoration, not archive DR or
automatic resolution of every unknown outcome.

## Additional recovery scenarios (plan only)

This is a handoff specification, not an executable recovery test. The user has
approved a new, unique, dedicated Kiri test namespace. Do not run the experiment
until the Compos implementation and test driver are stable. Preflight is
read-only: `sh scripts/kiri-rhiza-preflight.sh APPROVED_TEST_NAMESPACE`.
It selects context `kiri` explicitly; it does not verify the namespace is
isolated or authorized. No production data or existing workload may be used.
`sh scripts/kiri-rhiza-chaos.sh NAMESPACE NAMESPACE_UID POD POD_UID EVIDENCE_DIR
COMMAND [ARG...]` is only a bounded, UID-checked PodChaos fault helper for a
fresh `kiri-rhiza-*` namespace. It checks injection and restoration; it does not
provision a cluster, restart a Pod, create an unknown outcome, or test the
ledger. It must be driven only against resources owned by the test run.

## Implementation gate

The Rhiza owner's proposed contract needs to be implemented and verified in
Compos: one Execute batch begins with a **plain INSERT** into a unique business
ledger (not INSERT OR IGNORE); the business change, complete result and outbox
commit in that same batch, with atomic failure on any condition. The stable
business key, exact intent digest, and stable request ID must survive a Pod
replacement. A linearizable ledger read may accept only the matching completed
row; another intent is a conflict. An absent row, timeout or expired/unknown
receipt is not proof of non-submission and must not trigger a replacement or
new ID. External effects and automatic progress for requests never submitted
are not guaranteed.

At preparation time `internal/kernel/rhiza.go` starts `prepareRhiza` with a
SELECT guard and appends the ledger INSERT later, so it does not match that
specified first-statement contract. Existing managed recovery is documented as
same-process only. Do not infer that either is a verified implementation of the
new design. Recheck current sources and coordinate with the implementation owner.

## Required executable driver, to be completed against stable APIs

Create a test-only driver and orchestrator in `scripts/` or a test directory;
do not touch implementation-owner files. Pin the Compos image by digest and
the compatible Rhiza operator/init image, runtime profile and Chaos Mesh
versions. Record the revision, cluster UID/generation and image digests. Use a
new, uniquely named RhizaCluster with exactly three ready voter Pods, dedicated
disposable storage and only test credentials. Verify owner UIDs, labels, object
store isolation, admission/catchup, three voters and application readiness;
readiness by itself is not a quorum or linearizability proof. Never target
existing Pods or install/modify shared controllers.

1. Create a test workspace and fixed command envelope with unique business key,
   fixed request ID, exact canonical intent/digest and stable principal. Save
   evidence outside the Pod and scope it to the disposable test cluster.
2. Direct traffic to a known first Pod and use a test-only synchronization hook
   at a verified post-submission/pre-response boundary. Inject a bounded,
   namespace- and Pod-UID-scoped Chaos Mesh network fault to lose the response;
   capture actual fault status and a real `commit_unknown`, not merely a client
   timeout. If that window or unknown cannot be proven, report inconclusive.
3. Remove the network fault, verify restoration, then use a bounded PodChaos
   fault on only that Pod to restart it. Confirm old and new Pod UIDs and that
   the reader is a *different* Pod, admitted to the same cluster generation
   and caught up. Never infer successful recovery from process readiness alone.
4. Using the same business key and exact intent, exercise the implementation's
   **read-only resolution path**, not a new submission. Capture linearizable
   ledger and business-effect evidence: one completed matching row, stored
   result, one intended business change, and expected outbox/activities counts.
   An absent row or unreadable result remains unresolved; zero is not a pass.
   Check conflict for the same key with a different intent without executing a
   mutation; verify no new submission or external effect.
5. Separately, using fresh test keys in a controlled pre-unknown scenario, race
   equivalent requests through two Pods and assert one database effect and
   one ledger row; force a failed condition and assert no partial batch. Verify
   same-key/different-intent conflict and repeated linearizable reads. Do not
   conflate this with permission to retry an unresolved unknown.
6. Exercise unresolved/expired/timeout paths and prove they do not submit again.
   Fault recovery, admission and linearizable visibility require independent
   evidence, as do injection and duplicate-effect assertions.

The eventual orchestrator must track every resource it creates using a unique
run label and actual UID; use a trap for normal exit, failure and signals. Delete
only its own Chaos resources first and verify rollback, then delete only its own
workloads, namespace-scoped resources, object data and volumes, respecting
owner UIDs and deletion policy. Do not delete the approved namespace itself or
pre-existing/shared resources. Detect finalizers/orphaned volumes and report any
cleanup failures. Retain redacted logs and assertion output needed to diagnose
failures outside the disposable resources. No resource was created by this
preparation. A killed orchestrator may require a documented, UID-checked manual
cleanup; never claim cleanup from a trap alone.

## Gaps

The scenario driver, precise fault hook and stable test profile/image have not
yet been supplied or verified. The namespace is authorized but has not been
created by this work. No new chaos or 3-voter recovery test has run. Kiri is
local single-node infrastructure and cannot establish
multi-node or production disaster-recovery behavior.
