# Kiri Rhiza recovery experiments

Run `sh scripts/kiri-rhiza-e2e.sh managed async` or
`sh scripts/kiri-rhiza-e2e.sh direct async` for a fresh isolated run.
The second argument defaults to `async`, matching all deployment profiles.
`before-ack` is a direct-mode comparison option only.
The printed evidence directory contains source hashes,
run parameters and cleanup status. Direct mode uses Kiri Kubernetes with
VersityGW, and checks restoration after clean shutdown. Managed mode runs a
disposable, privileged k3s node inside Kiri Docker, with its own CRDs,
Floci S3 and Rhiza Core v0.55.2 with the independent
[`operator/v0.1.1` image pin](../docs/rhiza-operator-integration.md#prepare-the-isolated-deployment). Manual `OFF` cutover via `recover-source-uid`
was removed in Rhiza v0.48.7, so the default managed run uses
`COMPOS_TEST_RECOVERY=A` (`A` or `B`) and does not accept `COMPOS_TEST_CHAOS=1`.
Inspect the operator image, automatic transition, Service routing, old and new UIDs,
recovered workspace and stale-access responses. Async recovery may lose
unpublished writes. Only HTTP 200 with the matching `committed` workspace ID
passes the restore check. An `unknown` result proves neither publication nor loss.
This drill is not a production migration.

The topology remains three voters with the default archive format. The v0.39.0
fixed learners are non-voting and are not part of this drill. Archive compression
and inline tails remain disabled: v0.40.0 introduced them as opt-in for new
clusters only, older readers cannot open the new format, and inline tails are
unsupported for managed clusters. The v0.41.0 Graph property indexes are optional
and are not enabled for this SQL/KV drill.

## Automatic GuardOnly A/B

Use A for the isolated demonstration. B selects the same automatic path in
`operator/v0.1.1`; use a new run if separate B evidence is needed. Do not set
`COMPOS_TEST_CHAOS=1` or use the PodChaos helper for this scenario.

```sh
COMPOS_TEST_RECOVERY=A sh scripts/kiri-rhiza-e2e.sh managed async
# Optional independent run:
COMPOS_TEST_RECOVERY=B sh scripts/kiri-rhiza-e2e.sh managed async
```

1. Confirm the disposable k3s context, the `networkchaos` controller,
   established NetworkChaos CRD and working chaos-daemon with `NET_ADMIN`.
   Stop if unavailable; do not grant privileges on shared Kiri. Verify
   eight-second grace, three Ready source voters, an acknowledged workspace
   and authenticated probe access. Record the operator and source Pod names,
   UIDs and addresses, Service UID, source UID and automatic armed hash.
2. Create one namespace-scoped NetworkChaos: `action: partition`,
   `direction: both`, `duration: 120s`. Select exactly the operator Pod by
   name and target exactly the three recorded source Pod names, all selected
   on each side. Avoid labels that could match replacement Pods. Record the
   experiment UID, actual targets, timestamps and active injection status.
   Confirm operator probes fail while voter peers, storage, Kubernetes API
   and new voters remain reachable. An injection condition alone is not proof.
3. Capture the Service before, during and after injection. Require armed →
   `quorum-lost-since` → `recovery-source` without a manual trigger. Correlate
   the grace interval and automatic decision with active isolation. If the
   fault expires before that decision, report inconclusive. Apply the
   [transition and routing checks](../docs/rhiza-operator-integration.md#automatic-guardonly-drill-a-optional-b).
   Check EndpointSlice ready addresses against replacement Pod IPs; a
   Service port-forward alone only exercises one Pod.
4. Remove only the recorded fault after checking its UID, including on
   interruption. Confirm deletion and restored connectivity independently.
   Recheck all three source UIDs and directly contact each old HTTP listener.
   Require an explicit sealed write rejection and a refused strong read
   (503, unknown, no result), not a timeout. Do not require sealed voters to
   become Ready. Via the stable Service compare the original workspace ID
   and verify a fresh write and read. Record any missing async ACKs; never
   retry ambiguous writes.
5. Retain redacted observations and cleanup status. Verify owned forwards,
   disposable node, network, run image and temporary files are gone. If
   teardown prevents observing network restoration, mark it unverified.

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
