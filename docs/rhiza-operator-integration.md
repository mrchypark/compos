# Rhiza managed operator integration: experimental only

**Production integration is blocked.** Compos has neither a pre-submission
durable inbox nor cross-Pod CAS for its original requests. The current integration
therefore cannot guarantee exact-original recovery across Pod loss or concurrent
Pods. Do not use it with production workloads or existing user data.

## Choose the topology before first boot

| Pods | New deployment | Contract |
| --- | --- | --- |
| 1 | [General direct StatefulSet](../deploy/rhiza-direct/compos.example.yaml) | Local=true, async archive, no Members, no operator |
| 1 | [Local DR](rhiza-dr.md#new-installation) | Async archive, no operator |
| 3 | [Managed RhizaCluster](../deploy/rhiza-managed/compos.example.yaml) | Three voters, experimental only, automatic recovery OFF; no automatic generation DR |

The cluster CRD from [`operator/v0.1.8`](https://github.com/mrchypark/rhiza/releases/tag/operator/v0.1.8)
requires **3–64** for v1alpha2 `spec.replicas`. Compos targets only 3 in
managed mode. Neither the observed `status.replicas` nor a one-Pod Deployment
changes that constraint. Do not scale between these examples.

In `operator/v0.1.8`, GuardOnly uses Rhiza's managed scaling path. Install the matching
CRDs and operator RBAC first. For managed replica changes, update
`RhizaCluster.spec.replicas`, never the generated Deployment. Do not start a
replica change during guarded recovery or trigger recovery during scaling.
The Compos recovery drill keeps three voters throughout; it does not test resizing.

Run `sh deploy/check-rhiza.sh` from the repository root with Go, the cached
Rhiza module, yq v4 and jq. This checks the dependency CRD replica bounds and
template settings offline, not API admission or whether the image honors Local.

### One Pod: new direct Local store only

The async example can acknowledge writes before they reach the archive.
Do not use its archive as evidence that every acknowledged write is safe.
Use a Compos image integrated with the official Rhiza environment loader.
Replace both namespaces and the image. Set `RHIZA_APP_MODE=direct`,
`RHIZA_LOCAL=true` and `RHIZA_OBJSTORE_DURABILITY=async` from first boot.
Set a unique stable `RHIZA_CLUSTER_ID`. Compos defaults this environment
path to async when no `RHIZA_PVC_CONFIG` is supplied. Keep membership,
operator identity and managed profiles unset. Use a CSI driver with
ReadWriteOncePod support and provision the objects claim on storage independent
of the node data failure domain. Separate claims alone do not guarantee this.
Keep both claims across ordinary restarts. Never force-delete a Pod while its
writer may still be running.

Direct multi-member deployments also support `async`, but require their own
membership and identity settings, not copies of this Local Pod. On orderly
shutdown, drain writes and check the error from `App.Close()`. A ready Local
instance runs `syncLocalBackup` on close. If close fails, report the error,
preserve the data root and verify the archive before any handoff. A crash
can skip close entirely. Neither shutdown nor quorum makes an async ACK
proof of remote persistence at the time of the write.

Never switch an existing nonlocal voter to Local or restore it onto an empty
disk. Local recovery restores only published data; acknowledged writes can
be lost. Recovery requires the old
writer fully stopped and fenced, the entire node data root (`/data/node`)
absent, and the original independent archive and identical settings/binding
for `rhiza.Open`. Preserve the old volume; do not clear it. This is not
managed recovery, HA, or a procedure for migrating existing data.

### Three Pods: managed

For isolated experiments only, Compos can open Rhiza Core v0.57.0 in-process through
`managedruntime.OpenAppFromEnvironment` and its single managed Host.
The operator injects `RHIZA_CLUSTER_UID`, which selects managed mode
automatically. Set
`COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true` in the managed Pod. Without the
explicit unsafe opt-in startup fails closed. The
operator supplies the identity and runtime profile; do not also configure
`RHIZA_DATA_DIR` or select Rhiza direct mode. Startup fails closed on
configuration or migration errors. `/readyz` checks the managed runtime after
the complete Compos schema migration; it does not prove a current quorum.
The health response marks managed storage `experimental_unsafe`, with
`durable_original_record: false` and `cross_pod_coordination: false`.

The [example CR](../deploy/rhiza-managed/compos.example.yaml) and
[async profile](../deploy/rhiza-managed/runtime.example.json) are templates
for the [Embedded GuardOnly drill](#embedded-guardonly) below. They are not
ready to apply: the writer is a placeholder and the unsafe startup approval
must be supplied explicitly.

#### Request recovery limits

This is SQL/KV profile 9, not the managed Graph profile. The operator's
healthy-quorum replacement is distinct from whole-generation disaster recovery;
the example requires manual authorization for the latter. Preserve original request
IDs and payloads on uncertain outcomes. An unknown managed SQL response includes
the Rhiza `request_id`; `POST /internal/v1/rhiza/recover-sql` with
`{"request_id":"..."}` asks the same Host to recover that exact retained
original without resubmitting it. Restrict this internal endpoint at the trusted
gateway. It accepts only the pending ID observed by this running process; a
request routed to another Pod or a restarted process remains unresolved. A 200
response contains a validated committed SQL receipt; unavailable,
missing, mismatched or invalid evidence remains unknown and is not evidence of
non-execution. `sql_not_submitted` applies only to that invocation and does not
resolve an earlier pending request; its `recovery_required` field reports the
Host's indication. Readiness alone establishes no resolution.

Compos does not independently and durably journal the original generated SQL
payload, request ID, cluster identity and generation. The response selector is
available only if the caller
receives and retains it, and a failed connection may prevent that. Preserve the
client command and any returned selector outside this process; do not assume an
in-memory or same-Host write is a durable request journal. A retained receipt
may expire. A response can be lost even after successful recovery.
Within one running process, managed SQL writes are serialized and an observed
unresolved original blocks new writes until that exact original is recovered.
This gate is volatile, does not coordinate other Pods, and does not survive a
restart; it is not a durable journal or a cluster-wide fencing mechanism.

v0.41.0 adds optional managed Graph property indexes with indexed-recovery
safeguards for managed Graph profiles; this SQL/KV profile does not configure
them. v0.39.0 fixed learners are non-voting and do not replace the three voters
or supply durable intent storage. v0.40.0 archive compression and inline tails
remain disabled for managed clusters, where inline tails are unsupported.

For Compos, use fresh Local storage or a new cluster with an unused archive
prefix. This procedure does not cover mixed-version peers or old WAL reuse.
The [Core v0.57.0 release](https://github.com/mrchypark/rhiza/releases/tag/v0.57.0)
describes `LiveBlueGreen` handoff for incompatible upgrades with BeforeAck or
Async durability and opt-in guarded `Rolling` upgrades. The
[compatibility matrix](https://github.com/mrchypark/rhiza/blob/v0.57.0/deploy/operator/compatibility.json)
lists Core 0.57 under operator 0.1. Neither upgrade path is tested by this drill.

Preserve existing cluster data and use a logical export and import into a new
installation when moving it. Local Kiri testing does not establish live-cloud
parity or production DR.

## Embedded GuardOnly

**Separate, isolated drill only.** Rhiza Core v0.57.0 provides the
[embedded probe handlers](https://pkg.go.dev/github.com/mrchypark/rhiza@v0.57.0/pkg/managedruntime#WithGuardProbe).
The operator is released independently. Neither the SDK pin nor installing Helm
proves that the running operator and Compos image implement this contract.
Never convert an existing deployment in place.

### Prepare the isolated deployment

1. Use a new dedicated namespace, fresh archive prefix, exclusive credentials
   and **three NoPVC voters**. Review both CRDs, RBAC and the Helm chart
   from `operator/v0.1.8`, not the Core SDK version. Render the reviewed chart
   offline and verify the OCI index digest before deployment:

   ```sh
   helm template rhiza "${OPERATOR_CHART:?set the local operator chart path}" -n compos-test --include-crds
   docker buildx imagetools inspect ghcr.io/mrchypark/rhiza-operator:v0.1.8
   ```

   Use the top-level `Digest`, not a platform manifest. Pin
   **both** operator image and runtime `InitImage` to
   `ghcr.io/mrchypark/rhiza-operator@sha256:0925789631914b6eb31e2230c8fc27026bf34d0bdf28edaa0385de3811c687db`.
   Install only in the approved test context. Verify existing shared CRDs;
   never replace them or adopt another release. Stop on incompatibility.
2. Review `guarded-recovery-rbac.yaml` from the same operator release
   with the actual namespace, operator and host accounts and `compos-http`
   Service. Omit reference SQL Secret access. Check namespace-wide creation,
   host token issuance, anchor access and cluster-scoped self-review. Do not
   overwrite shared bindings. Stop if required permissions cannot be isolated.
3. Prepare a private, immutable Secret `compos-runtime`, key `runtime.json`.
   Use the flattened `operator/v0.1.8` `V1Alpha2RuntimeProfile` schema (omit the removed
   `EmbeddedRuntime`, `GuardOnly`, and `SQLSecret` fields), and match
   `ProfileSecretName`, `ApplicationProtocol` and `EvidenceFormat` to the
   examples. Keep `Storage.enable_reconfiguration: true`. Replace all
   placeholders including the private admin bearer token. Never commit the
   Secret. Use this exact combination for the async drill:

   | Storage.objstore_durability | Derived guard version | Policy.allowDataLoss |
   | --- | --- | --- |
   | `async` | `async-v1` | `true` |
   | `before-ack` | `before-ack-v1` | `false` |

   Keep the bounded grace, cooldown and daily limit. Keep
   `automaticRecovery: "OFF"` for manual operation. A/B can seal a healthy
   source during operator isolation. Even manual async recovery can discard
   acknowledged writes beyond the sealed prefix. Do not weaken before-ack
   durability tests or use this profile where ACK loss is unacceptable.
4. Match top-level `WriterImage` exactly to the sole Compos container image
   by trusted `@sha256` digest. In the isolated CR set literal environment
   values `COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true` and
   `COMPOS_BIND=:8080`. Set the named HTTP container port, readiness
   `/readyz` and Service port to TCP 8080; set peer UDP and profile
   `PeerPort` to 9090. Override differing template or image defaults together.
   Never set or overwrite `RHIZA_GENERATION_GUARD`, cluster or Pod identity.
   Compos wraps its existing App with `managedruntime.WithGuardProbe` on
   the same listener. Keep `/recovery/probe` private to the operator and
   block public access to internal recovery routes.

### Manual generation recovery

1. After server-side validation, create the new cluster. Wait for three
   admitted Ready voters and verify linearizable operations. Create the
   [stable Service](../deploy/rhiza-managed/service.example.yaml) **once**,
   selecting the live source UID and generation via
   `rhiza.mrchypark.dev/cluster-uid` and `rhiza.mrchypark.dev/generation`.
   Verify its endpoints, authenticated operator challenges and rejection
   of unauthorized probes. The Service annotation `embedded-guard-armed`
   is for automatic A/B policies only; manual OFF does not require it.
2. Record the source UID, generation, old Pod addresses and acknowledged
   test writes. Block client traffic, background work and external effects.
   Check archive publication independently and reconcile uncertain requests.
   Stop on missing evidence or unacceptable potential loss.
3. **The source seal is irreversible.** Rhiza v0.48.7 removed the
   `rhiza.mrchypark.dev/recover-source-uid` Service annotation trigger; use
   `automaticRecovery: "A"` or `"B"` for guarded automatic recovery drills. Do
   not use a generic recovery CR, delete voters or manually redirect the Service.
4. Verify the source seal, new generation and anchor, three new Ready voters
   and Service endpoints exclusively on the replacement. Check the old Pods
   directly: both writes and strong reads must be rejected. A timeout or an
   unreachable Pod alone does not demonstrate fencing. Compare linearizable
   reads with the recorded ACKs, account for any lost suffix, then verify a
   fresh write and read via the Service. Never reapply the old selector.
5. On any discrepancy keep traffic blocked, preserve both generations'
   evidence and escalate. Never switch back to a sealed source or replay
   uncertain commands. Remove only resources owned by the drill after
   verification; preserve shared infrastructure and existing data.

Generation fencing does not deduplicate external effects, reconstruct lost
request payloads or transfer the process-local pending gate to another Pod.

### Automatic GuardOnly drill (A; optional B)

Use the [Kiri test procedure](../scripts/kiri-rhiza-recovery-plan.md#automatic-guardonly-ab)
instead of the manual trigger above.
Exercise A first; report B only if run on a separate fresh source.
Check the live CR against the chosen policy and the
immutable profile against the public `operator/v0.1.8` `V1Alpha2RuntimeProfile` type. Set
`Policy.failureGraceSeconds=8` only in the disposable profile
before Secret creation. Record the
official chart, CRDs, GuardOnly RBAC and running operator/init image digests.

1. With three healthy voters, verify the stable Service selects the source
   UID at generation `0`. Wait for the operator to set
   `rhiza.mrchypark.dev/embedded-guard-armed` on that Service. Capture the
   hash, not a Boolean. Never write it manually.
2. After arming, isolate only the operator from the three original voters
   for at most 120 seconds with bidirectional NetworkChaos. This tests loss
   of operator visibility, not loss of voter quorum. Correlate the operator's
   `rhiza.mrchypark.dev/quorum-lost-since` with the fault interval and
   configured grace. Require an automatic source transition tied to the
   original Service UID and a different target CR UID. Check `manual` is
   false or absent, `guardVersion=async-v1`, `durability=async` and
   `acceptedUnpublishedTailLoss=true`. Preserve the source
   transition. Verify the target consumed the recovery anchor, has a binding,
   generation `0`, no transition, `automaticRecovery: "OFF"` and three Ready voters.
3. Check the same Service UID now selects only that target at generation
   `0`. Under `rhiza.mrchypark.dev/`, `recovery-source` must name the
   original UID; `embedded-guard-armed` and
   `quorum-lost-since` must be absent at cutover. Verify routing, data and
   fencing separately as in manual step 4. A switch alone does not prove
   live-source fencing or continued automatic recovery.
