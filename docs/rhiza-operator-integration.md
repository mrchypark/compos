# Rhiza managed operator integration: experimental only

**Production integration is blocked.** Rhiza v0.37.0 supplies neither a
pre-submission durable inbox nor cross-Pod CAS for Compos's original requests;
Compos does not supply an independent equivalent. The current integration
therefore cannot guarantee exact-original recovery across Pod loss or concurrent
Pods. Do not use it with production workloads or existing user data.

## Choose the topology before first boot

| Pods | New deployment | Contract |
| --- | --- | --- |
| 1 | [General direct StatefulSet](../deploy/rhiza-direct/compos.example.yaml) | Local=true, async archive, no Members, no operator |
| 1 | [Local DR](rhiza-dr.md#new-installation) | Async archive, no operator |
| 3 | [Managed RhizaCluster](../deploy/rhiza-managed/compos.example.yaml) | Three voters, experimental only, automatic recovery OFF; no automatic generation DR |

The [v0.37.0 cluster CRD](https://github.com/mrchypark/rhiza/blob/v0.37.0/deploy/operator/cluster-crd.yaml#L125)
requires **3–64** for v1alpha2 `spec.replicas`. Compos targets only 3 in
managed mode. Neither the observed `status.replicas` nor a one-Pod Deployment
changes that constraint. Do not scale between these examples.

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

For isolated experiments only, Compos can open Rhiza v0.37.0 in-process through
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

The [example CR](../deploy/rhiza-managed/compos.example.yaml) is an intentionally
blocked template for a **new isolated test** cluster, not an upgrade procedure.
Its unsafe opt-in is commented out. The workload is the integrated Compos
binary, not a separate reference SQL server.

#### Install the official operator in a new isolated namespace

Use the [official Helm chart](https://github.com/mrchypark/rhiza/tree/v0.37.0/deploy/helm/rhiza-operator)
from the Compos dependency, not a second operator or a Kustomize overlay.
From the Compos root with the module cached, render and review first:

```sh
rhiza=$(go list -m -f '{{.Dir}}' github.com/mrchypark/rhiza)
chart="$rhiza/deploy/helm/rhiza-operator"
ns=compos-test
helm template rhiza "$chart" -n "$ns" --include-crds
```

Install only on an approved test context. The operator watches its own
namespace, can manage Secrets there and needs a cluster-wide Node read grant.
The chart installs missing CRDs but neither upgrades nor rolls them back.
For existing platform-managed CRDs, verify both schemas first and add
`--skip-crds`. Do not delete shared CRDs or take over another release.

```sh
: "${TEST_CONTEXT:?set the approved isolated Kubernetes context}"
helm install rhiza "$chart" --kube-context "$TEST_CONTEXT" -n "$ns" --create-namespace --wait
kubectl --context "$TEST_CONTEXT" -n "$ns" rollout status deployment/rhiza-operator
```

#### Supply the embedded profile and create the cluster

Helm creates neither the database nor its credentials. Prepare a private copy
of the [Compos async runtime profile](../deploy/rhiza-managed/runtime.example.json)
outside Git. Set
`EmbeddedRuntime` to boolean `true`, `ProfileSecretName` to `compos-runtime`,
and both `ApplicationProtocol` and `EvidenceFormat` to
`rhiza-managed-request-append-only/v1`. Use peer UDP 9000 and a matching
v0.37.0 `InitImage` containing `/usr/local/bin/rhiza-ha-init`. Keep
`Storage.enable_reconfiguration=true` and
`Storage.objstore_durability="async"`; direct env defaults do not
configure this profile. Replace all placeholders with dedicated storage,
credentials and a private admin token. Never put credentials in Helm values.

In a separate copy of the CR set the same namespace, pin the tested Compos
image and enable the commented experimental opt-in **only for this test**.
Keep `spec.runtimeProfileRef` equal to the Secret name and key below.

```sh
: "${PROFILE:?private runtime JSON path}" "${CR:?reviewed test CR path}"
kubectl --context "$TEST_CONTEXT" -n "$ns" create secret generic compos-runtime --from-file=runtime.json="$PROFILE"
kubectl --context "$TEST_CONTEXT" -n "$ns" create --dry-run=server -f "$CR"
kubectl --context "$TEST_CONTEXT" -n "$ns" create -f "$CR"
kubectl --context "$TEST_CONTEXT" -n "$ns" get rhizacluster compos -o yaml
```

The selected key mounts at `/etc/rhiza/managed/runtime.json`. Changing the
Secret does not migrate an initialized storage binding. Provide network access
and a client Service separately. Check owner UID, bootstrap, three ready
voters, applied voter count and linearizable operations; a successful Helm
rollout or server dry-run proves none of these.

#### Recovery limits

This is SQL/KV profile 9, not the managed Graph profile. The operator's
healthy-quorum replacement is distinct from whole-generation disaster recovery;
the latter is not supplied for this embedded runtime. Preserve original request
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

This is not a migration of existing Rhiza data. Preserve a verified backup and
obtain a topology-specific migration and restore procedure before changing an
existing deployment. Mixed-version HA and rollback must not be assumed safe.
Local Kiri testing does not establish live-cloud parity or production DR.
