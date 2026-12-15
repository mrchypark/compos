#!/bin/sh
# Offline topology checks only; not Kubernetes admission or runtime verification.
set -eu
cd "$(dirname "$0")/.."
crd="$(go list -m -f '{{.Dir}}' github.com/mrchypark/rhiza)/deploy/operator/cluster-crd.yaml"
managed=deploy/rhiza-managed/compos.example.yaml
direct=deploy/rhiza-direct/compos.example.yaml
yq -o=json "$crd" |
jq -e '
  .metadata.name == "rhizaclusters.rhiza.mrchypark.dev" and
  (.spec.versions[] | select(.name == "v1alpha2" and .served == true) |
   .schema.openAPIV3Schema.properties.spec.properties.replicas |
   .type == "integer" and .minimum == 3 and .maximum == 64)
' >/dev/null
yq -o=json "$managed" |
jq -e --slurpfile profiles deploy/rhiza-managed/runtime.example.json '
  $profiles[0] as $p |
  ($profiles | length) == 1 and $p.EmbeddedRuntime == true and
  $p.Storage.objstore_durability == "async" and $p.Storage.enable_reconfiguration == true and
  $p.ProfileSecretName == .spec.runtimeProfileRef.name and .spec.runtimeProfileRef.key == "runtime.json" and
  $p.ApplicationProtocol == .spec.applicationProtocol and $p.EvidenceFormat == .spec.applicationProtocol and
  any(.spec.workload.podTemplate.spec.containers[0].ports[]; .protocol == "UDP" and .containerPort == $p.PeerPort) and
  .apiVersion == "rhiza.mrchypark.dev/v1alpha2" and .kind == "RhizaCluster" and
  .spec.replicas == 3 and .spec.automaticRecovery == "OFF" and
  ((.spec.workload.podTemplate.spec.containers[0].env // []) |
   all(.[]; (.name | startswith("RHIZA_") | not) and .name != "COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA"))
' >/dev/null
yq -o=json "$direct" |
jq -e '
  select(.kind == "StatefulSet") |
  .spec.replicas == 1 and (.spec.volumeClaimTemplates | length) == 2 and
  (.spec.template.spec.containers[0].env |
   (length == (unique_by(.name) | length)) and all(.[]; .name | startswith("RHIZA_")) and
   (INDEX(.name) | map_values(.value) |
    .RHIZA_APP_MODE == "direct" and .RHIZA_LOCAL == "true" and
    .RHIZA_CLUSTER_ID == "compos-direct" and .RHIZA_NODE_ID == "node-1" and
    .RHIZA_CLUSTER_MEMBERS == null and .RHIZA_OBJSTORE_DURABILITY == "async" and
    .RHIZA_OBJSTORE_PROVIDER == "filesystem" and
    .RHIZA_DATA_DIR == "/data/node" and .RHIZA_OBJSTORE_DIR == "/objects/store"))
' >/dev/null
grep -qx 'RHIZA_OBJSTORE_DURABILITY=async' deploy/rhiza-dr/direct.env
echo "Rhiza replica bounds and async direct, managed and DR profiles OK"
