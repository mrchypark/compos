#!/bin/sh
# Check the official SDK and CRD contract offline; Kiri verifies live admission.
set -eu
cd "$(dirname "$0")/.."
test "$(go list -m -f '{{.Version}}' github.com/mrchypark/rhiza)" = v0.42.0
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
service=$(yq -o=json deploy/rhiza-managed/service.example.yaml)
yq -o=json "$managed" |
jq -e --argjson svc "$service" --slurpfile profiles deploy/rhiza-managed/runtime.example.json '
  $profiles[0] as $p |
  .spec.workload.podTemplate.spec.containers as $cs | $cs[0] as $app |
  .metadata.name == "compos" and .spec.logicalID == "compos" and
  .spec.genesisIntent == "Create" and .spec.deletionPolicy == "Orphan" and
  (.spec | has("persistentVolume") | not) and ($cs | length) == 1 and
  $p.InitImage == "ghcr.io/mrchypark/rhiza-operator@sha256:9bd976284b827b1f0936fd530de37df9c6df350e21dfbbe6664705e2ff1a5888" and
  $p.GuardOnly.Version == "async-guard-v1" and $p.GuardOnly.Policy.allowDataLoss == true and
  ($p.GuardOnly | has("SQLSecret") | not) and $p.GuardOnly.WriterImage == $app.image and
  ($app.image | test("@sha256:[0-9a-f]{64}$")) and $p.PeerPort == 9090 and
  $app.env == [{"name":"COMPOS_BIND","value":":8080"}] and
  $app.readinessProbe.httpGet == {"path":"/readyz","port":8080} and
  any($app.ports[]; .name=="http" and .protocol=="TCP" and .containerPort==8080) and
  $svc.kind=="Service" and $svc.metadata.namespace==.metadata.namespace and
  $svc.metadata.name==$p.GuardOnly.Service and $svc.spec.type=="ClusterIP" and
  $svc.spec.selector=={"rhiza.mrchypark.dev/cluster-uid":"replace-with-source-uid","rhiza.mrchypark.dev/generation":"0"} and
  $svc.spec.ports==[{"name":"http","protocol":"TCP","port":8080,"targetPort":"http"}] and
  ($profiles | length) == 1 and $p.EmbeddedRuntime == true and
  $p.Storage.objstore_durability == "async" and $p.Storage.enable_reconfiguration == true and
  $p.ProfileSecretName == .spec.runtimeProfileRef.name and .spec.runtimeProfileRef.key == "runtime.json" and
  $p.ApplicationProtocol == .spec.applicationProtocol and $p.EvidenceFormat == .spec.applicationProtocol and
  any(.spec.workload.podTemplate.spec.containers[0].ports[]; .name == "peer-quic" and .protocol == "UDP" and .containerPort == $p.PeerPort) and
  .apiVersion == "rhiza.mrchypark.dev/v1alpha2" and .kind == "RhizaCluster" and
  .spec.replicas == 3 and .spec.automaticRecovery == "OFF"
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
go test -tags=rhizadeploy -mod=readonly -count=1 ./deploy
echo "Rhiza replica bounds and async direct, managed and DR profiles OK"
