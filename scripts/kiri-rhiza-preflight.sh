#!/bin/sh
# Read-only prerequisites. Never switches context or creates cluster resources.
set -eu

if [ "$#" -ne 1 ]; then
  echo "usage: $0 APPROVED_TEST_NAMESPACE" >&2
  exit 2
fi
namespace=$1
case "$namespace" in
  ''|*[!a-z0-9.-]*|.*|-*|*..*|*-) echo "invalid namespace" >&2; exit 2 ;;
esac
for bin in kubectl jq; do
  command -v "$bin" >/dev/null 2>&1 || { echo "missing: $bin" >&2; exit 1; }
done
context=kiri
kubectl config get-contexts -o name | grep -Fx "$context" >/dev/null || {
  echo 'kiri context missing' >&2; exit 1;
}
echo "Read-only preflight: context=$context namespace=$namespace"
kubectl --context "$context" cluster-info --request-timeout=5s >/dev/null
kubectl --context "$context" get namespace "$namespace" -o json --request-timeout=5s |
  jq -e '.status.phase == "Active" and .metadata.deletionTimestamp == null' >/dev/null
echo 'Namespace exists and is active; this does not prove isolation or approval.'
kubectl --context "$context" get crd networkchaos.chaos-mesh.org podchaos.chaos-mesh.org rhizaclusters.rhiza.mrchypark.dev -o name --request-timeout=5s
kubectl --context "$context" get nodes -o json --request-timeout=5s |
  jq -r '.items[] | [.metadata.name, ([.status.conditions[] | select(.type == "Ready") | .status][0] // "Unknown")] | @tsv'
for resource in pods services persistentvolumeclaims networkchaos.chaos-mesh.org podchaos.chaos-mesh.org rhizaclusters.rhiza.mrchypark.dev; do
  printf '%s list: ' "$resource"
  kubectl --context "$context" --namespace "$namespace" auth can-i list "$resource" --request-timeout=5s
done
echo 'Preflight only: no implementation stability, controller health, fault injection, recovery or cleanup verified.'
