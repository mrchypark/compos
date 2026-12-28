#!/bin/sh
# Render public artifacts only; no Kubernetes access. Use a fresh output directory.
set -eu
ns=${1:?namespace}
out=${2:?output directory}
chart=oci://ghcr.io/mrchypark/charts/rhiza-operator
version=0.1.1
archive=rhiza-operator-$version.tgz
operator=$(jq -er .InitImage "$(dirname "$0")/rhiza-managed/runtime.example.json")
mkdir -p "$out"
cd "$out"
printf '%s:%s\n' "$chart" "$version" > chart-source.txt
helm pull "$chart" --version "$version"
echo "58b13c5d4ed91b7b513a7aca4923f627e2308581a7365d9cc563687fb629ba25  $archive" > chart.sha256
shasum -a 256 -c chart.sha256
tar -xzf "$archive"
# Helm installs crds/ verbatim. Check the exact file Kiri applies separately.
core=$(go mod download -json github.com/mrchypark/rhiza@v0.55.2)
core_dir=$(printf '%s\n' "$core" | jq -er .Dir)
cmp "$core_dir/deploy/operator/cluster-crd.yaml" rhiza-operator/crds/cluster-crd.yaml
test "$(yq .version rhiza-operator/Chart.yaml)" = "$version"
test "$(yq .appVersion rhiza-operator/Chart.yaml)" = "v$version"
helm template "$ns" rhiza-operator -n "$ns" > operator-tagged.yaml
sed "s|ghcr.io/mrchypark/rhiza-operator:v$version|$operator|g" operator-tagged.yaml > operator.yaml
test "$(yq 'select(.kind == "Deployment" and .metadata.name == "rhiza-operator") | .spec.template.spec.containers[].image' operator.yaml)" = "$operator"
curl -fsSL --retry 2 "https://raw.githubusercontent.com/mrchypark/rhiza/operator/v$version/deploy/operator/guarded-recovery-rbac.yaml" -o guard-source.yaml
echo '924a8942ae427c7d3289ecc2856ea3be9534ebb2a5279a0c74e30122581a47be  guard-source.yaml' | shasum -a 256 -c -
sed "s/namespace: rhiza$/namespace: $ns/; s/\[rhiza-sql\]/[compos-http]/" guard-source.yaml |
  yq 'del(.rules[]? | select(.resources[0] == "secrets"))' - > guard-rbac.yaml
