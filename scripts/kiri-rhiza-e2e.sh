#!/bin/sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
mode=${1:-managed}
durability=${2:-async}
readonly mode durability
usage() { echo "usage: $0 [direct|managed] [async|before-ack]" >&2; exit 2; }
[ "$#" -le 2 ] || usage
case "$mode" in managed|direct) ;; *) usage;; esac
case "$durability" in async|before-ack) ;; *) usage;; esac
for cmd in kubectl helm yq jq curl docker go shasum tar; do command -v "$cmd" >/dev/null || { echo "missing $cmd" >&2; exit 1; }; done
run_id=$(date -u +%m%d%H%M%S)-$$
ns="kiri-rhiza-$run_id"
image="compos-kiri-$run_id:run"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/compos-kiri.XXXXXX")
evidence=$(mktemp -d "${TMPDIR:-/tmp}/compos-kiri-evidence.XXXXXX")
echo "evidence=$evidence namespace=$ns mode=$mode durability=$durability" | tee "$evidence/run.txt"
ns_uid='' operator_installed=false chaos_created=false image_created=false image_imported=false
pids=''
k() { kubectl --context kiri --request-timeout=10s -n "$ns" "$@"; }
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  for pid in $pids; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done
  if [ -n "$ns_uid" ]; then
    current=$(kubectl --context kiri get namespace "$ns" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    if [ "$current" != "$ns_uid" ]; then echo 'CLEANUP: namespace UID mismatch; refusing deletion' >&2; rc=1
    else
      if [ "$mode" = managed ]; then
      k get podchaos -o json > "$evidence/cleanup-chaos.json" 2>/dev/null || true
      k delete podchaos --all --wait=true --timeout=90s || rc=1
      k delete rhizacluster compos --ignore-not-found --wait=true --timeout=60s || rc=1
      if [ "$operator_installed" = true ]; then helm uninstall "$ns" --kube-context kiri -n "$ns" --wait --timeout 90s || rc=1; fi
      if [ "$chaos_created" = true ]; then kubectl --context kiri -n "$ns" delete -f "$tmp/chaos.yaml" --ignore-not-found --wait=true --timeout=90s || rc=1; fi
      fi
      kubectl --context kiri delete namespace "$ns" --wait=true --timeout=120s || rc=1
      remaining=$(kubectl --context kiri get namespace "$ns" --ignore-not-found -o name) || rc=1
      [ -z "$remaining" ] || { echo 'CLEANUP: namespace remains' >&2; rc=1; }
    fi
  fi
  if [ "$image_imported" = true ]; then docker exec kiri-k8s ctr -n k8s.io images rm "docker.io/library/$image" || rc=1; fi
  if [ "$image_created" = true ]; then docker image rm "$image" || rc=1; fi
  rm -rf "$tmp"
  [ ! -e "$tmp" ] || { echo "CLEANUP: $tmp remains" >&2; rc=1; }
  printf 'exit=%s\n' "$rc" > "$evidence/cleanup-status.txt"
  echo "evidence=$evidence"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

# Copy only application inputs, and record the exact snapshot actually built.
mkdir "$tmp/src"
(cd "$root" && find cmd internal -type f ! -name "*_test.go" -print | LC_ALL=C sort | xargs shasum -a 256; shasum -a 256 go.mod go.sum) > "$tmp/source-before.sha256"
cp -R "$root/cmd" "$root/internal" "$root/go.mod" "$root/go.sum" "$tmp/src/"
(cd "$tmp/src" && find cmd internal -type f ! -name "*_test.go" -print | LC_ALL=C sort | xargs shasum -a 256; shasum -a 256 go.mod go.sum) > "$evidence/source-files.sha256"
cmp -s "$tmp/source-before.sha256" "$evidence/source-files.sha256" || { echo 'source changed during snapshot; refusing mixed build' >&2; exit 1; }
(cd "$tmp/src" && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$tmp/compos" ./cmd/server)
(cd "$root" && find cmd internal -type f ! -name "*_test.go" -print | LC_ALL=C sort | xargs shasum -a 256; shasum -a 256 go.mod go.sum) > "$evidence/source-after-build.sha256"
cmp -s "$evidence/source-files.sha256" "$evidence/source-after-build.sha256" || { echo 'source changed during build; refusing stale build' >&2; exit 1; }
cat > "$tmp/Dockerfile" <<'EOF'
FROM scratch
COPY compos /compos-server
USER 65532:65532
ENV COMPOS_BIND=0.0.0.0:7878
ENTRYPOINT ["/compos-server"]
EOF
docker build --load -f "$tmp/Dockerfile" -t "$image" "$tmp" > "$evidence/build.log" 2>&1
image_created=true
docker image inspect "$image" --format '{{.Id}}' > "$evidence/image-id.txt"
docker save "$image" | docker exec -i kiri-k8s ctr -n k8s.io images import - > "$evidence/import.log"
image_imported=true
kubectl --context kiri create namespace "$ns" -o json > "$evidence/namespace.json"
ns_uid=$(jq -r .metadata.uid "$evidence/namespace.json")

forward() {
  target=$1 file=$2 port=$3
  kubectl --context kiri -n "$ns" port-forward --address 127.0.0.1 "$target" "0:$port" > "$file" 2>&1 &
  pid=$!; pids="$pids $pid"
  n=0
  while [ "$n" -lt 30 ]; do
    grep -q 'Forwarding from 127.0.0.1:' "$file" && return 0
    kill -0 "$pid" 2>/dev/null || { cat "$file" >&2; return 1; }
    n=$((n+1)); sleep 1
  done
  return 1
}
port_of() { sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\).*/\1/p' "$1" | head -1; }
if [ "$mode" = direct ]; then . "$root/scripts/kiri-rhiza-direct.sh"; exit 0; fi
curl -fsSL https://charts.chaos-mesh.org/chaos-mesh-2.8.9.tgz -o "$tmp/chaos.tgz"
tar -xzf "$tmp/chaos.tgz" -C "$tmp"
helm template "$ns" "$tmp/chaos-mesh" -n "$ns" --set clusterScoped=false --set "controllerManager.targetNamespace=$ns" --set controllerManager.replicaCount=1 --set 'controllerManager.enabledControllers[0]=podchaos' --set dashboard.create=false --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock --set dnsServer.create=false | yq 'select(.kind != "MutatingWebhookConfiguration" and .kind != "ValidatingWebhookConfiguration")' - > "$tmp/chaos.yaml"
# Cluster-scoped names are generated from the unique release; refuse collisions.
for name in $(yq -r 'select(.kind == "ClusterRole" or .kind == "ClusterRoleBinding") | (.kind | downcase) + "/" + .metadata.name' "$tmp/chaos.yaml" | sed '/^---$/d;/^$/d'); do
  if kubectl --context kiri get "$name" -o name >/dev/null 2>&1; then echo "resource collision: $name" >&2; exit 1; fi
done
chaos_created=true
k create --validate=strict -f "$tmp/chaos.yaml" > "$evidence/chaos-create.log"
k rollout status deployment/chaos-controller-manager --timeout=120s
k rollout status daemonset/chaos-daemon --timeout=120s
version=$(awk '$1=="github.com/mrchypark/rhiza" {print $2}' "$tmp/src/go.mod")
[ "$version" = v0.37.0 ] || { echo "unverified operator digest for $version" >&2; exit 1; }
chart="$evidence/rhiza-operator"
mkdir -p "$chart/templates" "$chart/crds"
base="https://raw.githubusercontent.com/mrchypark/rhiza/$version/deploy/helm/rhiza-operator"
echo "$base" > "$evidence/chart-source.txt"
for file in Chart.yaml values.yaml README.md templates/rbac.yaml templates/deployment.yaml crds/cluster-crd.yaml crds/crd.yaml; do
  curl -fsSL --retry 2 "$base/$file" -o "$chart/$file"
done
(cd "$chart" && shasum -a 256 ./*.* templates/* crds/*) > "$evidence/chart.sha256"
[ "$(yq -r .appVersion "$chart/Chart.yaml")" = "$version" ]
helm install "$ns" "$chart" --kube-context kiri -n "$ns" --skip-crds --rollback-on-failure --timeout 120s > "$evidence/operator-install.log"
operator_installed=true
helm get manifest "$ns" --kube-context kiri -n "$ns" > "$evidence/operator-manifest.yaml"
k get pods -l app.kubernetes.io/name=rhiza-operator -o json > "$evidence/operator-pods.json"
jq -e --arg image "ghcr.io/mrchypark/rhiza-operator:$version" '
  [.items[].status.containerStatuses[] | select(.name=="operator" and .ready and .image==$image and (.imageID|contains("sha256:")))]
  | select(length==1) | .[0] | {image,imageID}' "$evidence/operator-pods.json" > "$evidence/operator-image.json"
cat <<'EOF' | k create -f -
apiVersion: apps/v1
kind: Deployment
metadata: {name: floci}
spec:
  replicas: 1
  selector: {matchLabels: {app: floci}}
  template:
    metadata: {labels: {app: floci}}
    spec:
      enableServiceLinks: false
      containers:
      - name: floci
        image: floci/floci@sha256:a0fbf944d7f338cc0856f1ef83831ea749ff2be71956eb7a7fce08fc21458e19
        readinessProbe: {tcpSocket: {port: 4566}, periodSeconds: 2}
        ports: [{containerPort: 4566}]
---
apiVersion: v1
kind: Service
metadata: {name: floci}
spec:
  selector: {app: floci}
  ports: [{port: 4566, targetPort: 4566}]
EOF
k rollout status deployment/floci --timeout=120s
forward svc/floci "$tmp/floci-forward" 4566
floci_port=$(port_of "$tmp/floci-forward")
curl -fsS --aws-sigv4 'aws:amz:us-east-1:s3' --user 'compos-test:compos-test-secret' -X PUT "http://127.0.0.1:$floci_port/compos-test" > /dev/null
printf '%s' '{"ApplicationProtocol":"rhiza-managed-request-append-only/v1","InitImage":"ghcr.io/mrchypark/rhiza-operator@sha256:3f24f866052fb7301ac399cae826cc51d518a02bbdbc398a533c6814b5c1a5a6","PeerPort":9000,"EvidenceFormat":"rhiza-managed-request-append-only/v1","EmbeddedRuntime":true,"ProfileSecretName":"compos-runtime","Storage":{"enable_reconfiguration":true,"admin_token":"isolated-test-admin-token","objstore_provider":"s3","objstore_endpoint":"floci:4566","objstore_bucket":"compos-test","objstore_prefix":"compos-test","objstore_region":"us-east-1","objstore_access_key":"compos-test","objstore_secret_key":"compos-test-secret","objstore_insecure":true,"objstore_durability":"'"$durability"'"}}' | k create secret generic compos-runtime --from-file=runtime.json=/dev/stdin
k get secret compos-runtime -o json | jq -e --arg d "$durability" '
  .data["runtime.json"] | @base64d | fromjson
  | select(.EmbeddedRuntime and .Storage.objstore_durability==$d)
  | {InitImage,EmbeddedRuntime,durability:.Storage.objstore_durability}' > "$evidence/runtime-summary.json"
cat <<EOF | k create -f -
apiVersion: rhiza.mrchypark.dev/v1alpha2
kind: RhizaCluster
metadata: {name: compos}
spec:
  logicalID: compos-test
  genesisIntent: Create
  applicationProtocol: rhiza-managed-request-append-only/v1
  runtimeProfileRef: {name: compos-runtime, key: runtime.json}
  replicas: 3
  automaticRecovery: 'OFF'
  deletionPolicy: Orphan
  workload:
    podTemplate:
      spec:
        containers:
        - name: compos
          image: $image
          env:
          - {name: COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA, value: 'true'}
          ports:
          - {name: http, containerPort: 7878, protocol: TCP}
          - {name: peer-quic, containerPort: 9000, protocol: UDP}
          readinessProbe:
            timeoutSeconds: 6
            httpGet: {path: /readyz, port: 7878}
EOF
cluster_uid=$(k get rhizacluster compos -o jsonpath='{.metadata.uid}')
k get rhizacluster compos -o json > "$evidence/cluster.json"
n=0
while [ "$n" -lt 180 ]; do
  k get pods -l "rhiza.mrchypark.dev/cluster-uid=$cluster_uid" -o json > "$tmp/pods.json"
  if jq -e '.items | length == 3 and all(.[]; any(.status.conditions[]?; .type == "Ready" and .status == "True"))' "$tmp/pods.json" >/dev/null; then break; fi
  n=$((n+1)); sleep 2
done
[ "$n" -lt 180 ] || {
  cp "$tmp/pods.json" "$evidence/not-ready.json"
  k logs deployment/rhiza-operator > "$evidence/operator.log" || true
  k get rhizacluster compos -o json > "$evidence/cluster-final.json" || true
  echo 'three Ready voters not observed' >&2; exit 1
}
cp "$tmp/pods.json" "$evidence/pods-before.json"
# Exercise UID-only discovery, not an explicit managed mode override.
jq -e --arg uid "$cluster_uid" '
  [.items[].spec.containers[] | select(.name == "compos") | .env | INDEX(.name)] |
  length == 3 and all(.[];
    .RHIZA_CLUSTER_UID.value == $uid and .RHIZA_APP_MODE == null and
    .COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA.value == "true")
' "$evidence/pods-before.json" >/dev/null
pod1=$(jq -r '.items[0].metadata.name' "$tmp/pods.json")
pod2=$(jq -r '.items[1].metadata.name' "$tmp/pods.json")
pod3=$(jq -r '.items[2].metadata.name' "$tmp/pods.json")
forward "pod/$pod1" "$tmp/p1" 7878
forward "pod/$pod2" "$tmp/p2" 7878
forward "pod/$pod3" "$tmp/p3" 7878
p1=$(port_of "$tmp/p1"); p2=$(port_of "$tmp/p2"); p3=$(port_of "$tmp/p3")
post() { curl -sS --max-time 35 -H 'Content-Type: application/json' -d "$2" -w '\n%{http_code}\n' "http://127.0.0.1:$1$3"; }
body='{"name":"Race","key":"race","idempotency_key":"race"}'
post "$p1" "$body" /api/v1/workspaces > "$evidence/race-a" & a=$!
post "$p2" "$body" /api/v1/workspaces > "$evidence/race-b" & b=$!
wait "$a"; wait "$b"
post "$p3" "$body" /api/v1/workspace-creation-result > "$evidence/race-resolution"
post "$p3" '{"name":"Different","key":"race","idempotency_key":"race"}' /api/v1/workspace-creation-result > "$evidence/race-conflict"
head -1 "$evidence/race-resolution" | jq -e '.status == "committed" and .result.data.id != null' >/dev/null
head -1 "$evidence/race-conflict" | jq -e '.status == "conflict"' >/dev/null
for f in "$evidence/race-a" "$evidence/race-b"; do tail -1 "$f" | grep -Eq '^(200|201|409|503)$'; done
winner=$(head -1 "$evidence/race-resolution" | jq -r '.result.data.id')
for f in "$evidence/race-a" "$evidence/race-b"; do
  if tail -1 "$f" | grep -Eq '^(200|201)$'; then
    head -1 "$f" | jq -e --arg id "$winner" '.data.id == $id' >/dev/null
  fi
done
post "$p1" '{"name":"Intent A","key":"intent-a","idempotency_key":"intent-race"}' /api/v1/workspaces > "$evidence/intent-a" & a=$!
post "$p2" '{"name":"Intent B","key":"intent-b","idempotency_key":"intent-race"}' /api/v1/workspaces > "$evidence/intent-b" & b=$!
wait "$a"; wait "$b"
post "$p3" '{"name":"Intent A","key":"intent-a","idempotency_key":"intent-race"}' /api/v1/workspace-creation-result > "$evidence/intent-resolution-a"
post "$p3" '{"name":"Intent B","key":"intent-b","idempotency_key":"intent-race"}' /api/v1/workspace-creation-result > "$evidence/intent-resolution-b"
status_a=$(head -1 "$evidence/intent-resolution-a" | jq -r '.status')
status_b=$(head -1 "$evidence/intent-resolution-b" | jq -r '.status')
case "$status_a:$status_b" in committed:conflict|conflict:committed) ;; *) echo 'different-intent race unresolved or duplicate' >&2; exit 1 ;; esac
command_body=$(jq -nc --arg w "$winner" '{command_id:"kiri-command-1",idempotency_key:"kiri-command-key",workspace_id:$w,requested_actor:{type:"user",id:"local"},command_type:"object_type.define",target:{aggregate_type:"object_type"},preconditions:[],payload:{key:"kiri_things",singular:"Kiri Thing",plural:"Kiri Things",field_schema:{type:"object"}},causation:{source:"api"}}')
post "$p1" "$command_body" /api/v1/kernel/commands > "$evidence/command-a" & a=$!
post "$p2" "$command_body" /api/v1/kernel/commands > "$evidence/command-b" & b=$!
wait "$a"; wait "$b"
post "$p3" "$command_body" /api/v1/kernel/command-result > "$evidence/command-resolution"
head -1 "$evidence/command-resolution" | jq -e '.status == "committed"' >/dev/null
missing_causation=$(printf '%s' "$command_body" | jq -c 'del(.causation)')
post "$p3" "$missing_causation" /api/v1/kernel/command-result > "$evidence/command-missing-causation"
head -1 "$evidence/command-missing-causation" | jq -e '.status == "unknown"' >/dev/null
partial=$(printf '%s' "$command_body" | jq -c '{workspace_id,idempotency_key}')
post "$p3" "$partial" /api/v1/kernel/command-result > "$evidence/command-partial"
head -1 "$evidence/command-partial" | jq -e '.status == "unknown"' >/dev/null
curl -fsS --max-time 30 "http://127.0.0.1:$p3/api/v1/workspaces/$winner/command-ledger?limit=100" > "$evidence/command-ledger.json"
jq -e '[.data[] | select(.idempotency_key == "kiri-command-key")] | length == 1' "$evidence/command-ledger.json" >/dev/null
echo 'Concurrent same key and read-only conflicting intent observed; response files retained.'

fault() {
  name=$1 pods=$2 fault_mode=$3
  cat <<EOF | k create -f -
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata: {name: $name}
spec:
  action: pod-failure
  mode: $fault_mode
  duration: 120s
  selector:
    namespaces: [$ns]
    pods:
      $ns: [$pods]
EOF
  n=0
  while [ "$n" -lt 30 ]; do
    k get podchaos "$name" -o json > "$evidence/$name.json"
    if jq -e 'any(.status.conditions[]?; .type == "AllInjected" and .status == "True")' "$evidence/$name.json" >/dev/null; then
      paused=true
      for target in $(printf '%s' "$pods" | tr ',' ' '); do
        k get pod "$target" -o json > "$evidence/$name-$target.json"
        if ! jq -e 'any(.status.containerStatuses[]?; .ready == false and (.image | contains("pause")))' "$evidence/$name-$target.json" >/dev/null; then paused=false; fi
      done
      if [ "$paused" = true ]; then return; fi
    fi
    n=$((n+1)); sleep 1
  done
  echo "fault $name not injected" >&2; exit 1
}
fault one "$pod1" one
post "$p2" '{"name":"One Fault","key":"one-fault","idempotency_key":"one-fault"}' /api/v1/workspaces > "$evidence/one-write"
tail -1 "$evidence/one-write" | grep -Eq '^(200|201)$'
k delete podchaos one --wait=true --timeout=90s
k wait --for=condition=Ready "pod/$pod1" --timeout=120s
post "$p1" '{"name":"One Fault","key":"one-fault","idempotency_key":"one-fault"}' /api/v1/workspace-creation-result > "$evidence/one-recovered"
head -1 "$evidence/one-recovered" | jq -e '.status == "committed"' >/dev/null
fault two "$pod1, $pod2" all
post "$p3" '{"name":"Quorum Lost","key":"quorum-lost","idempotency_key":"quorum-lost"}' /api/v1/workspaces > "$evidence/two-write" || true
if tail -1 "$evidence/two-write" | grep -Eq '^2[0-9][0-9]$'; then echo 'write succeeded with two paused voters' >&2; exit 1; fi
head -1 "$evidence/two-write" | jq -e '.error.retryable == false' >/dev/null || { echo 'workspace outage retryability not verified false' >&2; exit 1; }
outage_command=$(printf '%s' "$command_body" | jq -c '.command_id="kiri-quorum-command" | .idempotency_key="kiri-quorum-key" | .payload.key="kiri_quorum"')
post "$p3" "$outage_command" /api/v1/kernel/commands > "$evidence/two-command" || true
if tail -1 "$evidence/two-command" | grep -Eq '^2[0-9][0-9]$'; then echo 'command succeeded with two paused voters' >&2; exit 1; fi
head -1 "$evidence/two-command" | jq -e '.error.retryable == false' >/dev/null || { echo 'command outage retryability not verified false' >&2; exit 1; }
k delete podchaos two --wait=true --timeout=90s
k wait --for=condition=Ready "pod/$pod1" "pod/$pod2" --timeout=120s
post "$p3" '{"name":"After Recovery","key":"after-recovery","idempotency_key":"after-recovery"}' /api/v1/workspaces > "$evidence/after-write"
tail -1 "$evidence/after-write" | grep -Eq '^(200|201)$'
echo 'Completed bounded fault scenarios. Inspect two-write; do not retry its potentially unknown request.'
