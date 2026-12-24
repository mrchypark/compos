#!/bin/sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
mode=${1:-managed}
durability=${2:-async}
readonly mode durability
usage() { echo "usage: $0 direct [async|before-ack] | managed [async]" >&2; exit 2; }
[ "$#" -le 2 ] || usage
case "$mode" in managed|direct) ;; *) usage;; esac
case "$durability" in async|before-ack) ;; *) usage;; esac
COMPOS_TEST_RECOVERY=${COMPOS_TEST_RECOVERY:-A}
case "$COMPOS_TEST_RECOVERY" in
  A|B)
    if [ "$mode" = managed ]; then
      [ "${COMPOS_TEST_CHAOS:-0}" = 0 ] || { echo 'COMPOS_TEST_RECOVERY=A/B cannot be combined with COMPOS_TEST_CHAOS' >&2; exit 2; }
    fi
    ;;
  OFF) echo 'manual OFF cutover was removed in Rhiza v0.48.7; use COMPOS_TEST_RECOVERY=A or B' >&2; exit 2 ;;
  *) echo 'COMPOS_TEST_RECOVERY must be A or B' >&2; exit 2 ;;
esac
export COMPOS_TEST_RECOVERY
needs_chaos_mesh=false
if [ "$mode" = managed ]; then
  needs_chaos_mesh=true
fi
readonly needs_chaos_mesh
for cmd in kubectl helm yq jq curl docker go shasum tar; do command -v "$cmd" >/dev/null || { echo "missing $cmd" >&2; exit 1; }; done
context=kiri
export DOCKER_CONTEXT=kiri
if [ "$mode" = managed ]; then [ "$durability" = async ] || usage; fi
run_id=$(date -u +%m%d%H%M%S)-$$
ns="kiri-rhiza-$run_id"
image="compos-kiri-$run_id:run"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/compos-kiri.XXXXXX")
evidence=$(mktemp -d "${TMPDIR:-/tmp}/compos-kiri-evidence.XXXXXX")
echo "evidence=$evidence namespace=$ns mode=$mode durability=$durability recovery=$COMPOS_TEST_RECOVERY chaos=${COMPOS_TEST_CHAOS:-0}" | tee "$evidence/run.txt"
ns_uid='' image_created=false image_imported=false
node_id='' network_id='' pids=''
k() { kubectl --context "$context" --request-timeout=150s -n "$ns" "$@"; }
cleanup() {
  rc=$?
  trap - EXIT INT TERM HUP
  for pid in $pids; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done
  if [ -n "${node_id:-}" ]; then
    if [ "$rc" != 0 ]; then
      if [ "$COMPOS_TEST_RECOVERY" != OFF ]; then
        for kind in networkchaos podnetworkchaos; do
          k --request-timeout=8s get "$kind.chaos-mesh.org" -o json > "$evidence/$kind-final.json" 2> "$evidence/$kind-final.err" || true
        done
        k --request-timeout=8s logs daemonset/chaos-daemon --tail=200 > "$evidence/chaos-daemon.log" 2>&1 || true
        k --request-timeout=8s logs deployment/chaos-controller-manager --tail=120 > "$evidence/chaos-controller.log" 2>&1 || true
      fi
      k get events --sort-by=.lastTimestamp > "$evidence/events" || true
      k get rhizaclusters -o json > "$evidence/final.json" || true
      k logs deployment/rhiza-operator --tail=80 > "$evidence/operator.log" || true
    fi
    docker rm -fv "$node_id" || rc=1
    [ -z "$(docker ps -aq --filter "id=$node_id")" ] || rc=1
  fi
  if [ -n "${network_id:-}" ]; then docker network rm "$network_id" || rc=1; fi
  if [ -n "$ns_uid" ]; then
    current=$(kubectl --context "$context" get namespace "$ns" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    if [ "$current" != "$ns_uid" ]; then echo 'CLEANUP: namespace UID mismatch; refusing deletion' >&2; rc=1
    else
      kubectl --context "$context" delete namespace "$ns" --wait=true --timeout=120s || rc=1
      remaining=$(kubectl --context "$context" get namespace "$ns" --ignore-not-found -o name) || rc=1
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
(cd "$tmp/src" && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -tags=s3,gcs,azure -trimpath -ldflags="-s -w" -o "$tmp/compos" ./cmd/server)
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

forward() {
  target=$1 file=$2 port=$3
  kubectl --context "$context" -n "$ns" port-forward --address 127.0.0.1 "$target" "0:$port" > "$file" 2>&1 &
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
if [ "$mode" = managed ]; then . "$root/scripts/kiri-rhiza-guard.sh"; exit 0; fi
docker save "$image" | docker exec -i kiri-k8s ctr -n k8s.io images import - > "$evidence/import.log"
image_imported=true
kubectl --context kiri create namespace "$ns" -o json > "$evidence/namespace.json"
ns_uid=$(jq -r .metadata.uid "$evidence/namespace.json")
if [ "$mode" = direct ]; then . "$root/scripts/kiri-rhiza-direct.sh"; exit 0; fi
