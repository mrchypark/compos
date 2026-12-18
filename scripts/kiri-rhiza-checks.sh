# shellcheck shell=sh
# Sourced by kiri-rhiza-e2e.sh; requires the isolated run context.
: "${evidence:?}" "${tmp:?}" "${ns:?}" "${root:?}" "${image:?}"
cluster_uid=$(k get rhizacluster compos -o jsonpath='{.metadata.uid}')
k get rhizacluster compos -o json > "$evidence/cluster.json"
n=0
pod_timeouts=0
while [ "$n" -lt 180 ]; do
  if k get pods -l "rhiza.mrchypark.dev/cluster-uid=$cluster_uid" -o json > "$tmp/pods.next" 2>"$tmp/pods.err"; then
    cat "$tmp/pods.err" >&2
    jq -e '(.items | type) == "array"' "$tmp/pods.next" >/dev/null || exit 1
    mv "$tmp/pods.next" "$tmp/pods.json"
    pod_timeouts=0
  else
    pod_rc=$?
    cat "$tmp/pods.err" >> "$evidence/pods-get-errors.log"
    cat "$tmp/pods.err" >&2
    if [ "$pod_timeouts" -ge 3 ] || ! grep -Eiq 'TLS handshake timeout|http2:.*(timeout|timed out|deadline exceeded|connection lost)' "$tmp/pods.err"; then
      exit "$pod_rc"
    fi
    pod_timeouts=$((pod_timeouts+1))
    n=$((n+1)); sleep 2
    continue
  fi
  if jq -e '.items | length == 3 and all(.[]; any(.status.conditions[]?; .type == "Ready" and .status == "True"))' "$tmp/pods.json" >/dev/null; then break; fi
  n=$((n+1)); sleep 2
done
[ "$n" -lt 180 ] || {
  if [ -f "$tmp/pods.json" ]; then cp "$tmp/pods.json" "$evidence/not-ready.json"; fi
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
forward "pod/$pod1" "$tmp/p1" 8080
forward "pod/$pod2" "$tmp/p2" 8080
forward "pod/$pod3" "$tmp/p3" 8080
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
