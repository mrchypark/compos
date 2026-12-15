#!/bin/sh
# Execute one command during a bounded PodChaos fault, then verify restoration.
set -eu

if [ "$#" -lt 6 ]; then
  echo "usage: $0 NAMESPACE NAMESPACE_UID POD POD_UID EVIDENCE_DIR COMMAND [ARG...]" >&2
  exit 2
fi
ns=$1 ns_uid=$2 pod=$3 pod_uid=$4 evidence=$5
shift 5
case "$ns" in kiri-rhiza-*) ;; *) echo 'namespace must start with kiri-rhiza-' >&2; exit 2 ;; esac
case "$ns" in *[!a-z0-9-]*|*-) echo 'invalid namespace' >&2; exit 2 ;; esac
case "$pod" in ''|*[!a-z0-9.-]*) echo 'invalid pod name' >&2; exit 2 ;; esac
case "$ns_uid:$pod_uid" in *[!a-f0-9:-]*|:*) echo 'invalid UID' >&2; exit 2 ;; esac
[ -d "$evidence" ] || { echo 'evidence directory must exist' >&2; exit 2; }
k() { kubectl --context kiri --request-timeout=8s -n "$ns" "$@"; }
actual_ns_uid=$(kubectl --context kiri --request-timeout=8s get namespace "$ns" -o jsonpath='{.metadata.uid}')
[ "$actual_ns_uid" = "$ns_uid" ] || { echo 'namespace UID mismatch' >&2; exit 1; }
actual_pod_uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
[ "$actual_pod_uid" = "$pod_uid" ] || { echo 'pod UID mismatch' >&2; exit 1; }
k get pod "$pod" -o json > "$evidence/target-before.json"
jq -e '(.status.containerStatuses | length > 0) and all(.status.containerStatuses[]; .ready == true and ((.image | contains("pause")) | not))' "$evidence/target-before.json" >/dev/null || {
  echo 'target not initially ready or already paused' >&2; exit 1;
}
fault="compos-$(printf '%s' "$pod_uid" | cut -c1-8)"
if k get podchaos "$fault" -o name > /dev/null 2>&1; then
  echo 'fault name already exists; refusing reuse' >&2; exit 1
fi
fault_uid=
create_started=false
cleanup() {
  result=$?
  trap - EXIT HUP INT TERM
  if [ "$create_started" = true ] && [ -z "$fault_uid" ]; then
    echo "CLEANUP UNVERIFIED: creation of $ns/$fault was attempted but its UID is unknown; inspect manually" >&2
    result=1
  elif [ -n "$fault_uid" ]; then
    current=$(k get podchaos "$fault" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    if [ -n "$current" ] && [ "$current" != "$fault_uid" ]; then
      echo 'CLEANUP FAILED: fault UID changed; not deleting' >&2
      result=1
    elif [ -n "$current" ]; then
      k get podchaos "$fault" -o json > "$evidence/$fault-final.json" || result=1
      k delete podchaos "$fault" --wait=true --timeout=90s || result=1
    fi
    if k get podchaos "$fault" -o name >/dev/null 2>&1; then
      echo 'CLEANUP FAILED: PodChaos still present' >&2; result=1
    fi
    # A successful delete alone is not proof the target container recovered.
    if ! k wait --for=condition=Ready "pod/$pod" --timeout=120s; then
      echo 'CLEANUP FAILED: original Pod did not become Ready' >&2; result=1
    fi
    current=$(k get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    if [ "$current" != "$pod_uid" ]; then
      echo 'CLEANUP FAILED: original Pod UID changed or disappeared' >&2; result=1
    fi
    if ! k get pod "$pod" -o json > "$evidence/$fault-restored.json" ||
      ! jq -e '(.status.containerStatuses | length > 0) and all(.status.containerStatuses[]; .ready == true and ((.image | contains("pause")) | not))' "$evidence/$fault-restored.json" >/dev/null; then
      echo 'CLEANUP FAILED: target containers not restored' >&2; result=1
    fi
  fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

create_started=true
cat <<EOF | k create -f - -o json > "$evidence/$fault-created.json"
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: $fault
spec:
  action: pod-failure
  mode: one
  duration: 120s
  selector:
    namespaces: [$ns]
    pods:
      $ns: [$pod]
EOF
fault_uid=$(jq -r '.metadata.uid // empty' "$evidence/$fault-created.json")
[ -n "$fault_uid" ] || { echo 'cannot identify created fault' >&2; exit 1; }
injected=false
attempt=0
while [ "$attempt" -lt 30 ]; do
  attempt=$((attempt + 1))
  k get podchaos "$fault" -o json > "$evidence/$fault-injection.json"
  if jq -e --arg target "$ns/$pod" '
    any(.status.conditions[]?; .type == "AllInjected" and .status == "True") and
    ([.status.experiment.containerRecords[]? | select(.id == $target and .phase == "Injected")] | length == 1)
  ' "$evidence/$fault-injection.json" >/dev/null; then
    injected=true; break
  fi
  sleep 1
done
[ "$injected" = true ] || { echo 'fault injection unverified' >&2; exit 1; }
actual_pod_uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
[ "$actual_pod_uid" = "$pod_uid" ] || { echo 'target Pod UID changed' >&2; exit 1; }
k get pod "$pod" -o json > "$evidence/$fault-target.json"
if ! jq -e 'any(.status.containerStatuses[]?; .ready == false and (.image | contains("pause")))' "$evidence/$fault-target.json" >/dev/null; then
  echo 'fault reported injected but target pause/unready not observed' >&2; exit 1
fi
"$@"
k get podchaos "$fault" -o json > "$evidence/$fault-after-command.json"
jq -e 'any(.status.conditions[]?; .type == "AllInjected" and .status == "True") and .status.experiment.desiredPhase == "Run"' "$evidence/$fault-after-command.json" >/dev/null || {
  echo 'fault expired before command finished; result inconclusive' >&2; exit 1;
}
