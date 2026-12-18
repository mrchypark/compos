# shellcheck shell=sh
# Sourced only by the disposable managed cutover. Keep the parent's cleanup trap.
: "${recovery_mode:?}" "${ns:?}" "${operator:?}" "${cluster_uid:?}" "${service_uid:?}" "${tmp:?}" "${evidence:?}"
case "$recovery_mode" in A|B) ;; *) exit 2 ;; esac
# Retry only GET transport failures. Keep the previous observation on failure.
auto_read() {
  observation=$1
  shift
  for attempt in 1 2 3; do
    if k get "$@" --request-timeout=10s -o json > "$tmp/auto-observed"; then
      mv "$tmp/auto-observed" "$evidence/$observation.json"
      return
    fi
    [ "$attempt" -lt 3 ] || return 1
    sleep 1
  done
}
jq -e '.GuardOnly.Policy.failureGraceSeconds==8 and .GuardOnly.Policy.allowDataLoss==true
  and .GuardOnly.Version=="async-guard-v1" and .Storage.objstore_durability=="async"' "$tmp/runtime.json" >/dev/null

auto_service() {
  auto_read auto-service svc compos-http
  jq -e --arg id "$service_uid" --arg uid "$cluster_uid" '
    .metadata.uid==$id and .metadata.deletionTimestamp==null and
    ((.metadata.annotations // {})|has("rhiza.mrchypark.dev/recover-source-uid")|not) and
    .spec.selector["rhiza.mrchypark.dev/generation"]=="0" and
    .spec.selector["rhiza.mrchypark.dev/cluster-uid"]==$uid' "$evidence/auto-service.json" >/dev/null
}

# No inherited suspicion or transition. Do not synthesize the operator stamp.
deadline=$(($(date +%s)+180))
while :; do
  auto_service
  if jq -e '.metadata.annotations |
    (.["rhiza.mrchypark.dev/embedded-guard-armed"]|strings|test("^[0-9a-f]{64}$")) and
    .["rhiza.mrchypark.dev/quorum-lost-since"]==null' "$evidence/auto-service.json" >/dev/null; then
    cp "$evidence/auto-service.json" "$evidence/armed.json"
    break
  fi
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'operator did not arm cleanly' >&2; exit 1; }
  sleep 2
done
guard_read pods > "$evidence/auto-before.json"
op_pod=$(jq -er --arg op "$operator" '[.items[] | select(any(.spec.containers[]; .image==$op)
  and .metadata.deletionTimestamp==null and any(.status.conditions[]?; .type=="Ready" and .status=="True"))]
  | select(length==1) | .[0].metadata.name' "$evidence/auto-before.json")
voters=$(jq -ce --arg uid "$cluster_uid" --slurpfile before "$evidence/pods-before.json" '
  [.items[]|select(.metadata.labels["rhiza.mrchypark.dev/cluster-uid"]==$uid)] |
  select(length==3 and all(.[]; .metadata.deletionTimestamp==null and any(.status.conditions[]?; .type=="Ready" and .status=="True"))
    and (map(.metadata.uid)|sort)==([$before[0].items[].metadata.uid]|sort)) | map(.metadata.name)' "$evidence/auto-before.json")
guard_read rhizacluster compos > "$evidence/auto-source.json"
jq -e --arg uid "$cluster_uid" --arg mode "$recovery_mode" '
  .metadata.uid==$uid and .spec.automaticRecovery==$mode and .status.authority.transition==null' "$evidence/auto-source.json" >/dev/null
jq -n --arg ns "$ns" --arg op "$op_pod" --argjson voters "$voters" '
  def exact($names): {namespaces:[$ns],pods:{($ns):$names}};
  {apiVersion:"chaos-mesh.org/v1alpha1",kind:"NetworkChaos",
   metadata:{namespace:$ns,generateName:"compos-guard-"},
   spec:{action:"partition",direction:"both",duration:"120s",mode:"all",
     selector:exact([$op]),target:{mode:"all",selector:exact($voters)}}}' > "$evidence/partition.json"

# Only delete the experiment returned by this create. Preserve diagnostics before rollback.
(
  set -eu
  # shellcheck disable=SC2329 # invoked by EXIT
  rollback_partition() {
    rc=$?
    trap - EXIT HUP INT TERM
    if [ "$rc" != 0 ]; then
      echo "automatic recovery failed: $stage (see $evidence)" >&2
      for resource in rhizaclusters services endpointslices pods events networkchaos; do
        k get "$resource" --request-timeout=5s -o json > "$evidence/blocked-$resource.json" || :
      done
      k logs deployment/rhiza-operator --tail=150 --request-timeout=5s > "$evidence/blocked-operator.log" 2>&1 || :
    fi
    if [ -n "$fault_name" ]; then
      auto_read partition-final networkchaos "$fault_name" &&
        jq -e --arg uid "$fault_uid" '.metadata.uid==$uid' "$evidence/partition-final.json" >/dev/null &&
        k delete networkchaos "$fault_name" --wait=true --timeout=90s &&
        k get networkchaos "$fault_name" --ignore-not-found -o name > "$tmp/remaining" &&
        [ ! -s "$tmp/remaining" ] || { echo 'NetworkChaos cleanup unverified' >&2; rc=1; }
    fi
    exit "$rc"
  }
  fault_name='' fault_uid='' stage=create
  trap rollback_partition EXIT
  trap 'exit 1' HUP INT TERM
  k create -f "$evidence/partition.json" -o json > "$evidence/partition-created.json"
  fault_uid=$(jq -er '.metadata.uid|strings|select(length>0)' "$evidence/partition-created.json")
  fault_name=$(jq -er '.metadata.name|strings|select(length>0)' "$evidence/partition-created.json")
  partition_status() {
    auto_read partition-current networkchaos "$fault_name"
    jq -e --arg uid "$fault_uid" --slurpfile manifest "$evidence/partition.json" '
      .metadata.uid==$uid and .metadata.deletionTimestamp==null and
      (.spec|contains($manifest[0].spec)) and
      .spec.selector.pods==$manifest[0].spec.selector.pods and
      .spec.target.selector.pods==$manifest[0].spec.target.selector.pods' "$evidence/partition-current.json" >/dev/null
  }
  injected() {
    jq -e '.status.experiment.desiredPhase=="Run" and
      any(.status.conditions[]?; .type=="AllInjected" and .status=="True")' "$evidence/partition-current.json" >/dev/null
  }
  stage=injection
  deadline=$(($(date +%s)+120))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    partition_status
    if ! injected; then
      [ "$stage" = injection ] || { echo 'partition ended before reservation' >&2; exit 1; }
      sleep 1; continue
    fi
    if [ "$stage" = injection ]; then
      cp "$evidence/partition-current.json" "$evidence/partition-injected.json"
      stage=suspicion
    fi
    if [ "$stage" = suspicion ]; then auto_service; fi
    if [ "$stage" = suspicion ] && jq -e --arg uid "$cluster_uid" '.metadata.annotations |
      .["rhiza.mrchypark.dev/recovery-source"]==$uid and
      (.["rhiza.mrchypark.dev/quorum-lost-since"]|strings|length>0)' "$evidence/auto-service.json" >/dev/null; then
      cp "$evidence/auto-service.json" "$evidence/suspect.json"
      stage=reservation
    fi
    auto_read decision rhizacluster compos
    if jq -e '.status.authority.transition!=null' "$evidence/decision.json" >/dev/null; then
      [ "$stage" = reservation ]
      jq -e --arg uid "$cluster_uid" --arg svc "$service_uid" --arg mode "$recovery_mode" '
        select(.metadata.uid==$uid and .spec.automaticRecovery==$mode) | .status.authority.transition |
        .serviceUID==$svc and (.manual==false or (has("manual")|not)) and
        (.targetClusterUID|strings|length>0) and .targetClusterUID!=$uid' "$evidence/decision.json" >/dev/null
      partition_status
      injected
      cp "$evidence/partition-current.json" "$evidence/partition-decision.json"
      auto_read decision-service svc compos-http
      jq -e --arg id "$service_uid" '.metadata.uid==$id and
        (.metadata.annotations|has("rhiza.mrchypark.dev/recover-source-uid")|not)' "$evidence/decision-service.json" >/dev/null
      stage=reconnection
      break
    fi
    sleep 1
  done
  [ "$stage" = reconnection ]
  # Observe automatic expiry and actual recovery, not just a successful DELETE.
  deadline=$(($(date +%s)+150))
  while :; do
    partition_status
    if jq -e '.status.experiment.desiredPhase=="Stop" and
      any(.status.conditions[]?; .type=="AllRecovered" and .status=="True")' "$evidence/partition-current.json" >/dev/null; then
      cp "$evidence/partition-current.json" "$evidence/partition-recovered.json"
      break
    fi
    [ "$(date +%s)" -lt "$deadline" ] || exit 1
    sleep 2
  done
)
