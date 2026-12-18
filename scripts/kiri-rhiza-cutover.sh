# shellcheck shell=sh
# Sourced by kiri-rhiza-e2e.sh; requires the isolated run context.
: "${evidence:?}" "${tmp:?}" "${ns:?}" "${root:?}" "${image:?}"
: "${operator:?}" "${writer:?}" "${cluster_uid:?}" "${pod1:?}" "${p2:?}" "${p3:?}" "${body:?}" "${winner:?}" "${pod2:?}" "${command_body:?}" "${p1:?}"
# No retry of an ambiguous mutation. Disposable Async history only.
recovery_mode=${COMPOS_TEST_RECOVERY:-OFF}
case "$recovery_mode" in
  OFF) ;;
  A|B) : "${pod3:?}"; [ "${COMPOS_TEST_CHAOS:-0}" = 0 ] || exit 2 ;;
  *) exit 2 ;;
esac
k get pods -o json |
  jq -e --arg op "$operator" '[.items[] | select(any(.spec.containers[]; .image==$op)) | .status.containerStatuses[] | select(.ready) | {image,imageID}] | select(length==1)' > "$evidence/operator-image.json"
jq -e --arg op "$operator" --arg w "$writer" '
 all(.items[]; any(.spec.initContainers[]; .image==$op) and
 (.spec.containers|length==1) and .spec.containers[0].image==$w and
 any(.spec.containers[0].env[]; .name=="RHIZA_GENERATION_GUARD" and .value=="async-guard-v1"))' "$evidence/pods-before.json" >/dev/null
NS="$ns" SOURCE_UID="$cluster_uid" yq '
 .metadata.namespace=strenv(NS) |
 .spec.selector."rhiza.mrchypark.dev/cluster-uid"=strenv(SOURCE_UID)
' "$root/deploy/rhiza-managed/service.example.yaml" > "$evidence/source-service.yaml"
k create -f "$evidence/source-service.yaml"
service_uid=$(k get svc compos-http -o jsonpath='{.metadata.uid}')
[ -n "$service_uid" ]
# Manual OFF does not arm the automatic A/B policy. Exercise the real probe.
probe="http://127.0.0.1:$p2/recovery/probe?nonce=$(openssl rand -hex 32)"
test "$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "$probe")" = 403
jq -r '"Authorization: Bearer " + .Storage.admin_token' "$tmp/runtime.json" |
  curl -fsS --max-time 15 -H @- "$probe" > "$tmp/probe.json"
if [ "${COMPOS_TEST_CHAOS:-0}" = 1 ]; then
fault one "$pod1" one
post "$p2" '{"name":"One Fault","key":"one-fault","idempotency_key":"one-fault"}' /api/v1/workspaces > "$evidence/one-write"
tail -1 "$evidence/one-write" | grep -Eq '^(200|201)$'
k delete podchaos one --wait=true --timeout=90s
k wait --for=condition=Ready "pod/$pod1" --timeout=120s
forward "pod/$pod1" "$tmp/rejoined" 8080
p1=$(port_of "$tmp/rejoined")
post "$p1" '{"name":"One Fault","key":"one-fault","idempotency_key":"one-fault"}' /api/v1/workspace-creation-result > "$evidence/one-recovered"
head -1 "$evidence/one-recovered" | jq -e '.status=="committed"' >/dev/null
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
forward "pod/$pod1" "$tmp/back1" 8080
forward "pod/$pod2" "$tmp/back2" 8080
p1=$(port_of "$tmp/back1"); p2=$(port_of "$tmp/back2")
fi
k get rhizacluster compos -o json | jq -e --arg uid "$cluster_uid" --arg mode "$recovery_mode" '.metadata.uid==$uid and .spec.automaticRecovery==$mode' >/dev/null
k get svc compos-http -o json | jq -e --arg id "$service_uid" --arg uid "$cluster_uid" '.metadata.uid==$id and .spec.selector["rhiza.mrchypark.dev/cluster-uid"]==$uid' >/dev/null
# Read-only retries only; never repeat a write after a timeout.
guard_read() {
  attempts=0
  until k get "$@" -o json > "$tmp/observed"; do
    attempts=$((attempts+1)); [ "$attempts" -lt 8 ] || return 1
    sleep 4
  done
  cat "$tmp/observed"
}
if [ "$recovery_mode" = OFF ]; then
  # Allow async publication to settle; elapsed time is not proof of publication.
  sleep 60
  k annotate svc compos-http "rhiza.mrchypark.dev/recover-source-uid=$cluster_uid"
else
  . "$root/scripts/kiri-rhiza-auto.sh"
fi
n=0
while :; do
  guard_read svc compos-http > "$evidence/service.json"
  target_uid=$(jq -er --arg id "$service_uid" 'select(.metadata.uid==$id and .spec.selector["rhiza.mrchypark.dev/generation"]=="0") | .spec.selector["rhiza.mrchypark.dev/cluster-uid"] | strings | select(length>0)' "$evidence/service.json")
  [ "$target_uid" = "$cluster_uid" ] || break
  n=$((n+1)); [ "$n" -lt 150 ] || exit 1; sleep 2
done
jq -e --arg uid "$cluster_uid" --arg mode "$recovery_mode" '
 .metadata.annotations | .["rhiza.mrchypark.dev/recovery-source"]==$uid and
 ($mode=="OFF" or (has("rhiza.mrchypark.dev/recover-source-uid")|not))' "$evidence/service.json" >/dev/null
guard_read rhizaclusters > "$evidence/generations.json"
jq -e --arg uid "$cluster_uid" --arg target "$target_uid" --arg svc "$service_uid" --arg mode "$recovery_mode" '
 .items[] | select(.metadata.uid==$uid and .spec.automaticRecovery==$mode) | .status.authority.transition |
 select((if $mode=="OFF" then .manual==true else (.manual==false or (has("manual")|not)) end)
        and .guardVersion=="async-guard-v1" and .durability=="async" and
        .acceptedUnpublishedTailLoss==true and .targetClusterUID==$target and .serviceUID==$svc)
' "$evidence/generations.json" > "$evidence/transition.json"
jq -e --arg uid "$target_uid" '.items[] | select(.metadata.uid==$uid and .spec.automaticRecovery=="OFF") |
 .status.authority | .generation==0 and .binding!=null and .transition==null' "$evidence/generations.json" >/dev/null
guard_read pods -l "rhiza.mrchypark.dev/cluster-uid=$target_uid" > "$evidence/target.json"
jq -e --arg w "$writer" '.items|length==3 and all(.[]; .spec.containers[0].image==$w and any(.status.conditions[]; .type=="Ready" and .status=="True"))' "$evidence/target.json" >/dev/null
if [ "$recovery_mode" != OFF ]; then
  jq -e --arg target "$target_uid" '.status.authority.transition.targetClusterUID==$target' "$evidence/decision.json" >/dev/null
  # A Service port-forward alone does not prove EndpointSlice convergence.
  deadline=$(($(date +%s)+90))
  while :; do
    auto_read endpoints endpointslices -l kubernetes.io/service-name=compos-http
    if jq -e --arg id "$service_uid" --slurpfile pods "$evidence/target.json" '
      all(.items[]; any(.metadata.ownerReferences[]?; .kind=="Service" and .uid==$id)) and
      ([.items[].endpoints[]?] | all(.[]; .conditions.ready==true and .targetRef.kind=="Pod") and
        (map(.targetRef.uid)|unique)==([$pods[0].items[].metadata.uid]|sort))' "$evidence/endpoints.json" >/dev/null; then
      break
    fi
    [ "$(date +%s)" -lt "$deadline" ] || { echo 'Service endpoints did not converge' >&2; exit 1; }
    sleep 2
  done
fi
forward svc/compos-http "$tmp/restored" 8080
restored=$(port_of "$tmp/restored")
restore_deadline=$(($(date +%s) + 30))
restore_attempt=0
while :; do
  remaining=$((restore_deadline - $(date +%s)))
  [ "$remaining" -gt 0 ] || break
  restore_attempt=$((restore_attempt + 1))
  response="$evidence/restored-$restore_attempt"
  # This POST only looks up the original result. Bound curl by the remaining budget.
  curl -sS --max-time "$remaining" -H 'Content-Type: application/json' -d "$body" \
    -w '\n%{http_code}\n' "http://127.0.0.1:$restored/api/v1/workspace-creation-result" > "$response" || exit 1
  cp "$response" "$evidence/restored"
  [ "$(tail -1 "$response")" = 200 ] || break
  head -1 "$response" | jq -e '.status=="unknown" and .result==null' >/dev/null || break
  [ "$((restore_deadline - $(date +%s)))" -gt 2 ] || break
  sleep 2
done
head -1 "$evidence/restored" | jq -r '.status' > "$evidence/restored-status"
test "$(tail -1 "$evidence/restored")" = 200
head -1 "$evidence/restored" | jq -e --arg id "$winner" '
  .status=="committed" and .result.data.id==$id' >/dev/null
post "$restored" '{"name":"New","key":"new","idempotency_key":"new"}' /api/v1/workspaces > "$evidence/new-write"
tail -1 "$evidence/new-write" | grep -Eq '^(200|201)$'
guard_read pods -l "rhiza.mrchypark.dev/cluster-uid=$cluster_uid" > "$evidence/old-pods.json"
jq -e -s 'map([.items[].metadata.uid] | sort) | .[0]==.[1]' "$evidence/pods-before.json" "$evidence/old-pods.json" >/dev/null
if [ "$recovery_mode" != OFF ]; then
  # Confirm that fencing did not depend on restarting the old processes.
  jq -es 'map([.items[] | [.metadata.uid, .status.containerStatuses[0].containerID,
    .status.containerStatuses[0].restartCount]] | sort) | .[0]==.[1]' \
    "$evidence/pods-before.json" "$evidence/old-pods.json" >/dev/null
  # Never infer fencing from a broken pre-partition tunnel or wait for stale readiness.
  forward "pod/$pod1" "$tmp/stale1" 8080
  forward "pod/$pod2" "$tmp/stale2" 8080
  forward "pod/$pod3" "$tmp/stale3" 8080
  p1=$(port_of "$tmp/stale1"); p2=$(port_of "$tmp/stale2"); p3=$(port_of "$tmp/stale3")
fi
for old in "$p1" "$p2" "$p3"; do
  post "$old" "{\"name\":\"Stale\",\"key\":\"old-$old\",\"idempotency_key\":\"old-$old\"}" /api/v1/workspaces > "$evidence/stale-write-$old"
  post "$old" "$body" /api/v1/workspace-creation-result > "$evidence/stale-read-$old"
  tail -1 "$evidence/stale-write-$old" | grep -Eq '^(500|503)$'
  head -1 "$evidence/stale-write-$old" | jq -e '
    .error.retryable==false and (.error.message | contains("archive is sealed for recovery"))' >/dev/null
  test "$(tail -1 "$evidence/stale-read-$old")" = 503
  head -1 "$evidence/stale-read-$old" | jq -e '.status=="unknown" and .result==null' >/dev/null
done
echo "GuardOnly cutover verified ($recovery_mode): $cluster_uid -> $target_uid"
