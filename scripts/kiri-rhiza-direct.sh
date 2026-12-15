# shellcheck shell=sh
# Sourced by kiri-rhiza-e2e.sh direct after creating a fresh namespace.
# Only a new Local=true history; never restore or convert nonlocal voters.
: "${ns:?}" "${durability:?}" "${pids?}" "${tmp:?}" "${image:?}" "${evidence:?}"
k run gateway --restart=Never --image=versity/versitygw@sha256:64d410b6b0926a2ed38d4a8ab370ef2b66fb0563f9fa6ef06402b8708a302f49 --env=ROOT_ACCESS_KEY=compos-test --env=ROOT_SECRET_KEY=compos-test-secret -- posix /tmp
k wait --for=condition=Ready pod/gateway --timeout=60s || { k logs gateway; exit 1; }
k expose pod gateway --port=7070
forward pod/gateway "$tmp/gateway" 7070
bucket="http://127.0.0.1:$(port_of "$tmp/gateway")/compos-test"
s3() { curl -fsS --max-time 15 --aws-sigv4 aws:amz:us-east-1:s3 --user compos-test:compos-test-secret "$@"; }
s3 --retry 5 --retry-all-errors --retry-delay 1 -X PUT "$bucket"
body='{"name":"Direct","key":"direct","idempotency_key":"direct"}'
for phase in original restored; do
  cat <<YAML | k create -f -
apiVersion: v1
kind: Pod
metadata: {name: $phase}
spec:
  restartPolicy: Never
  securityContext: {fsGroup: 65532}
  volumes: [{name: local, emptyDir: {}}]
  containers:
  - name: compos
    image: $image
    imagePullPolicy: Never
    volumeMounts: [{name: local, mountPath: /data}]
    env:
    - {name: RHIZA_APP_MODE, value: direct}
    - {name: RHIZA_CLUSTER_ID, value: compos-test}
    - {name: RHIZA_NODE_ID, value: node-1}
    - {name: RHIZA_LOCAL, value: "true"}
    - {name: RHIZA_DATA_DIR, value: /data/node}
    - {name: RHIZA_OBJSTORE_PROVIDER, value: s3}
    - {name: RHIZA_OBJSTORE_ENDPOINT, value: 'gateway:7070'}
    - {name: RHIZA_OBJSTORE_BUCKET, value: compos-test}
    - {name: RHIZA_OBJSTORE_PREFIX, value: direct}
    - {name: RHIZA_OBJSTORE_REGION, value: us-east-1}
    - {name: RHIZA_OBJSTORE_ACCESS_KEY, value: compos-test}
    - {name: RHIZA_OBJSTORE_SECRET_KEY, value: compos-test-secret}
    - {name: RHIZA_OBJSTORE_INSECURE, value: 'true'}
    - {name: RHIZA_OBJSTORE_DURABILITY, value: $durability}
    readinessProbe:
      periodSeconds: 2
      timeoutSeconds: 5
      httpGet: {path: /readyz, port: 7878}
YAML
  k wait --for=condition=Ready "pod/$phase" --timeout=120s || { k logs "$phase"; exit 1; }
  k get pod "$phase" -o json > "$evidence/$phase.json"
  forward "pod/$phase" "$tmp/$phase" 7878
  api="http://127.0.0.1:$(port_of "$tmp/$phase")/api/v1"
  post_direct() { curl -fsS --max-time 35 -H 'Content-Type: application/json' -d "$body" "$api/$1"; }
  if [ "$phase" = original ]; then
    post_direct workspaces > "$evidence/ack"
    id=$(jq -er '.data.id | select(length>0)' "$evidence/ack")
    if [ "$durability" = before-ack ]; then
      s3 "$bucket?list-type=2" > "$evidence/objects-at-ack.xml"
      grep -q '<Key>direct' "$evidence/objects-at-ack.xml"
    fi
  fi
  post_direct workspace-creation-result > "$evidence/$phase-result"
  jq -e --arg id "$id" '.status=="committed" and .result.data.id==$id' "$evidence/$phase-result"
  # Keep shutdown logs and the terminal container status before GC.
  kubectl --context kiri -n "$ns" logs -f "$phase" > "$evidence/$phase.log" &
  log_pid=$!; pids="$pids $log_pid"
  kubectl --context kiri -n "$ns" get pod "$phase" -w \
    -o 'jsonpath={.metadata.uid}{" "}{.status.containerStatuses[0].state.terminated}{"\n"}' > "$evidence/$phase-watch" &
  watch_pid=$!; pids="$pids $watch_pid"
  n=0
  until [ -s "$evidence/$phase-watch" ]; do
    kill -0 "$watch_pid" && [ "$n" -lt 10 ] || exit 1
    n=$((n+1)); sleep 1
  done
  k delete pod "$phase" --wait=true --timeout=60s
  remaining=$(k get pod "$phase" --ignore-not-found -o name)
  [ -z "$remaining" ] || exit 1
  wait "$log_pid"
  uid=$(jq -er '.metadata.uid' "$evidence/$phase.json")
  n=0
  until grep -q "^$uid {.*}$" "$evidence/$phase-watch"; do
    [ "$n" -lt 10 ] || exit 1
    n=$((n+1)); sleep 1
  done
  kill "$watch_pid" 2>/dev/null || true
  wait "$watch_pid" 2>/dev/null || true
  pids=${pids%" $log_pid $watch_pid"}
  grep "^$uid {.*}$" "$evidence/$phase-watch" | tail -1 | cut -d ' ' -f 2- > "$evidence/$phase-exit.json"
  jq -e '.exitCode==0 and .reason=="Completed"' "$evidence/$phase-exit.json"
  if [ "$phase" = original ]; then
    s3 "$bucket?list-type=2" > "$evidence/objects-after-close.xml"
    grep -q '<Key>direct' "$evidence/objects-after-close.xml"
  fi
done
jq -e -s '.[0].metadata.uid != .[1].metadata.uid' "$evidence/original.json" "$evidence/restored.json"
echo "Direct recovery verified: $id"
