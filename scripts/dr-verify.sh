#!/bin/sh
# Run from the Compos root. Never inherit app credentials or service endpoints.
set -eu
for tool in go jq curl lsof; do command -v "$tool" >/dev/null; done
work=$(mktemp -d)
pid=
cleanup() {
  rc=$?
  trap - EXIT
  if [ -n "$pid" ]; then
    kill -KILL "$pid" 2>/dev/null || :
    wait "$pid" 2>/dev/null || :
  fi
  if [ "$rc" != 0 ]; then
    cat "$work"/*.log >&2 || :
  fi
  rm -rf "$work"
  test ! -e "$work"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
go build -tags=s3,gcs,azure -o "$work/server" ./cmd/server
mkdir "$work/archive"
start() {
  test ! -e "$work/node"
  env -i PATH="$PATH" HOME="$work" DATA_DIR="$work/node" ARCHIVE_DIR="$work/archive" \
    sh -ec '
      set -a
      . ./deploy/rhiza-dr/direct.env
      test "$RHIZA_APP_MODE:$RHIZA_LOCAL:$RHIZA_OBJSTORE_DURABILITY" = direct:true:async
      exec "$1" -bind 127.0.0.1:0
    ' sh "$work/server" >"$work/$1.log" 2>&1 &
  pid=$!
  tries=0
  while kill -0 "$pid" && [ "$tries" -lt 60 ]; do
    addr=$(lsof -nP -a -p "$pid" -iTCP -sTCP:LISTEN -Fn 2>/dev/null | sed -n 's/^n127\.0\.0\.1:/127.0.0.1:/p' | head -1)
    if [ -n "$addr" ] && curl -qfs --noproxy '*' --max-time 3 "http://$addr/readyz" >/dev/null; then
      grep -q 'topology=standalone/rhiza' "$work/$1.log"
      return
    fi
    tries=$((tries+1))
    sleep 1
  done
  return 1
}
request() {
  curl -qfsS --noproxy '*' --max-time 30 -H 'Content-Type: application/json' \
    -d '{"name":"Archive","key":"archive","idempotency_key":"dr-check"}' \
    "http://$addr/api/v1/$1" >"$work/response"
}
check_ledger() {
  request workspace-creation-result
  jq -e --arg id "$id" '.status=="committed" and .result.data.id==$id' "$work/response" >/dev/null
}
stop_server() {
  kill -TERM "$pid"
  wait "$pid"
  pid=
}
start original
request workspaces
id=$(jq -er '.data.id | select(type=="string" and length>0)' "$work/response")
check_ledger
stop_server
find "$work/archive" -type f -size +0c -print | grep -q .
mv "$work/node" "$work/offline"
start restored
# Never replay creation: a new write could mask a missing archive entry.
check_ledger
stop_server
echo "PASS direct async: committed workspace $id verified by read-only ledger lookup after clean shutdown and absent-root restore"
