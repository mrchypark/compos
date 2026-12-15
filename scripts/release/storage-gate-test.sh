#!/bin/sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
mkdir "$tmp/bin" "$tmp/results"
cat > "$tmp/bin/go" <<'EOF'
#!/bin/sh
echo 'go: downloading example.test/dependency' >&2
case "$*" in
  *'-run ^(TestDirectRhizaAppAsyncRestore|TestReleaseSingleNodeArchiveRecovery|TestReleaseSingleNodeReplay|TestReleaseSingleNodeCrashRecovery)$') ;;
  *) exit 2 ;;
esac
for name in TestDirectRhizaAppAsyncRestore TestReleaseSingleNodeArchiveRecovery TestReleaseSingleNodeReplay TestReleaseSingleNodeCrashRecovery; do
  printf '{"Action":"pass","Test":"%s"}\n' "$name"
  for provider in filesystem s3 gcs azure; do
    [ "${MISSING:-}" != "$name/$provider" ] || continue
    [ "${CASE:-}" != missing ] || [ "$name/$provider" != TestReleaseSingleNodeReplay/gcs ] || continue
    action=pass
    if [ "${CASE:-}" = async_skip ] && [ "$name/$provider" = TestDirectRhizaAppAsyncRestore/s3 ]; then action=skip; fi
    if [ "${CASE:-}" = async_fail ] && [ "$name/$provider" = TestDirectRhizaAppAsyncRestore/gcs ]; then action=fail; fi
    if [ "${CASE:-}" = skipped ] && [ "$name/$provider" = TestReleaseSingleNodeCrashRecovery/azure ]; then action=skip; fi
    if [ "${CASE:-}" = result_failed ] && [ "$name/$provider" = TestReleaseSingleNodeCrashRecovery/azure ]; then action=fail; fi
    printf '{"Action":"%s","Test":"%s/%s"}\n' "$action" "$name" "$provider"
  done
done
[ "${CASE:-}" != failed ]
EOF
chmod +x "$tmp/bin/go"
PATH="$tmp/bin:$PATH"; export PATH
cd "$root"
CASE=pass sh scripts/release/storage-gate.sh "$tmp/results" >/dev/null 2>&1
CASE=pass sh scripts/release/storage-gate.sh "$tmp/results" recovery >/dev/null 2>&1
grep -qx 'go: downloading example.test/dependency' "$tmp/results/storage-stderr.log"
grep -qx 'TestDirectRhizaAppAsyncRestore/azure=passed' "$tmp/results/storage-coverage.env"
for test in TestDirectRhizaAppAsyncRestore TestReleaseSingleNodeArchiveRecovery TestReleaseSingleNodeReplay TestReleaseSingleNodeCrashRecovery; do
  for provider in filesystem s3 gcs azure; do
    for mode in full recovery; do
      if MISSING="$test/$provider" sh scripts/release/storage-gate.sh "$tmp/results" "$mode" >/dev/null 2>&1; then
        echo "$mode gate accepted missing $test/$provider" >&2
        exit 1
      fi
    done
  done
done
for scenario in missing skipped failed result_failed async_skip async_fail; do
  if CASE=$scenario sh scripts/release/storage-gate.sh "$tmp/results" >/dev/null 2>&1; then
    echo "storage gate accepted $scenario evidence" >&2
    exit 1
  fi
  if [ "$scenario" = result_failed ]; then
    grep -qx 'TestReleaseSingleNodeArchiveRecovery/s3=passed' "$tmp/results/storage-coverage.env"
    grep -qx 'TestReleaseSingleNodeCrashRecovery/azure=blocked' "$tmp/results/storage-coverage.env"
  fi
done
