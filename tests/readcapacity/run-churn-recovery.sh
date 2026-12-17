#!/usr/bin/env bash
# Resume automatic maintenance on a stopped local 72-burst fixture.
# Preserve the original paced result and use the local preparation profile.
set -euo pipefail
out=${1:?churn output directory}
build=${2:?verified build directory}
fixture=tests/readcapacity/compose.yaml
CAPACITY_TENANT=$(cat "$out/tenant.txt")
[[ "$CAPACITY_TENANT" =~ ^storage_churn_[0-9]+_[0-9]+$ ]]
export CAPACITY_TENANT
grep -q '"Round":72,' "$out/churn.log"
d() { docker --context colima-json-capacity "$@"; }
test "$(d inspect capacity-writer -f '{{.State.Running}}')" = true
for name in churn-writer churn-recovery; do
  if d inspect "$name" >/dev/null 2>&1; then exit 1; fi
done
image=json-storage-reader-capacity:p4-live
for pair in api:/capacity-app maintenance:/usr/local/bin/lake-compact; do
  expected=$(awk -F= -v key="${pair%:*}_sha256" '$1==key {print $2}' "$build/build-receipt.txt")
  test -n "$expected"
  test "$(d run --rm --network none --entrypoint sha256sum "$image" "${pair#*:}" |awk '{print $1}')" = "$expected"
done
dest="$out/recovery-$(date +%s)"
mkdir "$dest"
cp "$build/build-receipt.txt" "$dest/"
go test -c -o "$dest/replay.test" ./tests/readcapacity
cat > "$dest/override.yaml" <<'YAML'
services:
  writer:
    image: json-storage-reader-capacity:p4-live
    environment:
      LAKE_WAREHOUSE: ${CAPACITY_TENANT:?}
      COLLECTION_COUNT_SUMMARY_WORKER: duckdb
      COLLECTION_MEMBERSHIP_THREADS: "1"
YAML
cleanup() {
  d logs churn-recovery 2>&1 |grep -E 'field maintenance phase|field-value reclamation operation failed' > "$dest/maintenance.log" || true
  d rm -f churn-recovery >/dev/null 2>&1 || true
  d start capacity-writer >/dev/null
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
d stop capacity-writer >/dev/null
d compose --env-file /dev/null -p storage-churn -f "$fixture" -f "$dest/override.yaml" \
  run -d --no-deps --pull never --name churn-recovery -p 127.0.0.1:19093:8080 writer >/dev/null
curl --retry 20 --retry-all-errors --retry-delay 1 -fsS http://127.0.0.1:19093/readyz -o /dev/null
READ_CHURN_RECOVERY=1 CHURN_LOCAL_DSN="$(awk '/LAKE_CONTROL_DSN:/ {print $2}' "$fixture"|sed 's/@control:5432/@127.0.0.1:15432/')" \
  "$dest/replay.test" -test.run '^TestChurnReclaimRecovery$' -test.v -test.timeout 5m |tee "$dest/replay.log"
