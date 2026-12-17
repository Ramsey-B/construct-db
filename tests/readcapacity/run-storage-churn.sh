#!/usr/bin/env bash
# Invoked by spark/run-integration.sh after verification of both workers.
set -euo pipefail
out=${1:?}
expected=${2:?}
fixture=tests/readcapacity/compose.yaml
export CAPACITY_TENANT="storage_churn_$(date +%s)_$$"
# Optional paired runs keep the default 16-shard placement constant.
# Always generate a new warehouse and verify actual shards in both logs.
if [ -n "${READ_MATCH_TENANT:-}" ]; then
  CAPACITY_TENANT=$(python3 - "$CAPACITY_TENANT" "$READ_MATCH_TENANT" <<'MATCH'
import hashlib, json, re, sys
seed, previous = sys.argv[1:]
if not re.fullmatch(r"storage_churn_[0-9]+_[0-9]+", previous):
    raise SystemExit("expected a previous churn test tenant")
def placement(name):
    def shard(collection):
        data = json.dumps([name, name, collection], separators=(",", ":")).encode()
        return int.from_bytes(hashlib.sha256(data).digest()[:8], "big") % 16
    return tuple(map(shard, ("items", "owners", "groups")))
target = placement(previous)
for i in range(100000):
    candidate = seed + f"{i:05d}"
    if candidate != previous and placement(candidate) == target:
        print(candidate)
        break
else:
    raise SystemExit("no matching fixture placement")
MATCH
  )
fi
echo "$CAPACITY_TENANT" > "$out/tenant.txt"
d() { docker --context colima-json-capacity "$@"; }
dc() { d compose --env-file /dev/null -p storage-churn -f "$fixture" -f "$out/override.yaml" "$@"; }
cat > "$out/override.yaml" <<'YAML'
services:
  writer:
    image: json-storage-reader-capacity:p4-live
    environment:
      LAKE_WAREHOUSE: ${CAPACITY_TENANT:?}
      COLLECTION_COUNT_SUMMARY_WORKER: duckdb
      COLLECTION_MEMBERSHIP_THREADS: "1"
      COLLECTION_SPARK_PREPARATION_URL: ${CAPACITY_SPARK_PREPARATION_URL:?}
      COLLECTION_SPARK_PREPARATION_TOKEN: ${CAPACITY_SPARK_PREPARATION_TOKEN:?}
YAML
test "$(d inspect capacity-writer -f '{{.State.Running}}')" = true
if d inspect churn-writer >/dev/null 2>&1;then exit 1;fi
test "$(d run --rm --network none --entrypoint sha256sum json-storage-reader-capacity:p4-live /capacity-app |awk '{print $1}')" = "$expected"
go test -c -o "$out/churn.test" ./tests/readcapacity
cleanup(){
  if [ -n "${monitor:-}" ]; then kill "$monitor" 2>/dev/null || true; wait "$monitor" || true;fi
  d logs churn-writer 2>&1 | grep -E "count summary phase|count summary generation failed|field maintenance phase|field-value reclamation operation failed|projection artifact reclamation unresolved|automatic maintenance selection deferred|automatic raw cleanup deferred" >"$out/maintenance.log" || true
  d rm -f churn-writer >/dev/null 2>&1 || true
  d start capacity-writer >/dev/null
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
d stop capacity-writer >/dev/null
dc run --rm --no-deps --pull never writer init-local
dc run -d --no-deps --pull never --name churn-writer -p 127.0.0.1:19093:8080 writer >/dev/null
curl --retry 20 --retry-all-errors --retry-delay 1 -fsS http://127.0.0.1:19093/readyz -o /dev/null
(
 while true;do
   printf '%s ' "$(date +%s)"
   d exec constructdb-spark-integration-driver-1 du -sk /var/constructdb-counts
   sleep 1
 done
) >"$out/scratch-kib.log" &
monitor=$!
READ_STORAGE_CHURN=1 CHURN_LOCAL_DSN="$(awk '/LAKE_CONTROL_DSN:/ {print $2}' "$fixture"|sed 's/@control:5432/@127.0.0.1:15432/')" \
 CHURN_LOCAL_KEY="$(awk '/LAKE_S3_ACCESS_KEY:/ {print $2}' "$fixture")" \
 CHURN_LOCAL_SECRET="$(awk '/LAKE_S3_SECRET_KEY:/ {print $2}' "$fixture")" \
 "$out/churn.test" -test.run '^TestStorageChurn$' -test.v -test.timeout 25m |tee "$out/churn.log"
test -s "$out/scratch-kib.log"
