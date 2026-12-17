#!/bin/bash
# Run the frozen API stage after the receipted seed. Supply a verified host
# build as the second argument to create a fresh seed first. The optional
# third argument selects the count publisher for a fresh seed.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
mkdir -p "${1:?evidence directory required}"
out=$(cd "$1" && pwd)
build=${2:-}
oracle_build=${CAPACITY_LARGE_MUTATION_ORACLE_BUILD:-$build}
: "${oracle_build:?set CAPACITY_LARGE_MUTATION_ORACLE_BUILD to the verified host test build for a resumed run}"
test -s "$oracle_build/prepared-host.test"
test -s "$oracle_build/build-receipt.txt"
test ! -e "$out/api.log"
if [ -n "$build" ]; then
  test "${CAPACITY_LARGE_MUTATION_RETAINED_BURST_ZERO:-0}" != 1
  test -z "${CAPACITY_LARGE_MUTATION_RETAINED_BURSTS:-}"
  test "${CAPACITY_LARGE_MUTATION_COUNTS_PENDING:-0}" != 1
  test ! -e "$out/tenant.txt"
  test ! -e "$out/seed.log"
  profile=${3:-trino}
  [[ "$profile" == trino || "$profile" == duckdb ]]
  printf '%s\n' "$profile" > "$out/count-profile.txt"
  cp "$build/build-receipt.txt" "$out/build-receipt.txt"
  printf 'large_mutation_%s\n' "$(date +%s)" > "$out/tenant.txt"
else
  test "$#" -eq 1
  rg -q '^--- PASS: TestLargeMutationSeedAccounting' "$out/seed.log"
  profile=trino
  if [ -f "$out/count-profile.txt" ]; then profile=$(cat "$out/count-profile.txt"); fi
fi
export CAPACITY_TENANT=$(cat "$out/tenant.txt")
[[ "$CAPACITY_TENANT" =~ ^large_mutation_[0-9]+$ ]]
case "$profile" in
  duckdb)
    warehouse=$CAPACITY_TENANT
    image=json-storage-reader-capacity:large-mutation-duckdb
    threads=1
    ;;
  trino)
    warehouse=trino_application
    image=json-storage-reader-capacity:external-20261118
    threads=2
    ;;
  *) exit 1 ;;
esac
export CAPACITY_LARGE_MUTATION_WAREHOUSE="$warehouse"
trace_limit=${CAPACITY_LARGE_MUTATION_TRACE_LIMIT:-0}
[[ "$trace_limit" =~ ^(0|[1-9][0-9]{0,2}|1000)$ ]]
d() { docker --context colima-json-capacity "$@"; }
d image inspect --format '{{.Id}}' "$image" > "$out/image-id.txt"
spark_writer_env=
if [ -n "${CAPACITY_SPARK_PREPARATION_URL:-}" ]; then
  : "${CAPACITY_SPARK_PREPARATION_TOKEN:?set the Spark preparation token}"
  spark_writer_env=$(cat <<'YAML'
      COLLECTION_SPARK_PREPARATION_URL: ${CAPACITY_SPARK_PREPARATION_URL:?}
      COLLECTION_SPARK_PREPARATION_TOKEN: ${CAPACITY_SPARK_PREPARATION_TOKEN:?}
YAML
)
fi
cat > "$out/api-image.yaml" <<YAML
services:
  writer:
    image: "$image"
    environment:
      <<: &profile
        LAKE_WAREHOUSE: "$warehouse"
        COLLECTION_COUNT_SUMMARY_WORKER: "$profile"
        COLLECTION_MEMBERSHIP_THREADS: "$threads"
      COLLECTION_QUERY_TRACE_LIMIT: "$trace_limit"
$spark_writer_env
  reader1:
    image: "$image"
    environment:
      <<: *profile
      COLLECTION_QUERY_TRACE_LIMIT: "$trace_limit"
YAML
compose() {
  d compose --env-file /dev/null -p large-mutation -f tests/readcapacity/compose.yaml -f "$out/api-image.yaml" "$@"
}
watchdog=
oracle=
cleanup() {
  if [ -n "$watchdog" ]; then kill "$watchdog" 2>/dev/null || true; wait "$watchdog" 2>/dev/null || true; fi
  if [ -n "$oracle" ]; then d rm -f "$oracle" >/dev/null 2>&1 || true; fi
  if [ -n "$build" ]; then d rm -f large-mutation-seed >/dev/null 2>&1 || true; fi
  compose down --timeout 10 || true
  d update --cpus 1 json-storage-count-stream-test-objects-1 || true
  for name in capacity-writer capacity-reader1 capacity-reader2; do
    if d inspect "$name-before-large-mutation" >/dev/null 2>&1; then
      d rename "$name-before-large-mutation" "$name"
    fi
    d start "$name" || true
  done
}
for name in capacity-writer capacity-reader1 capacity-reader2; do
  if d inspect "$name-before-large-mutation" >/dev/null 2>&1; then
    echo "Original API container already saved: $name" >&2
    exit 1
  fi
done
trap cleanup EXIT
for name in capacity-writer capacity-reader1 capacity-reader2; do
  d stop --timeout 30 "$name"
  d rename "$name" "$name-before-large-mutation"
done
d update --cpus 2 json-storage-count-stream-test-objects-1
verify_binary() {
  local container=$1 key=$2 path=$3 expected actual
  expected=$(awk -F= -v key="$key" '$1==key {print $2}' "$out/build-receipt.txt")
  actual=$(d exec "$container" sha256sum "$path" | awk '{print $1}')
  test -n "$expected"
  test "$actual" = "$expected"
  printf '%s %s %s\n' "$actual" "$container" "$path"
}
cgroup_evidence() {
  d exec "$1" cat /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.swap.current > "$2"
  awk '($1=="oom" || $1=="oom_kill") && $2!=0 {failed=1} END {exit !(NR>=8 && !failed && $1=="0")}' "$2"
}
monitor_disk() {
  local probe=$1 free
  shift
  while free=$(d exec "$probe" df -Pk /tmp | awk 'END {print $4}'); do
    printf '%s free_kib=%s\n' "$(date -u +%FT%TZ)" "$free"
    if [ "$free" -lt 524288 ]; then
      echo 'Disk safety floor breached'
      d stop --timeout 0 "$@"
      exit 1
    fi
    sleep 5
  done
}
if [ -n "$build" ]; then
  compose run -d --no-deps --pull never --name large-mutation-seed -e GOMAXPROCS=3 --entrypoint sleep writer infinity
  d update --cpus 3 --memory 4g --memory-swap 4g large-mutation-seed
  free=$(d exec large-mutation-seed df -Pk /tmp | awk 'END {print $4}')
  test "$free" -gt 2411724
  d cp "$build/prepared-host.test" large-mutation-seed:/tmp/prepared-host.test
  verify_binary large-mutation-seed host_test_sha256 /tmp/prepared-host.test > "$out/seed-binaries.sha256"
  verify_binary large-mutation-seed maintenance_sha256 /usr/local/bin/lake-compact >> "$out/seed-binaries.sha256"
  monitor_disk large-mutation-seed large-mutation-seed > "$out/seed-disk.log" 2>&1 &
  watchdog=$!
  seed_status=0
  READ_LARGE_MUTATION_SEED=1 caffeinate -i go test ./tests/readcapacity -run '^TestLargeMutationSeedAccounting$' -count=1 -v -timeout=17m > "$out/seed.log" 2>&1 || seed_status=$?
  cgroup_evidence large-mutation-seed "$out/seed-cgroup.txt" || seed_status=1
  kill "$watchdog" 2>/dev/null || true
  wait "$watchdog" 2>/dev/null || true
  watchdog=
  d rm -f large-mutation-seed
  test "$seed_status" = 0
fi
compose up -d --pull never --no-build writer reader1
for name in capacity-writer capacity-reader1; do
  verify_binary "$name" api_sha256 /capacity-app >> "$out/api-binaries.sha256"
  verify_binary "$name" maintenance_sha256 /usr/local/bin/lake-compact >> "$out/api-binaries.sha256"
done
oracle=$(compose run -d --no-deps --pull never --name large-mutation-oracle --entrypoint sleep reader1 infinity)
d cp "$oracle_build/prepared-host.test" "$oracle:/tmp/prepared-host.test"
expected=$(awk -F= '$1=="host_test_sha256" {print $2}' "$oracle_build/build-receipt.txt")
actual=$(d exec "$oracle" sha256sum /tmp/prepared-host.test | awk '{print $1}')
test -n "$expected"
test "$expected" = "$actual"
printf '%s %s\n' "$actual" /tmp/prepared-host.test > "$out/oracle-binary.sha256"
monitor_disk capacity-reader1 capacity-writer capacity-reader1 > "$out/disk.log" 2>&1 &
watchdog=$!
status=0
READ_LARGE_MUTATION=1 caffeinate -i go test ./tests/readcapacity -run '^TestLargeCollectionMutation$' -count=1 -v -timeout=19m > "$out/api.log" 2>&1 || status=$?
d logs capacity-writer > "$out/publisher.log" 2>&1
d logs capacity-reader1 > "$out/reader.log" 2>&1
for name in capacity-writer capacity-reader1; do
  cgroup_evidence "$name" "$out/$name-cgroup.txt" || status=1
done
printf '%s\n' "$status" > "$out/api.exit"
exit "$status"
