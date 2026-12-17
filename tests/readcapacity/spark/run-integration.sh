#!/usr/bin/env bash
# Start an isolated private driver and run the unchanged fresh mutation gate.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
evidence=${1:?usage: run-integration.sh NEW_REPORT_DIR VERIFIED_BUILD_DIR [--lifecycle LAKECONTRACT_TEST | --live-growth | --storage-churn]}
build=${2:?verified API and maintenance build directory required}
if [ "$#" = 3 ] && [ "$3" = --live-growth ]; then
    : "${GEMINI_API_KEY:?configured Gemini test key required}"
    test -s "$build/lake-records.test"
elif [ "$#" = 3 ] && [ "$3" = --storage-churn ]; then
    test -s "$build/build-receipt.txt"
elif [ "$#" != 2 ]; then
    test "$#" = 4 && test "$3" = --lifecycle && test -s "$4" || exit 2
    : "${LAKE_TEST_CONTROL_DSN:?local control DSN required}" "${LAKE_TEST_S3_ACCESS_KEY:?local test key required}" "${LAKE_TEST_S3_SECRET_KEY:?local test secret required}"
fi
mkdir "$evidence"
evidence=$(cd "$evidence" && pwd)
export CAPACITY_SPARK_PREPARATION_TOKEN
CAPACITY_SPARK_PREPARATION_TOKEN=$(openssl rand -hex 24)
export CAPACITY_SPARK_PREPARATION_URL=http://constructdb-spark-preparation:8095
project=constructdb-spark-integration
d() { docker --context colima-json-capacity "$@"; }
dc() { d compose --env-file /dev/null -p "$project" -f "$here/compose.yaml" -f "$here/compose.integration.yaml" --profile two "$@"; }
test -z "$(dc ps --all --quiet)"
oracle=
cleanup() {
    if [ -n "$oracle" ]; then d rm -f "$oracle" >/dev/null 2>&1 || true; fi
    dc logs --no-color > "$evidence/spark.log" 2>&1 || true
    for service in spark-master driver worker1 worker2; do
        local container
        container=$(dc ps --quiet "$service")
        if [ -n "$container" ]; then
            d exec "$container" cat /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.swap.current > "$evidence/$service-cgroup.txt" || true
        fi
    done
    dc down --volumes --timeout 10 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
dc up --detach --no-build
driver=$(dc ps --quiet driver)
for attempt in $(seq 1 60); do
    workers=$(d exec "$driver" curl -fsS --max-time 3 http://spark-master:8080/json/ 2>/dev/null |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null || true)
    status=$(d exec "$driver" curl -sS --max-time 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:8095/prepare 2>/dev/null || true)
    if [ "$workers" = 2 ] && [ "$status" = 401 ]; then break; fi
    sleep 1
done
test "$workers" = 2 && test "$status" = 401
for service in worker1 worker2; do
   d exec "$(dc ps --quiet "$service")" sha256sum /usr/local/bin/json-collections >> "$evidence/worker-builds.sha256"
done
expected=$(awk -F= '$1=="api_sha256" {print $2}' "$build/build-receipt.txt")
awk -v expected="$expected" '$1!=expected{bad=1} END{exit (NR!=2 || bad)}' "$evidence/worker-builds.sha256"
if [ "$#" = 4 ]; then
    # The small publication oracle runs separately from the fresh API gate.
    oracle=$(d run -d --network json-storage-count-stream-test_default --cpus 2 --memory 3g --memory-swap 3g \
        --entrypoint sleep constructdb-spark-projection:local infinity)
    d cp "$4" "$oracle:/tmp/lakecontract.test"
    d cp "$build/lake-compact" "$oracle:/tmp/lake-compact"
    run_oracle() {
        d exec \
        -e LAKE_INTEGRATION=1 -e LAKE_TEST_CONTROL_DSN -e LAKE_TEST_S3_ACCESS_KEY -e LAKE_TEST_S3_SECRET_KEY \
        -e LAKE_TEST_BUCKET_ORIGIN=http://objects:9000 -e LAKE_TEST_BUCKET=trino-application \
        -e LAKE_TEST_CATALOG_ORIGIN=http://catalog:8181 -e LAKE_MAINTENANCE_BINARY=/tmp/lake-compact \
        -e LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions -e LAKE_SPARK_TEST_URL="$CAPACITY_SPARK_PREPARATION_URL" \
        -e COLLECTION_SPARK_PREPARATION_TOKEN="$CAPACITY_SPARK_PREPARATION_TOKEN" -e GOMAXPROCS=2 \
        "$oracle" /tmp/lakecontract.test \
        -test.run "^$1$" -test.v -test.timeout=6m
    }
    run_oracle TestLakeSparkCountPublisher > "$evidence/lifecycle.log" 2>&1 &
    count_pid=$!
    run_oracle TestLakeProjectionFilesReuseAndReclamation > "$evidence/typed.log" 2>&1
    wait "$count_pid"
    grep -q SPARK_EXACT_COVERAGE "$evidence/typed.log"
    d logs "$driver" 2>&1 | awk '
        /^COUNT_BATCH_START/ {active=1}
        /^COUNT_BATCH_OK/ {active=0}
        /^PROJECTION_BATCH_OK/ && active {overlap++}
        END {exit !overlap}'
    grep -q COUNT_PUBLISHER_EXACT "$evidence/lifecycle.log"
    modes=$(d logs "$driver" 2>&1 | awk '/^COUNT_BATCH_OK /{print $2}' | paste -sd ' ' -)
    # The intervening delta must be local to the changed ranges.
    grep -q RANGES_EXACT "$evidence/lifecycle.log"
    grep -q RECOVERY_EXACT "$evidence/lifecycle.log"
    grep -q CONFLICT_EXACT "$evidence/lifecycle.log"
    grep -q RANGE_RETENTION_EXACT "$evidence/lifecycle.log"
    grep -q SPLIT_RECOVERY_EXACT "$evidence/lifecycle.log"
    # Initial, skipped generation, missing checkpoint and split native heads.
    test "$modes" = 'mode=full mode=full mode=full mode=full'
    exit
fi
cd "$root"
if [ "${3:-}" = --storage-churn ]; then
    caffeinate -i bash tests/readcapacity/run-storage-churn.sh "$evidence" "$expected"
    exit
fi
if [ "${3:-}" = --live-growth ]; then
    caffeinate -i bash tests/readcapacity/run-external-capacity.sh "$build" "$evidence/api" --live-growth
    exit
fi
caffeinate -i bash tests/readcapacity/run-large-mutation.sh "$evidence/api" "$build" duckdb
