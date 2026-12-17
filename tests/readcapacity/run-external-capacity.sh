#!/bin/bash
# One finite matched pair. No performance retries, source rebuilding or AWS calls.
# Usage: bash tests/readcapacity/run-external-capacity.sh BUILD_DIR NEW_REPORT_DIR
set -euo pipefail
build=${1:?verified build directory required}
out=${2:?new report directory required}
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
mkdir -p "$out"
out=$(cd "$out" && pwd)
build=$(cd "$build" && pwd)
for file in one.json two.json pair.json growth.json; do
  if [ -e "$out/$file" ]; then echo "Refusing to overwrite $file" >&2; exit 1; fi
done
d() { docker --context colima-json-capacity "$@"; }
for name in capacity-writer capacity-reader1 capacity-reader2; do
  if d inspect "$name-before-external20261118" >/dev/null 2>&1; then
    echo "Saved original already exists: $name" >&2; exit 1
  fi
done
original_bucket_cpu=$(d inspect --format '{{.HostConfig.NanoCpus}}' json-storage-count-stream-test-objects-1)
if [ "$original_bucket_cpu" != 1000000000 ]; then echo 'Expected original one-CPU bucket' >&2; exit 1; fi
arms=(one two)
live=false
timeout=8m
if [ "${3:-}" = --live-growth ]; then
  : "${GEMINI_API_KEY:?}" "${CAPACITY_SPARK_PREPARATION_TOKEN:?}"
  live=true
  arms+=(growth)
  timeout=19m
  if [ "${READ_SUSTAINED_GROWTH:-}" = 1 ]; then timeout=37m;fi
  export LIVE_RELAY_TOKEN
  LIVE_RELAY_TOKEN=$(openssl rand -hex 24)
  cp "$build/build-receipt.txt" "$out/"
  cat > "$out/image.yaml" <<'YAML'
x-duck: &duck
  LAKE_WAREHOUSE: ${CAPACITY_TENANT:?}
  COLLECTION_COUNT_SUMMARY_WORKER: duckdb
  COLLECTION_MEMBERSHIP_THREADS: "1"
x-reader: &reader
  image: json-storage-reader-capacity:p4-live
  environment:
    <<: *duck
    PLANNER_PROVIDER: llama_cpp
    PLANNER_MODEL: gemini-2.5-flash
    PLANNER_BASE_URL: http://192.168.5.2:19197/v1
    PLANNER_API_KEY: ${LIVE_RELAY_TOKEN:?}
    PLANNER_MAX_OUTPUT_TOKENS: "2048"
services:
  writer:
    image: json-storage-reader-capacity:p4-live
    environment:
      <<: *duck
      COLLECTION_SPARK_PREPARATION_URL: ${CAPACITY_SPARK_PREPARATION_URL:?}
      COLLECTION_SPARK_PREPARATION_TOKEN: ${CAPACITY_SPARK_PREPARATION_TOKEN:?}
  reader1: *reader
  reader2: *reader
YAML
else
  cat > "$out/image.yaml" <<'YAML'
services:
  writer: {image: "json-storage-reader-capacity:external-20261118"}
  reader1: {image: "json-storage-reader-capacity:external-20261118"}
  reader2: {image: "json-storage-reader-capacity:external-20261118"}
YAML
fi
compose() {
  CAPACITY_TENANT=${tenant:-external_cleanup} d compose --env-file /dev/null -p external-capacity \
    -f tests/readcapacity/compose.yaml -f "$out/image.yaml" --profile two "$@"
}
cleanup() {
  set +e
  if [ -n "${watchdog:-}" ]; then kill "$watchdog" 2>/dev/null;fi
  compose down --timeout 10
  d rm -f external-capacity-reader1 external-capacity-reader2 >/dev/null 2>&1
  d update --cpus 1 json-storage-count-stream-test-objects-1
  for name in capacity-writer capacity-reader1 capacity-reader2; do
    if d inspect "$name-before-external20261118" >/dev/null 2>&1; then
      d rename "$name-before-external20261118" "$name"
      d start "$name"
    fi
  done
}
trap cleanup EXIT
for name in capacity-writer capacity-reader1 capacity-reader2; do
  d stop --time 30 "$name"
  d rename "$name" "$name-before-external20261118"
done
d update --cpus 2 json-storage-count-stream-test-objects-1
for arm in "${arms[@]}"; do
  units=2
  if [ "$arm" = one ]; then units=1; fi
  if $live; then
    export READ_LIVE_GROWTH=1
    if [ "$arm" = growth ]; then export READ_LIVE_GROWTH=16; fi
  fi
  tenant="external_capacity_${units}_$(date +%s)"
  export CAPACITY_TENANT="$tenant"
  tag=$units
  if $live; then
    tag=$arm
    mkdir "$out/$arm"
    compose run --rm --no-deps --pull never writer init-local
  fi
  printf '%s\n' "$tenant" > "$out/tenant-$tag.txt"
  if [ "$units" = 1 ]; then services=(writer reader1); else services=(writer reader1 reader2); fi
  compose up -d --pull never --no-build "${services[@]}"
  for ((i=1;i<=units;i++)); do
    name="external-capacity-reader$i"
    d create --name "$name" --network json-storage-count-stream-test_default \
      --cpus 1 --memory 512m --memory-swap 512m \
      --label "com.docker.compose.service=$name" --label com.docker.compose.container-number=1 \
      -e GOMAXPROCS=1 -e 'LAKE_CONTROL_DSN=postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable' \
      --entrypoint sleep json-storage-query-decision:local infinity
    d cp "$build/lake-records.test" "$name:/tmp/external-memory.test"
    d start "$name"
  done
  # One full spill quota per worker plus the same 512-MiB residual disk reserve.
  free_kib=$(d exec external-capacity-reader1 df -Pk /tmp | awk 'END {print $4}')
  needed_kib=$((units*1048576+524288))
  if ((free_kib<needed_kib)); then echo "Unsafe disk reserve: $free_kib < $needed_kib KiB" >&2; exit 1; fi
  for port in 19093 19094; do
    curl --retry 20 --retry-all-errors --retry-delay 1 -fsS "http://localhost:$port/readyz" -o /dev/null
  done
  if [ "$units" = 2 ]; then curl --retry 20 --retry-all-errors --retry-delay 1 -fsS http://localhost:19095/readyz -o /dev/null; fi
  # Confirm the running API bytes match the receipt, not merely an image tag.
  expected_api=$(awk -F= '$1=="api_sha256" {print $2}' "$build/build-receipt.txt")
  expected_child=$(awk -F= '$1=="maintenance_sha256" {print $2}' "$build/build-receipt.txt")
  for name in "${services[@]}"; do
    d exec "capacity-$name" sha256sum /capacity-app >> "$out/api-$tag.sha256"
    actual_api=$(d exec "capacity-$name" sha256sum /capacity-app | awk '{print $1}')
    if [ "$actual_api" != "$expected_api" ]; then echo "Wrong API bytes: $name" >&2; exit 1; fi
    actual_child=$(d exec "capacity-$name" sha256sum /usr/local/bin/lake-compact | awk '{print $1}')
    printf '%s  %s maintenance\n' "$actual_child" "$name" >> "$out/api-$tag.sha256"
    if [ -z "$expected_child" ] || [ "$actual_child" != "$expected_child" ]; then echo "Wrong maintenance bytes: $name" >&2; exit 1; fi
  done
  report="$out/$arm.json"
  if $live; then
    report="$out/$arm/report.json"
    for ((i=1;i<=units;i++)); do
      test "$(d exec "external-capacity-reader$i" sha256sum /tmp/external-memory.test | awk '{print $1}')" = "$(awk -F= '$1=="lake_test_sha256" {print $2}' "$build/build-receipt.txt")"
    done
    (
      while free=$(d exec capacity-reader1 df -Pk /tmp | awk 'END {print $4}'); do
        printf '%s free_kib=%s\n' "$(date -u +%FT%TZ)" "$free"
        if [ "$free" -lt 524288 ]; then
          touch "$out/disk-stop"
          d stop --timeout 0 capacity-writer capacity-reader1 external-capacity-reader1
          if [ "$units" = 2 ];then d stop --timeout 0 capacity-reader2 external-capacity-reader2;fi
          exit 1
        fi
        sleep 5
      done
    ) > "$out/$arm/disk.log" 2>&1 &
    watchdog=$!
  fi
  if READ_EXTERNAL_CAPACITY=1 READ_CAPACITY_READERS="$units" READ_CAPACITY_REPORT="$report" \
      caffeinate -i go test ./tests/readcapacity -run '^TestExternalMemoryCapacityArm$' -count=1 -v -timeout="$timeout" > "$out/$arm.log" 2>&1; then
    echo 0 > "$out/$arm.exit"
  else
    echo "$?" > "$out/$arm.exit"
  fi
  if $live; then
    kill "$watchdog" 2>/dev/null || true
    wait "$watchdog" 2>/dev/null || true
    watchdog=
    test ! -f "$out/disk-stop"
    for name in "${services[@]}"; do
      d exec "capacity-$name" cat /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.swap.current > "$out/$arm/$name-cgroup.txt"
      awk '($1=="oom" || $1=="oom_kill") && $2!=0 {bad=1} END {exit !(NR>=8 && !bad && $1=="0")}' "$out/$arm/$name-cgroup.txt"
    done
    d logs capacity-writer 2>&1 | grep -E 'schema refresh timing|count summary phase|field maintenance phase|phase=field_value_wait_schema |failed;|success=false' > "$out/$arm/phases.log" || true
    test -s "$report"
    if [ "${READ_SUSTAINED_GROWTH:-}" = 1 ]; then
      python3 - "$report" <<'CHECK'
import json, sys
r = json.load(open(sys.argv[1]))
api = r["API"]
if api.get("SetupError") or api.get("LoadError") or len(api.get("Batches") or []) != 72:
    raise SystemExit("Stopped on incomplete setup, independent load or receipt sequence")
if any(b.get("Error") for b in api["Batches"]) or any(q["WrongAnswer"] for q in api["Queries"]):
    raise SystemExit("Stopped on receipt or answer integrity failure")
CHECK
    fi
  fi
  # Preserve postmortem evidence even if a child was killed before its defer ran.
  for ((i=1;i<=units;i++)); do
    name="external-capacity-reader$i"
    d exec "$name" cat /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.swap.current > "$out/postmortem-$tag-$i.txt"
    if awk '$1=="oom" || $1=="oom_kill" {if($2>0) bad=1} END {exit !bad}' "$out/postmortem-$tag-$i.txt"; then
      echo 'Stopping for OOM safety; failed evidence retained' >&2; exit 1
    fi
  done
  compose down --timeout 10
  d rm -f external-capacity-reader1 >/dev/null
  if [ "$units" = 2 ]; then d rm -f external-capacity-reader2 >/dev/null; fi
done
if $live;then
  READ_LIVE_COMPARE="$out" go test ./tests/readcapacity -run '^TestLiveComparison$' -count=1 -v > "$out/comparison.log" 2>&1
  exit
fi
READ_EXTERNAL_CAPACITY_COMPARE=1 READ_EXTERNAL_CAPACITY_DIRECTORY="$out" \
  go test ./tests/readcapacity -run '^TestReportExternalCapacityPair$' -count=1 -v > "$out/comparison.log" 2>&1
