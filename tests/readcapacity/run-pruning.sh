#!/usr/bin/env bash
# Requires the local live-growth stack, its matching image and completed report directory.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
dir=$(cd "${1:?completed live-growth api directory}" && pwd)
out=${2:?new output directory}
mkdir "$out"
out=$(cd "$out" && pwd)
cd "$root"
d() { docker --context colima-json-capacity "$@"; }
image=json-storage-reader-capacity:p4-live
test -s "$dir/comparison.json"
test -s "$dir/tenant-two.txt"
test -s "$dir/tenant-growth.txt"
d image inspect "$image" --format '{{.Id}}' > "$out/image.txt"
d run --rm --network none --entrypoint sha256sum "$image" /capacity-app > "$out/reader.sha256"
for arm in two growth;do
  grep -Fxq "$(cat "$out/reader.sha256")" "$dir/api-$arm.sha256"
done
for svc in capacity-reader1 capacity-reader2 capacity-writer;do
  test "$(d inspect "$svc" -f '{{.State.Running}}')" = true
done
if d inspect pruning-reader >/dev/null 2>&1;then echo 'pruning-reader already exists' >&2; exit 1; fi
go test -c -o "$out/pruning.test" ./tests/readcapacity
cleanup(){
  d rm -f pruning-reader >/dev/null 2>&1 || true
  d start capacity-reader1 capacity-reader2 capacity-writer >/dev/null
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
d stop capacity-writer capacity-reader1 capacity-reader2 >/dev/null
export READ_PRUNING_ROOT="$dir"
fixture=tests/lakecontract/compose.lake-services.yaml
printf 'services:\n  reader1: {image: "%s"}\n' "$image" > "$out/reader.yaml"
for pair in 1 2 3;do
  for arm in two growth;do
    export CAPACITY_TENANT
    CAPACITY_TENANT=$(cat "$dir/tenant-$arm.txt")
    [[ "$CAPACITY_TENANT" =~ ^external_capacity_2_[0-9]+$ ]]
    d compose --env-file /dev/null -p pruning -f tests/readcapacity/compose.yaml -f "$out/reader.yaml" \
      run -d --no-deps --pull never --name pruning-reader -p 127.0.0.1:19094:8080 \
      -e LAKE_WAREHOUSE="$CAPACITY_TENANT" -e COLLECTION_COUNT_SUMMARY_WORKER=duckdb \
      -e COLLECTION_MEMBERSHIP_THREADS=1 --entrypoint /capacity-app reader1 >/dev/null
    curl --retry 20 --retry-all-errors --retry-delay 1 -fsS http://127.0.0.1:19094/readyz -o /dev/null
    PRUNE_LOCAL_USER="$(awk '/MINIO_ROOT_USER:/ {print $2}' "$fixture")" \
      PRUNE_LOCAL_PASSWORD="$(awk '/MINIO_ROOT_PASSWORD:/ {print $2}' "$fixture")" \
      READ_PRUNING_ARM="$arm" READ_PRUNING_OUTPUT="$out/$arm-$pair.json" \
      "$out/pruning.test" -test.run '^TestIsolatedPruning$' -test.v -test.timeout 2m |tee "$out/$arm-$pair.log"
    d rm -f pruning-reader >/dev/null
  done
done
READ_PRUNING_COMPARE="$out" "$out/pruning.test" -test.run '^TestPruningComparison$' -test.v
