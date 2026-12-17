#!/bin/sh
# Offline API build from an explicit source snapshot, never the image's /src.
# Usage: sh tests/readcapacity/build-api.sh OUTPUT_DIRECTORY [GO_CACHE_ARCHIVE]
set -eu
out=${1:?output directory required}
cache=${2:-}
context=${CAPACITY_BUILD_CONTEXT:-colima-json-capacity}
builder=${CAPACITY_BUILD_IMAGE:-json-storage-query-decision:local}
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
mkdir -p "$out"
out=$(CDPATH= cd -- "$out" && pwd)
if [ -e "$out/capacity-app" ] || [ -e "$out/build-receipt.txt" ]; then
  echo 'Refusing to overwrite a retained build.' >&2
  exit 1
fi
scratch=$(mktemp -d)
container=capacity-source-build-$$
cleanup() {
  docker --context "$context" rm -f "$container" >/dev/null 2>&1 || true
  rm -rf "$scratch"
}
trap cleanup EXIT HUP INT TERM
# Do not turn macOS extended attributes into Linux ._* source files.
COPYFILE_DISABLE=1 tar --no-xattrs -C "$root" -cf "$scratch/source.tar" go.mod go.sum cmd internal
source_hash=$(openssl dgst -sha256 "$scratch/source.tar" | awk '{print $NF}')
docker --context "$context" run -d --name "$container" --network none \
  --cpus 2 --memory 4g --tmpfs /build:rw,exec,size=3221225472 \
  --entrypoint sleep "$builder" infinity >/dev/null
docker --context "$context" exec "$container" mkdir /build/source
docker --context "$context" exec -i "$container" tar -xf - -C /build/source < "$scratch/source.tar"
if [ -n "$cache" ]; then
  docker --context "$context" exec -i "$container" tar -xzf - -C /build < "$cache"
fi
# A second independently produced archive proves that paths landed at the build
# root rather than under an existing directory with the same name. Compare each
# source file as well as the file inventory, not just selected changed files.
docker --context "$context" exec "$container" tar -cf - -C /build/source go.mod go.sum cmd internal > "$scratch/copied.tar"
mkdir "$scratch/original" "$scratch/copied"
tar -xf "$scratch/source.tar" -C "$scratch/original"
tar -xf "$scratch/copied.tar" -C "$scratch/copied"
diff -qr "$scratch/original" "$scratch/copied" > "$scratch/source-diff.txt" || {
  cat "$scratch/source-diff.txt" >&2
  exit 1
}
docker --context "$context" exec -w /build/source -e GOPROXY=off \
  -e GOCACHE=/build/cache -e GOTMPDIR=/build "$container" \
  go build -o /tmp/capacity-app ./cmd/json-collections
docker --context "$context" cp "$container:/tmp/capacity-app" "$out/capacity-app"
# Optional bucket-backed host regression, compiled from the same verified tree.
if [ "${CAPACITY_BUILD_HOST_TEST:-0}" = 1 ]; then
  docker --context "$context" exec -w /build/source -e GOPROXY=off \
    -e GOCACHE=/build/cache -e GOTMPDIR=/build "$container" \
    go test -c -o /tmp/prepared-host.test ./internal/collectionhost
  docker --context "$context" cp "$container:/tmp/prepared-host.test" "$out/prepared-host.test"
fi
# Optional same-cut correctness replay; private test access never adds an API flag.
if [ "${CAPACITY_BUILD_LAKE_TEST:-0}" = 1 ]; then
  docker --context "$context" exec -w /build/source -e GOPROXY=off \
    -e GOCACHE=/build/cache -e GOTMPDIR=/build "$container" \
    go test -c -o /tmp/lake-records.test ./internal/lakerecords
  docker --context "$context" cp "$container:/tmp/lake-records.test" "$out/lake-records.test"
fi
# Maintenance is a separate Go module and needs its existing scoped Iceberg
# patch. Build it from this same verified source tree when the candidate changes
# that component; never silently use the builder image's older child binary.
if [ "${CAPACITY_BUILD_MAINTENANCE:-0}" = 1 ]; then
  if [ -n "${CAPACITY_REUSE_MAINTENANCE_BUILD:-}" ]; then
    echo 'Choose a fresh maintenance build or verified reuse, not both.' >&2; exit 1
  fi
  docker --context "$context" exec -w /build/source/internal/lakemaintenance -e GOPROXY=off \
    -e GOCACHE=/build/cache -e GOTMPDIR=/build "$container" \
    go run ./cmd/scoped-module -out /build/scoped-maintenance
  docker --context "$context" exec -w /build/source/internal/lakemaintenance -e GOPROXY=off \
    -e GOCACHE=/build/cache -e GOTMPDIR=/build "$container" \
    go build -modfile /build/scoped-maintenance/go.mod -tags scopedcommit -o /tmp/lake-compact ./cmd/lake-compact
  docker --context "$context" cp "$container:/tmp/lake-compact" "$out/lake-compact"
fi
# Reuse only a receipted child whose complete module source still matches. A
# nearby older binary is not sufficient: missing worker commands can otherwise
# masquerade as derivation backpressure/readiness performance regressions.
if [ -n "${CAPACITY_REUSE_MAINTENANCE_BUILD:-}" ]; then
  reuse=$CAPACITY_REUSE_MAINTENANCE_BUILD
  expected=$(awk -F= '$1=="maintenance_sha256" {print $2}' "$reuse/build-receipt.txt")
  actual=$(openssl dgst -sha256 "$reuse/lake-compact" | awk '{print $NF}')
  if [ -z "$expected" ] || [ "$actual" != "$expected" ]; then
    echo 'Unverified maintenance executable.' >&2; exit 1
  fi
  mkdir "$scratch/maintenance-source"
  tar -xf "$reuse/source.tar" -C "$scratch/maintenance-source" internal/lakemaintenance
  diff -qr "$scratch/original/internal/lakemaintenance" "$scratch/maintenance-source/internal/lakemaintenance"
  cp "$reuse/lake-compact" "$out/lake-compact"
fi
cp "$scratch/source.tar" "$out/source.tar"
binary_hash=$(openssl dgst -sha256 "$out/capacity-app" | awk '{print $NF}')
image=$(docker --context "$context" image inspect "$builder" --format '{{.Id}}')
{
  printf 'source_archive_sha256=%s\napi_sha256=%s\nbuilder_image=%s\n' "$source_hash" "$binary_hash" "$image"
  printf 'source_copy=full_inventory_and_byte_comparison_passed\nbuild_directory=/build/source\ncommand=go build -o /tmp/capacity-app ./cmd/json-collections\n'
  if [ -f "$out/prepared-host.test" ]; then
    printf 'host_test_sha256=%s\n' "$(openssl dgst -sha256 "$out/prepared-host.test" | awk '{print $NF}')"
  fi
  if [ -f "$out/lake-records.test" ]; then
    printf 'lake_test_sha256=%s\n' "$(openssl dgst -sha256 "$out/lake-records.test" | awk '{print $NF}')"
  fi
  if [ -f "$out/lake-compact" ]; then
    printf 'maintenance_sha256=%s\n' "$(openssl dgst -sha256 "$out/lake-compact" | awk '{print $NF}')"
    if [ -n "${CAPACITY_REUSE_MAINTENANCE_BUILD:-}" ]; then
      printf 'maintenance_source=complete_module_byte_comparison_to_receipted_build\n'
    fi
  fi
} > "$out/build-receipt.txt"
cat "$out/build-receipt.txt"
