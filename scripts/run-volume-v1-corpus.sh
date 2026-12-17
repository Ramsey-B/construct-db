#!/bin/bash
# Finite qualification driver for ROADMAP P4.V/V1. It stages, deeply verifies,
# directly registers and then reclaims one collection plan at a time. The
# retained volume-world corpus and the published Iceberg tables are never
# removed by this script.
set -euo pipefail

root_dir=$(cd "$(dirname "$0")/.." && pwd)
dataset=${VOLUME_V1_DATASET:-"$root_dir/.local/volume-world/vg-5fda3341b2060b65"}
work_root=${VOLUME_V1_WORK_ROOT:-"$root_dir/.local/bulk-stage/v1-corpus"}
results=${VOLUME_V1_RESULTS:-"$root_dir/.local/volume-v1-results"}
image=${VOLUME_V1_IMAGE:-json-storage-collections:local}
network=${VOLUME_V1_NETWORK:-json-storage-lake-preflight_default}
operator=${VOLUME_V1_OPERATOR:-json-storage-volume-v1-operator}
stager=${VOLUME_V1_STAGER:-json-storage-volume-v1-stager}
warehouse=${VOLUME_V1_WAREHOUSE:-collections_volume_v1}
tenant=${VOLUME_V1_TENANT:-volume-v1-5fda3341}
token=${VOLUME_V1_TOKEN:-volume-v1-local-qualification-token}
workers=${VOLUME_V1_WORKERS:-4}
partitions=${VOLUME_V1_PARTITIONS:-256}
partition_mib=${VOLUME_V1_PARTITION_MIB:-256}
control_dsn=${VOLUME_V1_CONTROL_DSN:-postgres://lake:lake-local-test@postgres:5432/lake?sslmode=disable}
catalog_url=${VOLUME_V1_CATALOG_URL:-http://catalog:8181}
lake_bucket=${VOLUME_V1_BUCKET:-lake-preflight}
s3_endpoint=${VOLUME_V1_S3_ENDPOINT:-http://minio:9000}
s3_region=${VOLUME_V1_S3_REGION:-us-east-1}
s3_flavor=${VOLUME_V1_S3_FLAVOR:-minio}
if [ "$s3_flavor" = aws ]; then
  s3_access_key=${VOLUME_V1_S3_ACCESS_KEY-}
  s3_secret_key=${VOLUME_V1_S3_SECRET_KEY-}
else
  s3_access_key=${VOLUME_V1_S3_ACCESS_KEY:-lake-local}
  s3_secret_key=${VOLUME_V1_S3_SECRET_KEY:-lake-local-test-password}
fi
bulk_memory_mib=${VOLUME_V1_BULK_MEMORY_MIB:-512}
bulk_temp_mib=${VOLUME_V1_BULK_TEMP_MIB:-2048}
stage_verify=${VOLUME_V1_STAGE_VERIFY:-true}

manifest="$dataset/manifest.json"
test -f "$manifest"
mkdir -p "$work_root" "$results/bin"

stage_mode=host
if command -v go >/dev/null 2>&1; then
  go build -o "$results/bin/volume-stage" "$root_dir/cmd/volume-stage"
else
  stage_mode=container
  docker rm -f "$stager" >/dev/null 2>&1 || true
  docker run -d --name "$stager" --entrypoint sleep \
    --cpus "${VOLUME_V1_STAGER_CPUS:-$workers}" --memory "${VOLUME_V1_STAGER_MEMORY:-24g}" \
    -v "$root_dir:/work:ro" -v "$dataset:/dataset:ro" \
    -v "$work_root:/plans" -v "$results:/results" \
    "$image" infinity >/dev/null
  docker exec "$stager" sh -c \
    'cd /work && GOPROXY=off go build -o /results/bin/volume-stage ./cmd/volume-stage'
fi

run_stage() {
  local source=$1
  local output=$2
  if [ "$stage_mode" = host ]; then
    "$results/bin/volume-stage" \
      --dataset "$dataset" --source "$source" --all-shards \
      --output "$output" --tenant "$tenant" --collection "$source" \
      --workers "$workers" --partitions "$partitions" \
      --partition-mib "$partition_mib" --batch-rows 8192 \
      --verify="$stage_verify"
  else
    docker exec "$stager" /results/bin/volume-stage \
      --dataset /dataset --source "$source" --all-shards \
      --output "/plans/$source" --tenant "$tenant" --collection "$source" \
      --workers "$workers" --partitions "$partitions" \
      --partition-mib "$partition_mib" --batch-rows 8192 \
      --verify="$stage_verify"
  fi
}

common_env=(
  -e "COLLECTION_API_TOKEN=$token"
  -e "COLLECTION_API_TENANT=$tenant"
  -e 'COLLECTION_BACKGROUND_WORKERS=none'
  -e "LAKE_CONTROL_DSN=$control_dsn"
  -e "LAKE_CATALOG_URL=$catalog_url"
  -e "LAKE_WAREHOUSE=$warehouse"
  -e "LAKE_BUCKET=$lake_bucket"
  -e "LAKE_S3_ENDPOINT=$s3_endpoint"
  -e "LAKE_S3_REGION=$s3_region"
  -e "LAKE_S3_FLAVOR=$s3_flavor"
  -e "LAKE_S3_ACCESS_KEY=$s3_access_key"
  -e "LAKE_S3_SECRET_KEY=$s3_secret_key"
  -e 'LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions'
  -e 'COLLECTION_MAINTENANCE_BINARY=/usr/local/bin/lake-compact'
  -e "COLLECTION_BULK_MEMORY_MIB=$bulk_memory_mib"
  -e "COLLECTION_BULK_TEMP_MIB=$bulk_temp_mib"
)

# init-local is idempotent. It creates only this qualification warehouse.
docker run --rm --network "$network" "${common_env[@]}" "$image" init-local

# This container owns no state. Recreate it so the immutable host plan is read
# directly instead of copied into Docker's overlay (which doubled scratch I/O
# and disk use at qualification volume).
docker rm -f "$operator" >/dev/null 2>&1 || true
docker run -d --name "$operator" --network "$network" \
  -v "$work_root:/plans:ro" \
  "${common_env[@]}" --entrypoint sleep "$image" infinity >/dev/null

# A hard-cancelled PrepareBulkImport cannot run its normal deferred cleanup.
# No staging process exists before this loop, so validated private spool
# directories from an earlier invocation are necessarily unpublished orphans.
for orphan in "$work_root"/.bulk-spool-*; do
  [ -d "$orphan" ] || continue
  case "$(basename "$orphan")" in
    .bulk-spool-[0-9]*) rm -rf -- "$orphan" ;;
    *) echo "refusing unexpected spool path: $orphan" >&2; exit 1 ;;
  esac
done

# Largest logical collections first: this bounds host scratch while the bucket
# image grows. Each line is source<TAB>rows<TAB>logical bytes.
jq -r '.files[] | select(.kind=="source") | [.source,.records,.logical_bytes] | @tsv' "$manifest" |
  awk -F '\t' '{rows[$1]+=$2; bytes[$1]+=$3} END {for (s in rows) print s "\t" rows[s] "\t" bytes[s]}' |
  sort -t $'\t' -k3,3nr >"$results/sources.tsv"

while IFS=$'\t' read -r source rows logical_bytes; do
  stage_result="$results/${source}.stage.json"
  publish_result="$results/${source}.publish.json"
  plan="$work_root/$source"
  if [ -s "$publish_result" ] && jq -e --argjson rows "$rows" '.rows == $rows and .snapshot_id > 0' "$publish_result" >/dev/null; then
    echo "VOLUME_V1_SKIP source=$source reason=published-evidence"
    continue
  fi

  # Staging briefly needs approximately one raw spool. Keep a fixed safety
  # margin for filesystem metadata and Parquet writer scratch.
  available_kib=$(df -Pk "$work_root" | awk 'NR==2 {print $4}')
  required_kib=$((logical_bytes / 1024 + 6 * 1024 * 1024))
  if [ "$available_kib" -lt "$required_kib" ]; then
    echo "insufficient staging disk for $source: available_kib=$available_kib required_kib=$required_kib" >&2
    exit 1
  fi
  echo "VOLUME_V1_STAGE_START source=$source rows=$rows logical_bytes=$logical_bytes"
  if [ ! -f "$plan/manifest.json" ]; then
    # PrepareBulkImport requires a new destination. A cancelled qualification
    # can leave private partition scratch without the final immutable manifest;
    # it is not publishable evidence and is safe to rebuild on resume.
    rm -rf "$plan"
    run_stage "$source" "$plan" >"$stage_result.partial"
    mv "$stage_result.partial" "$stage_result"
  fi

  echo "VOLUME_V1_PUBLISH_START source=$source"
  docker exec "$operator" json-collections publish-bulk \
    "volume-v1-${source}-5fda3341" "/plans/$source" \
    >"$publish_result.partial"
  mv "$publish_result.partial" "$publish_result"
  jq -e --argjson rows "$rows" '.rows == $rows and .snapshot_id > 0' "$publish_result" >/dev/null

  # Both copies are private qualification staging. The manifest and result JSON
  # remain; only a successful, independently verified publication reaches here.
  rm -rf "$plan"
  echo "VOLUME_V1_COLLECTION_PASS source=$source rows=$rows"
done <"$results/sources.tsv"

jq -s '{protocol:"constructdb-volume-v1-corpus-load", collections:length, rows:(map(.rows)|add), raw_bytes:(map(.raw_bytes)|add), segments:(map(.segments)|add), elapsed_ms:(map(.elapsed_ms)|add), snapshots:(map(.snapshot_id)|unique|length), every_collection_one_commit:all(.published_commits == 1 or .reconciled == true)}' \
  "$results"/*.publish.json >"$results/summary.json.partial"
mv "$results/summary.json.partial" "$results/summary.json"
cat "$results/summary.json"
