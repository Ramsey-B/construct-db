#!/bin/bash
# Disposable, finite P4.V/V1 full-corpus count-summary qualification on one
# AWS host. Durable inputs/results live in the qualification bucket; EBS is
# scratch and the caller stops the instance after this script returns.
set -euo pipefail

: "${P4_BUCKET:?P4_BUCKET is required}"
: "${P4_REGION:?P4_REGION is required}"
: "${P4_HOST_IP:?P4_HOST_IP is required}"

root=/opt/json-storage-p4/source
data_root=/opt/json-storage-p4/volume-world
dataset="$data_root/vg-5fda3341b2060b65"
results=/opt/json-storage-p4/volume-v1-results
work_root=/opt/json-storage-p4/volume-v1-stage
runtime_root=/opt/json-storage-p4/volume-v1-runtime
network=json-storage-p4-volume
postgres=json-storage-p4-volume-postgres
catalog=json-storage-p4-volume-catalog
postgres_volume=json-storage-p4-volume-postgres
warehouse=collections_volume_v1_aws
tenant=volume-v1-5fda3341
token=volume-v1-aws-qualification-token
s3_endpoint="https://s3.${P4_REGION}.amazonaws.com"
result="$results/qualification.log"
metrics="$results/resource-history.tsv"

mkdir -p "$data_root" "$results" "$work_root" "$runtime_root"
cd "$root"
dnf install -y jq >/dev/null
echo "VOLUME_V1_RUN_RESUME timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$result"

# Restarting a stopped instance does not rerun cloud-init. Re-arm the hard cost
# fuse at the beginning of every qualification invocation.
# The metadata gate itself permits seven hours. Leave enough room for the
# bucket-backed raw load and evidence upload while retaining a hard cost fuse.
shutdown -h +840 >/dev/null

postgres_image='postgres:16-alpine@sha256:721873c34ceb9f8d8fc265984940dc982404c105f19ad51be9fdc5970a6080ea'
catalog_image='quay.io/lakekeeper/catalog:v0.14.0@sha256:de87eaca929f208ec0ea4594706d3d70cec50620b62fea07c17e18fdb1a4c592'
docker network inspect "$network" >/dev/null 2>&1 || docker network create "$network" >/dev/null
docker volume inspect "$postgres_volume" >/dev/null 2>&1 || docker volume create "$postgres_volume" >/dev/null
docker rm -f "$catalog" "$postgres" >/dev/null 2>&1 || true
docker run -d --name "$postgres" --network "$network" --cpus 0.5 --memory 512m \
  -e POSTGRES_USER=lake -e POSTGRES_PASSWORD=lake-p4-isolated-test -e POSTGRES_DB=lake \
  -v "$postgres_volume:/var/lib/postgresql/data" "$postgres_image" >/dev/null
for _ in $(seq 1 60); do
  docker exec "$postgres" pg_isready -U lake -d lake >/dev/null 2>&1 && break
  sleep 2
done
docker exec "$postgres" pg_isready -U lake -d lake >/dev/null

catalog_pg="postgresql://lake:lake-p4-isolated-test@${postgres}:5432/lake"
docker run --rm --network "$network" \
  -e LAKEKEEPER__PG_DATABASE_URL_READ="$catalog_pg" \
  -e LAKEKEEPER__PG_DATABASE_URL_WRITE="$catalog_pg" \
  -e LAKEKEEPER__PG_ENCRYPTION_KEY='isolated-p4-volume-not-a-production-key' \
  -e LAKEKEEPER__AUTHZ_BACKEND=allowall "$catalog_image" migrate >>"$result" 2>&1
docker run -d --name "$catalog" --network "$network" --cpus 1 --memory 768m \
  -e LAKEKEEPER__PG_DATABASE_URL_READ="$catalog_pg" \
  -e LAKEKEEPER__PG_DATABASE_URL_WRITE="$catalog_pg" \
  -e LAKEKEEPER__PG_ENCRYPTION_KEY='isolated-p4-volume-not-a-production-key' \
  -e LAKEKEEPER__AUTHZ_BACKEND=allowall \
  -e LAKEKEEPER__ENABLE_AWS_SYSTEM_CREDENTIALS=true \
  -e LAKEKEEPER__S3_ENABLE_DIRECT_SYSTEM_CREDENTIALS=true \
  -e AWS_REGION="$P4_REGION" -e AWS_DEFAULT_REGION="$P4_REGION" \
  "$catalog_image" serve >/dev/null
for _ in $(seq 1 60); do
  docker exec "$catalog" /home/nonroot/lakekeeper healthcheck >/dev/null 2>&1 && break
  sleep 2
done
docker exec "$catalog" /home/nonroot/lakekeeper healthcheck >/dev/null

echo 'VOLUME_V1_PHASE base_image_build' | tee -a "$result"
docker build --build-arg LAKE_COMPACTOR_RACE=0 \
  -f tests/lakecontract/Dockerfile -t json-storage-lake-preflight-preflight:latest . \
  >>"$result" 2>&1
docker build -f tests/lakecontract/Dockerfile.collections -t json-storage-collections:local . \
  >>"$result" 2>&1

if [ ! -f "$dataset/manifest.json" ]; then
  echo 'VOLUME_V1_PHASE source_generate' | tee -a "$result"
  generate_started=$(date +%s)
  docker run --rm --cpus 8 --memory 24g --memory-swap 24g \
    -v "$root:/work:ro" -v "$data_root:/data" --entrypoint sh \
    json-storage-collections:local -c \
    'cd /work && GOPROXY=off go run ./cmd/volume-world generate --profile v0-50gb --output /data --workers 8' \
    >>"$result" 2>&1
  echo "VOLUME_V1_SOURCE_GENERATE_SECONDS=$(($(date +%s)-generate_started))" | tee -a "$result"
fi
docker run --rm --cpus 2 --memory 4g --memory-swap 4g \
  -v "$root:/work:ro" -v "$data_root:/data:ro" --entrypoint sh \
  json-storage-collections:local -c \
  'cd /work && GOPROXY=off go run ./cmd/volume-world verify -dataset /data/vg-5fda3341b2060b65' \
  >>"$result" 2>&1
jq -e '.config_digest=="5fda3341b2060b65125e3c12d9802916497bfa28cd0ab1546d53e8e15d633a8d" and .summary.source_objects==33699000' \
  "$dataset/manifest.json" >/dev/null

echo 'VOLUME_V1_PHASE source_s3_sync' | tee -a "$result"
/usr/bin/aws s3 sync "$dataset" \
  "s3://${P4_BUCKET}/volume-world/vg-5fda3341b2060b65" \
  --region "$P4_REGION" --no-progress --only-show-errors

export VOLUME_V1_DATASET="$dataset"
export VOLUME_V1_WORK_ROOT="$work_root"
export VOLUME_V1_RESULTS="$results"
export VOLUME_V1_IMAGE=json-storage-collections:local
export VOLUME_V1_NETWORK="$network"
export VOLUME_V1_POSTGRES="$postgres"
export VOLUME_V1_WAREHOUSE="$warehouse"
export VOLUME_V1_TENANT="$tenant"
export VOLUME_V1_TOKEN="$token"
export VOLUME_V1_CONTROL_DSN="postgres://lake:lake-p4-isolated-test@${postgres}:5432/lake?sslmode=disable"
export VOLUME_V1_CATALOG_URL="http://${catalog}:8181"
export VOLUME_V1_BUCKET="$P4_BUCKET"
export VOLUME_V1_S3_ENDPOINT="$s3_endpoint"
export VOLUME_V1_S3_REGION="$P4_REGION"
export VOLUME_V1_S3_FLAVOR=aws
export VOLUME_V1_S3_ACCESS_KEY=
export VOLUME_V1_S3_SECRET_KEY=
export VOLUME_V1_BULK_MEMORY_MIB=512
export VOLUME_V1_BULK_TEMP_MIB=8192
# The production publish-bulk boundary always reloads and deeply verifies the
# immutable plan. Avoid doing the identical full-byte scan in the disposable
# staging driver immediately beforehand.
export VOLUME_V1_STAGE_VERIFY=false

echo 'VOLUME_V1_PHASE raw_iceberg_load' | tee -a "$result"
load_started=$(date +%s)
bash scripts/run-volume-v1-corpus.sh >>"$result" 2>&1
echo "VOLUME_V1_RAW_LOAD_SECONDS=$(($(date +%s)-load_started))" | tee -a "$result"

export VOLUME_V1_BUILD_IMAGE=0
export VOLUME_V1_METADATA_ONLY=1
export VOLUME_V1_FIELD_VALUE_WORKERS="${VOLUME_V1_FIELD_VALUE_WORKERS:-1}"
export VOLUME_V1_FIELD_VALUE_EXTRA_HOSTS="${VOLUME_V1_FIELD_VALUE_EXTRA_HOSTS:-1}"
export VOLUME_V1_FIELD_VALUE_HOST_WORKERS="${VOLUME_V1_FIELD_VALUE_HOST_WORKERS:-1}"
export VOLUME_V1_SCHEMA_HOSTS="${VOLUME_V1_SCHEMA_HOSTS:-2}"
export VOLUME_V1_RELATIONSHIP_WORKERS=0
export VOLUME_V1_SCHEMA_STEP_TIMEOUT_SECONDS=300
export VOLUME_V1_SERVICE_CPUS="${VOLUME_V1_SERVICE_CPUS:-3}"
export VOLUME_V1_SERVICE_MEMORY="${VOLUME_V1_SERVICE_MEMORY:-10g}"
export VOLUME_V1_SCHEMA_HOST_CPUS="${VOLUME_V1_SCHEMA_HOST_CPUS:-1}"
export VOLUME_V1_SCHEMA_HOST_MEMORY="${VOLUME_V1_SCHEMA_HOST_MEMORY:-4g}"
export VOLUME_V1_FIELD_VALUE_HOST_CPUS="${VOLUME_V1_FIELD_VALUE_HOST_CPUS:-2}"
export VOLUME_V1_FIELD_VALUE_HOST_MEMORY="${VOLUME_V1_FIELD_VALUE_HOST_MEMORY:-10g}"
# Metadata projection is the measured workload now, not raw import. Give each
# process a bounded 2-GiB engine envelope so the eight-way collection/digest
# work-unit builders can use the CPU already assigned to the qualification
# hosts. This remains far below each host's container limit and is overrideable.
export VOLUME_V1_BULK_MEMORY_MIB="${VOLUME_V1_METADATA_BULK_MEMORY_MIB:-2048}"
# Spill is a per-lane total too: eight workers retain the qualified 8-GiB
# allowance each. This is bounded scratch on the existing disk, not extra RAM.
export VOLUME_V1_BULK_TEMP_MIB="${VOLUME_V1_METADATA_BULK_TEMP_MIB:-65536}"
export VOLUME_V1_MEMBERSHIP_THREADS="${VOLUME_V1_METADATA_PROJECTION_THREADS:-8}"
export VOLUME_V1_MEMBERSHIP_TIMEOUT_SECONDS=14400
export VOLUME_V1_READY_TIMEOUT_SECONDS="${VOLUME_V1_READY_TIMEOUT_SECONDS:-25200}"
export VOLUME_V1_RUNTIME_ROOT="$runtime_root"

if [ ! -s "$metrics" ]; then
  echo 'timestamp_utc\tcontainer\tmemory\tcpu\truntime_bytes' >"$metrics"
fi
echo 'VOLUME_V1_PHASE metadata_occurrences_summary' | tee -a "$result"
# Recover prior active metadata time from value-free 15-second resource samples.
# Gaps above one minute are stopped-host downtime and must not inflate the gate.
metadata_prior_seconds=$(
  cut -f1 "$metrics" | tail -n +2 | uniq |
    while IFS= read -r stamp; do date -d "$stamp" +%s; done |
    awk 'NR==1 {previous=$1; seen=1; next} {delta=$1-previous; if (delta<=60) total+=delta; previous=$1} END {if (seen) print total+15; else print 0}'
)
export VOLUME_V1_METADATA_ELAPSED_OFFSET_SECONDS="$metadata_prior_seconds"
metadata_started=$(date +%s)
bash scripts/run-volume-v1-questions.sh >>"$result" 2>&1 &
metadata_pid=$!
while kill -0 "$metadata_pid" >/dev/null 2>&1; do
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  runtime_bytes=$(du -sb "$runtime_root" 2>/dev/null | awk '{print $1}')
  docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' 2>/dev/null |
    while IFS=$'\t' read -r name memory cpu; do
      case "$name" in
        json-storage-volume-v1-*) printf '%s\t%s\t%s\t%s\t%s\n' "$now" "$name" "$memory" "$cpu" "${runtime_bytes:-0}" >>"$metrics" ;;
      esac
    done
  sleep 15
done
wait "$metadata_pid"
metadata_active_seconds=$((metadata_prior_seconds + $(date +%s) - metadata_started))
echo "VOLUME_V1_METADATA_SECONDS=$metadata_active_seconds" | tee -a "$result"

path='$["additionalData"]["diagnosticEvents"][]["sequence"]'
field_ids=$(docker exec "$postgres" psql -U lake -d lake -At -F $'\t' -c "
SELECT c.collection,f.field_id
FROM json_schema.current c JOIN json_schema.fields f ON f.catalog_id=c.catalog_id
WHERE c.namespace='$warehouse' AND c.tenant='$tenant'
  AND c.collection IN ('intune_configuration_policies','intune_devices')
  AND f.path='${path}' AND f.types ? 'integer'
ORDER BY c.collection;")
left_field=$(printf '%s\n' "$field_ids" | awk -F '\t' '$1=="intune_configuration_policies" {print $2}')
right_field=$(printf '%s\n' "$field_ids" | awk -F '\t' '$1=="intune_devices" {print $2}')
test ${#left_field} -eq 64
test ${#right_field} -eq 64

lake_env=(
  -e "COLLECTION_API_TOKEN=$token" -e "COLLECTION_API_TENANT=$tenant"
  -e "LAKE_CONTROL_DSN=$VOLUME_V1_CONTROL_DSN" -e "LAKE_CATALOG_URL=$VOLUME_V1_CATALOG_URL"
  -e "LAKE_WAREHOUSE=$warehouse" -e "LAKE_BUCKET=$P4_BUCKET"
  -e "LAKE_S3_ENDPOINT=$s3_endpoint" -e "LAKE_S3_REGION=$P4_REGION" -e LAKE_S3_FLAVOR=aws
  -e LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions -e COLLECTION_BACKGROUND_WORKERS=none
  -e COMPACT_MEASUREMENT_QUALIFY=1
  -e "COMPACT_MEASUREMENT_LEFT={\"collection\":\"intune_configuration_policies\",\"field_id\":\"${left_field}\",\"type\":\"integer\"}"
  -e "COMPACT_MEASUREMENT_RIGHT={\"collection\":\"intune_devices\",\"field_id\":\"${right_field}\",\"type\":\"integer\"}"
)
echo 'VOLUME_V1_PHASE frozen_exact_pair' | tee -a "$result"
docker run --rm --network "$network" --cpus 2 --memory 4g --memory-swap 4g \
  -v "$root:/work:ro" --entrypoint sh "${lake_env[@]}" json-storage-collections:local \
  -c "cd /work && GOPROXY=off go test ./internal/collectionhost -run '^TestCompactRelationshipMeasurementVolume$' -count=1 -v -timeout=15m" \
  2>&1 | tee -a "$result"

grep -Eq 'COMPACT_MEASUREMENT_VOLUME .*left_memberships=1270000 right_memberships=120584573 matched=55 join_pairs=2833072073000 .*exact=true' "$result"
docker exec "$postgres" psql -U lake -d lake -At -c "
SELECT jsonb_build_object(
 'source_proof',source_proof,'generation',generation,
 'values_table_uuid',values_table_uuid,'values_rows',value_rows,
 'fields_table_uuid',fields_table_uuid,'fields_rows',field_rows,
 'values_snapshot',values_snapshot,'fields_snapshot',fields_snapshot)
FROM lake_admission.count_summary_projections
WHERE namespace='$warehouse' AND tenant='$tenant';" >"$results/count-summary-publication.json"

http_files=$(find "$runtime_root" -type f -name 'duckdb-http-*.csv' | wc -l | tr -d ' ')
http_rows=$(find "$runtime_root" -type f -name 'duckdb-http-*.csv' -print0 | xargs -0 awk 'FNR>1 {n++} END {print n+0}')
peak_runtime=$(awk -F '\t' 'NR>1 && $5>m {m=$5} END {print m+0}' "$metrics")
echo "VOLUME_V1_RESOURCE http_log_files=$http_files http_request_rows=$http_rows peak_runtime_bytes=$peak_runtime" | tee -a "$result"
cp "$metrics" "$results/resource.tsv"

result_prefix="qualification-results/volume-v1-count-summary-$(date -u +%Y%m%dT%H%M%SZ)"
/usr/bin/aws s3 cp "$results/metadata.json" "s3://${P4_BUCKET}/${result_prefix}/metadata.json" --only-show-errors
/usr/bin/aws s3 cp "$results/count-summary-publication.json" "s3://${P4_BUCKET}/${result_prefix}/count-summary-publication.json" --only-show-errors
/usr/bin/aws s3 cp "$metrics" "s3://${P4_BUCKET}/${result_prefix}/resource.tsv" --only-show-errors
/usr/bin/aws s3 cp "$result" "s3://${P4_BUCKET}/${result_prefix}/qualification.log" --only-show-errors
echo "VOLUME_V1_RESULT_S3=s3://${P4_BUCKET}/${result_prefix}/" | tee -a "$result"
