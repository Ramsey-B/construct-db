#!/bin/bash
# Finish ROADMAP P4.V/V1 against the already loaded 29-collection corpus:
# run autonomous metadata workers to quiescence, then execute every frozen
# natural-language paraphrase and its exact/no-model replay.
set -euo pipefail

root_dir=$(cd "$(dirname "$0")/.." && pwd)
dataset=${VOLUME_V1_DATASET:-"$root_dir/.local/volume-world/vg-5fda3341b2060b65"}
results=${VOLUME_V1_RESULTS:-"$root_dir/.local/volume-v1-results"}
image=${VOLUME_V1_IMAGE:-json-storage-collections:local}
network=${VOLUME_V1_NETWORK:-json-storage-lake-preflight_default}
service=${VOLUME_V1_SERVICE:-json-storage-volume-v1-service}
postgres=${VOLUME_V1_POSTGRES:-json-storage-lake-preflight-postgres-1}
warehouse=${VOLUME_V1_WAREHOUSE:-collections_volume_v1}
tenant=${VOLUME_V1_TENANT:-volume-v1-5fda3341}
token=${VOLUME_V1_TOKEN:-volume-v1-local-qualification-token}
port=${VOLUME_V1_PORT:-18091}
client_mode=${VOLUME_V1_CLIENT_MODE:-host}
client_image=${VOLUME_V1_CLIENT_IMAGE:-json-storage-volume-question:local}
model=${VOLUME_V1_PLANNER_MODEL:-gpt-5.4-2026-03-05}
ready_timeout=${VOLUME_V1_READY_TIMEOUT_SECONDS:-21600}
metadata_only=${VOLUME_V1_METADATA_ONLY:-0}
schema_hosts=${VOLUME_V1_SCHEMA_HOSTS:-1}
schema_prefix=${VOLUME_V1_SCHEMA_PREFIX:-json-storage-volume-v1-schema}
field_value_extra_hosts=${VOLUME_V1_FIELD_VALUE_EXTRA_HOSTS:-0}
field_value_host_workers=${VOLUME_V1_FIELD_VALUE_HOST_WORKERS:-1}
field_value_prefix=${VOLUME_V1_FIELD_VALUE_PREFIX:-json-storage-volume-v1-field-worker}
field_value_table=${VOLUME_V1_FIELD_VALUE_TABLE:-occurrences_v4}
relationship_workers=${VOLUME_V1_RELATIONSHIP_WORKERS:-2}
schema_step_timeout=${VOLUME_V1_SCHEMA_STEP_TIMEOUT_SECONDS:-45}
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
membership_threads=${VOLUME_V1_MEMBERSHIP_THREADS:-2}
membership_timeout=${VOLUME_V1_MEMBERSHIP_TIMEOUT_SECONDS:-7200}
runtime_root=${VOLUME_V1_RUNTIME_ROOT:-}
metadata_elapsed_offset=${VOLUME_V1_METADATA_ELAPSED_OFFSET_SECONDS:-0}
count_worker=${VOLUME_V1_COUNT_WORKER:-trino}
trino_endpoint=${VOLUME_V1_TRINO_ENDPOINT:-}
case "$count_worker" in
  trino)
    if [ -z "$trino_endpoint" ]; then
      echo 'VOLUME_V1_TRINO_ENDPOINT must name the reachable, provisioned Trino service; no implicit fallback' >&2
      exit 2
    fi ;;
  duckdb) ;;
  *) echo 'VOLUME_V1_COUNT_WORKER must be trino or duckdb' >&2; exit 2 ;;
esac

if [ "$metadata_only" != 0 ] && [ "$metadata_only" != 1 ]; then
  echo "VOLUME_V1_METADATA_ONLY must be 0 or 1" >&2
  exit 2
fi
if [ "$client_mode" != host ] && [ "$client_mode" != docker ]; then
  echo "VOLUME_V1_CLIENT_MODE must be host or docker" >&2
  exit 2
fi
if ! [[ "$schema_hosts" =~ ^[0-9]+$ ]] || [ "$schema_hosts" -lt 1 ] || [ "$schema_hosts" -gt 16 ]; then
  echo "VOLUME_V1_SCHEMA_HOSTS must be between 1 and 16" >&2
  exit 2
fi
if ! [[ "$field_value_extra_hosts" =~ ^[0-9]+$ ]] || [ "$field_value_extra_hosts" -gt 15 ]; then
  echo "VOLUME_V1_FIELD_VALUE_EXTRA_HOSTS must be between 0 and 15" >&2
  exit 2
fi
if ! [[ "$field_value_host_workers" =~ ^[0-9]+$ ]] || [ "$field_value_host_workers" -lt 1 ] || [ "$field_value_host_workers" -gt 16 ]; then
  echo "VOLUME_V1_FIELD_VALUE_HOST_WORKERS must be between 1 and 16" >&2
  exit 2
fi
if ! [[ "$field_value_table" =~ ^[A-Za-z_][A-Za-z0-9_]{0,62}$ ]]; then
  echo "VOLUME_V1_FIELD_VALUE_TABLE must be a portable SQL identifier" >&2
  exit 2
fi
if ! [[ "$relationship_workers" =~ ^[0-9]+$ ]] || [ "$relationship_workers" -gt 16 ]; then
  echo "VOLUME_V1_RELATIONSHIP_WORKERS must be between 0 and 16" >&2
  exit 2
fi
if ! [[ "$schema_step_timeout" =~ ^[0-9]+$ ]] || [ "$schema_step_timeout" -lt 30 ] || [ "$schema_step_timeout" -gt 600 ]; then
  echo "VOLUME_V1_SCHEMA_STEP_TIMEOUT_SECONDS must be between 30 and 600" >&2
  exit 2
fi
if ! [[ "$metadata_elapsed_offset" =~ ^[0-9]+$ ]]; then
  echo "VOLUME_V1_METADATA_ELAPSED_OFFSET_SECONDS must be a non-negative integer" >&2
  exit 2
fi

lake_args=(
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
  -e "COLLECTION_BULK_MEMORY_MIB=$bulk_memory_mib"
  -e "COLLECTION_BULK_TEMP_MIB=$bulk_temp_mib"
  -e "COLLECTION_MEMBERSHIP_THREADS=$membership_threads"
  -e "COLLECTION_MEMBERSHIP_STEP_TIMEOUT_SECONDS=$membership_timeout"
  -e "COLLECTION_COUNT_SUMMARY_WORKER=$count_worker"
  -e "COLLECTION_TRINO_ENDPOINT=$trino_endpoint"
  -e "COLLECTION_TRINO_CONTROL_CATALOG=${VOLUME_V1_TRINO_CONTROL_CATALOG:-control}"
  -e "COLLECTION_SCHEMA_STEP_TIMEOUT_SECONDS=$schema_step_timeout"
)
runtime_args=()
if [ -n "$runtime_root" ]; then
  mkdir -p "$runtime_root/$service"
  runtime_args=(-v "$runtime_root/$service:/var/lib/collection-runtime")
  lake_args+=( -e 'COLLECTION_DUCKDB_HTTP_LOG_DIR=/var/lib/collection-runtime/http' )
fi

summary="$results/summary.json"
test -f "$summary"
jq -e '.collections == 29 and .rows == 33699000 and .segments == 7424 and .snapshots == 29 and .every_collection_one_commit == true' "$summary" >/dev/null

# The service under test must come from this checkout, not whichever local tag
# happened to exist before the corpus load began. The qualified preflight base
# supplies the pinned offline DuckDB extensions.
if [ "${VOLUME_V1_BUILD_IMAGE:-1}" = 1 ]; then
  docker build -t "$image" -f "$root_dir/tests/lakecontract/Dockerfile.collections" "$root_dir"
fi

# Pass only the provider variables needed by this qualification. Do not inject
# unrelated credentials from the developer's ignored .env into the container.
provider_env=$(mktemp)
cleanup_qualification() {
  local result=$?
  trap - EXIT
  rm -f "$provider_env"
  exit "$result"
}
trap cleanup_qualification EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
chmod 600 "$provider_env"
provider_args=()
# The P4.V bridge derives selective typed coverage in bounded, restartable source
# groups. Keep the default at zero so ordinary answer reruns do not silently
# rebuild 33.7M records; the explicit metadata qualification sets a fixed worker
# count and measures that build before provider-backed questions.
field_value_workers=${VOLUME_V1_FIELD_VALUE_WORKERS:-0}
if [ "$metadata_only" = 0 ] && [ -f "$root_dir/.env" ]; then
  awk -F= '/^(OPENAI_API_KEY|OPENAI_BASE_URL|EMBEDDING_PROVIDER|EMBEDDING_MODEL|EMBEDDING_API_KEY|EMBEDDING_BASE_URL)=/ {print}' "$root_dir/.env" >"$provider_env"
fi
if [ "$metadata_only" = 0 ]; then
  provider_args=(
    --env-file "$provider_env"
    -e 'PLANNER_PROVIDER=openai'
    -e "PLANNER_MODEL=$model"
    -e 'PLANNER_ALLOW_REMOTE=true'
    -e 'PLANNER_MAX_OUTPUT_TOKENS=4096'
    -e 'PLANNER_REASONING_EFFORT=medium'
    -e 'PLANNER_REQUEST_TIMEOUT_SECONDS=28'
    -e 'EMBEDDING_ALLOW_REMOTE=true'
    -e 'EMBEDDING_REQUEST_TIMEOUT_SECONDS=20'
  )
else
  # Build deterministic schema and typed occurrences without sending metadata
  # to a provider or consuming the durable semantic/relationship queue.
  relationship_workers=0
fi

# This is an isolated, reproducible qualification service. The retained bucket,
# catalog and PostgreSQL state are shared; replacing this stateless container
# does not remove them.
docker rm -f "$service" >/dev/null 2>&1 || true
metadata_started=$(date +%s)
publish_args=()
if [ "$client_mode" = host ]; then
  publish_args=(-p "127.0.0.1:${port}:8080")
fi
docker run -d --name "$service" --network "$network" \
  --cpus "${VOLUME_V1_SERVICE_CPUS:-4}" --memory "${VOLUME_V1_SERVICE_MEMORY:-8g}" \
  ${publish_args[@]+"${publish_args[@]}"} ${provider_args[@]+"${provider_args[@]}"} ${runtime_args[@]+"${runtime_args[@]}"} \
  -e "COLLECTION_API_TOKEN=$token" \
  -e "COLLECTION_API_TENANT=$tenant" \
  -e 'COLLECTION_BACKGROUND_WORKERS=all' \
  -e 'COLLECTION_API_CONCURRENCY=8' \
  -e 'COLLECTION_API_CONNECTIONS=32' \
  -e "COLLECTION_RELATIONSHIP_WORKERS=$relationship_workers" \
  -e 'COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS=120' \
  -e "COLLECTION_FIELD_VALUE_WORKERS=$field_value_workers" \
  -e "COLLECTION_FIELD_VALUE_TABLE=$field_value_table" \
  -e 'COLLECTION_FIELD_VALUE_STEP_TIMEOUT_SECONDS=600' \
  -e 'COLLECTION_FIELD_VALUE_BUCKETS=16' \
  -e 'COLLECTION_FIELD_VALUE_SHARDS=16' \
  -e 'COLLECTION_FIELD_VALUE_RETAIN_VALUES=0' \
  -e 'COLLECTION_MAINTENANCE_WORKER=disabled' \
  -e 'COLLECTION_SCALAR_PROJECTIONS=16' \
  -e 'COLLECTION_SUBTREE_PROJECTIONS=0' \
  "${lake_args[@]}" \
  "$image" serve >/dev/null

# Schema claims are collection-lease fenced, so adding fixed-capacity worker
# hosts reduces wall time without increasing one process's memory or changing
# the visible generation. These hosts deliberately have no provider, relationship
# or field-value lane; the primary service owns those independently.
if [ "$schema_hosts" -gt 1 ]; then
  for n in $(seq 2 "$schema_hosts"); do
    schema_service="$schema_prefix-$n"
    schema_runtime_args=()
    if [ -n "$runtime_root" ]; then
      mkdir -p "$runtime_root/$schema_service"
      schema_runtime_args=(-v "$runtime_root/$schema_service:/var/lib/collection-runtime")
    fi
    docker rm -f "$schema_service" >/dev/null 2>&1 || true
    docker run -d --name "$schema_service" --network "$network" \
      --cpus "${VOLUME_V1_SCHEMA_HOST_CPUS:-2}" --memory "${VOLUME_V1_SCHEMA_HOST_MEMORY:-4g}" \
      ${schema_runtime_args[@]+"${schema_runtime_args[@]}"} \
      -e "COLLECTION_API_TOKEN=$token" \
      -e "COLLECTION_API_TENANT=$tenant" \
      -e 'COLLECTION_BACKGROUND_WORKERS=all' \
      -e 'COLLECTION_API_CONCURRENCY=4' \
      -e 'COLLECTION_API_CONNECTIONS=16' \
      -e 'COLLECTION_RELATIONSHIP_WORKERS=0' \
      -e 'COLLECTION_FIELD_VALUE_WORKERS=0' \
      -e 'COLLECTION_FIELD_VALUE_BUCKETS=16' \
      -e 'COLLECTION_FIELD_VALUE_SHARDS=16' \
      -e 'COLLECTION_FIELD_VALUE_RETAIN_VALUES=0' \
      -e 'COLLECTION_MAINTENANCE_WORKER=disabled' \
      -e 'COLLECTION_SCALAR_PROJECTIONS=16' \
      -e 'COLLECTION_SUBTREE_PROJECTIONS=0' \
      "${lake_args[@]}" \
      "$image" serve >/dev/null
  done
fi

# Field-value claims are independently fenced by collection scope. Extra hosts
# exercise the production scale-out shape without increasing memory inside the
# API service. They intentionally have no provider or relationship lane.
for n in $(seq 1 15); do
  docker rm -f "$field_value_prefix-$n" >/dev/null 2>&1 || true
done
if [ "$field_value_extra_hosts" -gt 0 ]; then
  for n in $(seq 1 "$field_value_extra_hosts"); do
    field_service="$field_value_prefix-$n"
    field_runtime_args=()
    if [ -n "$runtime_root" ]; then
      mkdir -p "$runtime_root/$field_service"
      field_runtime_args=(-v "$runtime_root/$field_service:/var/lib/collection-runtime")
    fi
    docker run -d --name "$field_service" --network "$network" \
      --cpus "${VOLUME_V1_FIELD_VALUE_HOST_CPUS:-1}" --memory "${VOLUME_V1_FIELD_VALUE_HOST_MEMORY:-2g}" \
      ${field_runtime_args[@]+"${field_runtime_args[@]}"} \
      -e "COLLECTION_API_TOKEN=$token" \
      -e "COLLECTION_API_TENANT=$tenant" \
      -e 'COLLECTION_BACKGROUND_WORKERS=all' \
      -e 'COLLECTION_API_CONCURRENCY=4' \
      -e 'COLLECTION_API_CONNECTIONS=8' \
      -e 'COLLECTION_RELATIONSHIP_WORKERS=0' \
      -e "COLLECTION_FIELD_VALUE_WORKERS=$field_value_host_workers" \
      -e "COLLECTION_FIELD_VALUE_TABLE=$field_value_table" \
      -e 'COLLECTION_FIELD_VALUE_STEP_TIMEOUT_SECONDS=600' \
      -e 'COLLECTION_FIELD_VALUE_BUCKETS=16' \
      -e 'COLLECTION_FIELD_VALUE_SHARDS=16' \
      -e 'COLLECTION_FIELD_VALUE_RETAIN_VALUES=0' \
      -e 'COLLECTION_MAINTENANCE_WORKER=disabled' \
      -e 'COLLECTION_SCALAR_PROJECTIONS=16' \
      -e 'COLLECTION_SUBTREE_PROJECTIONS=0' \
      "${lake_args[@]}" \
      "$image" serve >/dev/null
  done
fi

deadline=$((SECONDS + ready_timeout))
ready() {
  if [ "$client_mode" = docker ]; then
    docker exec "$service" curl -fsS "http://127.0.0.1:8080/readyz" >/dev/null
  else
    curl -fsS "http://127.0.0.1:${port}/readyz" >/dev/null
  fi
}
service_running() {
  [ "$(docker inspect -f '{{.State.Running}}' "$service" 2>/dev/null || true)" = true ]
}
until ready; do
  if ! service_running; then
    docker logs --tail 200 "$service" >&2 || true
    echo "volume V1 service exited before HTTP readiness" >&2
    exit 1
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "volume V1 service did not become HTTP-ready" >&2
    exit 1
  fi
  sleep 2
done

control=$(docker exec "$postgres" psql -U lake -d lake -At -F $'\t' -c "
SELECT
 (SELECT count(*) FROM lake_admission.bulk_imports WHERE namespace='$warehouse' AND state='published'),
 (SELECT count(*) FROM lake_admission.bulk_import_segments WHERE namespace='$warehouse' AND state='published'),
 (SELECT COALESCE(sum(rows),0) FROM lake_admission.bulk_imports WHERE namespace='$warehouse' AND state='published'),
 (SELECT count(*) FROM lake_admission.heads WHERE namespace='$warehouse'),
 (SELECT count(*) FROM lake_admission.receipts WHERE namespace='$warehouse');")
IFS=$'\t' read -r imports checkpoints imported_rows heads receipts <<<"$control"
if [ "$imports" -ne 29 ] || [ "$checkpoints" -ne 7424 ] || [ "$imported_rows" -ne 33699000 ] || [ "$heads" -ne 0 ] || [ "$receipts" -ne 0 ]; then
  echo "invalid V1 control plane: imports=$imports checkpoints=$checkpoints rows=$imported_rows heads=$heads receipts=$receipts" >&2
  exit 1
fi
echo "VOLUME_V1_CONTROL imports=$imports checkpoints=$checkpoints rows=$imported_rows heads=$heads receipts=$receipts"

# Readiness is durable work completion, not merely an HTTP health response.
# Schema, typed occurrence and relationship/explorer work all have independent
# queues. Waiting for only one would make question accuracy timing-dependent.
while :; do
  if ! service_running; then
    docker logs --tail 200 "$service" >&2 || true
    echo "volume V1 service exited before metadata readiness" >&2
    exit 1
  fi
  if ! state=$(docker exec "$postgres" psql -U lake -d lake -At -F $'\t' -c "
WITH latest_background AS (
  SELECT DISTINCT ON (
    CASE WHEN kind IN ('relationship_candidates','relationship_candidates_signal')
      THEN 'relationship_candidates' ELSE kind END,
    tenant,target
  ) kind,tenant,target,state,created_at,job_id
  FROM json_schema.background_jobs
  WHERE namespace='$warehouse'
  ORDER BY
    CASE WHEN kind IN ('relationship_candidates','relationship_candidates_signal')
      THEN 'relationship_candidates' ELSE kind END,
    tenant,target,created_at DESC,job_id DESC
)
SELECT
 (SELECT count(*) FROM lake_admission.schema_work WHERE namespace='$warehouse' AND requested>completed),
 (SELECT count(*) FROM lake_admission.field_value_work
  WHERE namespace='$warehouse' AND (
    backfill_required OR requested>completed OR coverage_status<>'complete'
    OR NOT COALESCE((
      (derived_table_name='$field_value_table'
       OR left(derived_table_name,length('$field_value_table')+2)='$field_value_table'||'_s')
      AND posting_table_name=derived_table_name||'_p'
    ),false)
  )),
 (SELECT count(*) FROM latest_background WHERE state IN ('pending','leased','retry','checkpoint')),
 (SELECT count(*) FROM latest_background WHERE state='failed'),
 (SELECT count(*) FROM json_schema.current c
  JOIN json_schema.range_builds b ON b.id=c.catalog_id
  WHERE c.namespace='$warehouse' AND c.tenant='$tenant'
    AND b.population_verified
    AND b.records=(convert_from(c.header,'UTF8')::jsonb->>'records_seen')::bigint),
 (SELECT count(*) FROM lake_admission.field_value_work
  WHERE namespace='$warehouse' AND coverage_status='complete'
    AND (derived_table_name='$field_value_table'
         OR left(derived_table_name,length('$field_value_table')+2)='$field_value_table'||'_s')
    AND posting_table_name=derived_table_name||'_p'),
 (SELECT count(*) FROM lake_admission.field_value_work
  WHERE namespace='$warehouse'
    AND ((coverage_status='complete'
          AND (derived_table_name='$field_value_table'
               OR left(derived_table_name,length('$field_value_table')+2)='$field_value_table'||'_s')
          AND posting_table_name=derived_table_name||'_p')
         OR (coverage_status<>'complete' AND job IS NOT NULL
             AND convert_from(job,'UTF8')::jsonb->>'table_generation'='$field_value_table'
             AND COALESCE((convert_from(job,'UTF8')::jsonb->>'unit')::bigint,0)>0))),
 (SELECT COALESCE(sum(CASE WHEN w.coverage_status='complete' THEN
      (SELECT count(*) FROM lake_admission.schema_inventory_rows r WHERE r.build=h.build AND r.kind='unit')
    ELSE COALESCE((convert_from(w.job,'UTF8')::jsonb->>'unit')::bigint,0) END),0)
  FROM lake_admission.field_value_work w
  LEFT JOIN lake_admission.schema_inventory_heads h ON h.namespace=w.namespace AND h.scope=w.scope
  WHERE w.namespace='$warehouse'
    AND ((w.coverage_status='complete'
          AND (w.derived_table_name='$field_value_table'
               OR left(w.derived_table_name,length('$field_value_table')+2)='$field_value_table'||'_s')
          AND w.posting_table_name=w.derived_table_name||'_p')
         OR (w.coverage_status<>'complete' AND w.job IS NOT NULL
             AND convert_from(w.job,'UTF8')::jsonb->>'table_generation'='$field_value_table'))),
 (SELECT COALESCE(sum(CASE WHEN coverage_status='complete' THEN indexed_records
    ELSE COALESCE((convert_from(job,'UTF8')::jsonb->>'indexed_records')::bigint,0) END),0)
  FROM lake_admission.field_value_work
  WHERE namespace='$warehouse'
    AND ((coverage_status='complete'
          AND (derived_table_name='$field_value_table'
               OR left(derived_table_name,length('$field_value_table')+2)='$field_value_table'||'_s')
          AND posting_table_name=derived_table_name||'_p')
         OR (coverage_status<>'complete' AND job IS NOT NULL
             AND convert_from(job,'UTF8')::jsonb->>'table_generation'='$field_value_table'))),
 (SELECT count(*) FROM lake_admission.field_value_work WHERE namespace='$warehouse' AND lease_until>clock_timestamp()),
 (SELECT count(*) FROM lake_admission.count_summary_projection_work
  WHERE namespace='$warehouse' AND requested>completed),
 (SELECT count(*) FROM lake_admission.count_summary_projections
  WHERE namespace='$warehouse' AND tenant='$tenant'),
 (SELECT count(*) FROM (
    SELECT DISTINCT ON (tenant,target) tenant,target,state
    FROM json_schema.background_jobs
    WHERE namespace='$warehouse'
      AND kind IN ('relationship_candidates','relationship_candidates_signal')
      AND priority=1
      AND spec->'Inputs' @> jsonb_build_array(jsonb_build_object('Name','field_value'))
    ORDER BY tenant,target,created_at DESC,job_id DESC
  ) current_coverage_relationship
  WHERE state='completed'); "); then
    # Extra worker hosts initialize the same idempotent schema concurrently.
    # PostgreSQL may choose this read-only observation as a transient deadlock
    # victim while one of those migrations acquires its final DDL lock. Durable
    # queues remain authoritative; retry the observation rather than aborting
    # otherwise healthy work.
    echo "VOLUME_V1_METADATA_OBSERVE_RETRY reason=control_query_failed" >&2
    sleep 5
    continue
  fi
  IFS=$'\t' read -r schema_pending field_pending background_pending background_failed schemas field_complete field_collections_started field_source_files_covered field_records_covered field_active count_summary_pending count_summary_ready coverage_relationship_complete <<<"$state"
  echo "VOLUME_V1_METADATA schema_pending=$schema_pending field_pending=$field_pending field_complete=$field_complete field_collections_started=$field_collections_started field_source_files_covered=$field_source_files_covered field_records_covered=$field_records_covered field_active=$field_active count_summary_pending=$count_summary_pending count_summary_ready=$count_summary_ready coverage_relationship_complete=$coverage_relationship_complete background_pending=$background_pending background_failed=$background_failed population_verified_schemas=$schemas"
  if [ "$metadata_only" = 0 ] && [ "$background_failed" -ne 0 ]; then
    echo "volume V1 metadata has $background_failed terminal background failures" >&2
    docker exec "$postgres" psql -U lake -d lake -P pager=off -c "
WITH latest_background AS (
  SELECT DISTINCT ON (
    CASE WHEN kind IN ('relationship_candidates','relationship_candidates_signal')
      THEN 'relationship_candidates' ELSE kind END,
    tenant,target
  ) kind,tenant,target,state,attempt,retries,last_error,created_at,job_id
  FROM json_schema.background_jobs
  WHERE namespace='$warehouse'
  ORDER BY
    CASE WHEN kind IN ('relationship_candidates','relationship_candidates_signal')
      THEN 'relationship_candidates' ELSE kind END,
    tenant,target,created_at DESC,job_id DESC
)
SELECT kind,target,attempt,retries,last_error
FROM latest_background
WHERE state='failed'
ORDER BY kind,target;" >&2
    exit 1
  fi
  if [ "$schema_pending" -eq 0 ] && [ "$field_pending" -eq 0 ] && [ "$count_summary_pending" -eq 0 ] && [ "$count_summary_ready" -eq 1 ] && [ "$schemas" -eq 29 ] && \
    { [ "$metadata_only" = 1 ] || { [ "$field_complete" -eq 29 ] && [ "$coverage_relationship_complete" -eq 29 ] && [ "$background_pending" -eq 0 ]; }; }; then
    break
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "volume V1 metadata did not become fully ready inside ${ready_timeout}s" >&2
    exit 1
  fi
  sleep 30
done

metadata_elapsed_ms=$(( (metadata_elapsed_offset + $(date +%s) - metadata_started) * 1000 ))
phase_log="$results/field-value-phases.log"
: >"$phase_log"
phase_containers=("$service")
if [ "$field_value_extra_hosts" -gt 0 ]; then
  for n in $(seq 1 "$field_value_extra_hosts"); do
    phase_containers+=("$field_value_prefix-$n")
  done
fi
for phase_container in "${phase_containers[@]}"; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$phase_container" 2>/dev/null || true)" = true ]; then
    docker logs "$phase_container" 2>&1 | grep 'field-value grouped phase;' >>"$phase_log" || true
  fi
done
phase_summary=$(awk '
  /field-value grouped phase;/ {
    phase = ""; success = ""; elapsed_ms = 0; source_bytes = 0; output_bytes = 0
    source_read_ms = 0; extract_ms = 0; occurrence_write_ms = 0; posting_write_ms = 0; finish_ms = 0
    for (i = 1; i <= NF; i++) {
      split($i, item, "=")
      if (item[1] == "phase") phase = item[2]
      if (item[1] == "success") success = item[2]
      if (item[1] == "elapsed_ms") elapsed_ms = item[2]
      if (item[1] == "declared_source_bytes") source_bytes = item[2]
      if (item[1] == "output_bytes") output_bytes = item[2]
      if (item[1] == "source_read_ms") source_read_ms = item[2]
      if (item[1] == "extract_ms") extract_ms = item[2]
      if (item[1] == "occurrence_write_ms") occurrence_write_ms = item[2]
      if (item[1] == "posting_write_ms") posting_write_ms = item[2]
      if (item[1] == "finish_ms") finish_ms = item[2]
    }
    if (phase == "group_stage") {
      if (success == "true") {
        stage_ok++; stage_ms += elapsed_ms
        stage_source_bytes += source_bytes
        stage_output_bytes += output_bytes
        stage_source_read_ms += source_read_ms
        stage_extract_ms += extract_ms
        stage_occurrence_write_ms += occurrence_write_ms
        stage_posting_write_ms += posting_write_ms
        stage_finish_ms += finish_ms
      } else stage_failed++
    }
    if (phase == "group_publish") {
      if (success == "true") {
        publish_ok++; publish_ms += elapsed_ms
        publish_source_bytes += source_bytes
        publish_output_bytes += output_bytes
      } else publish_failed++
    }
  }
  END {
    printf "%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n",
      stage_ok, stage_failed, stage_ms, stage_source_bytes, stage_output_bytes,
      stage_source_read_ms, stage_extract_ms, stage_occurrence_write_ms, stage_posting_write_ms, stage_finish_ms,
      publish_ok, publish_failed, publish_ms, publish_source_bytes, publish_output_bytes
  }
' "$phase_log")
IFS=$'\t' read -r phase_stage_ok phase_stage_failed phase_stage_ms phase_stage_source_bytes phase_stage_output_bytes \
  phase_stage_source_read_ms phase_stage_extract_ms phase_stage_occurrence_write_ms phase_stage_posting_write_ms phase_stage_finish_ms \
  phase_publish_ok phase_publish_failed phase_publish_ms phase_publish_source_bytes phase_publish_output_bytes <<<"$phase_summary"
jq -n \
  --arg protocol constructdb-volume-v1-metadata-readiness-v4 \
  --arg field_value_generation "$field_value_table" \
  --argjson metadata_only "$metadata_only" \
  --argjson schema_hosts "$schema_hosts" \
  --argjson field_value_extra_hosts "$field_value_extra_hosts" \
  --argjson field_value_host_workers "$field_value_host_workers" \
  --argjson schema_pending "$schema_pending" \
  --argjson field_pending "$field_pending" \
  --argjson field_complete "$field_complete" \
  --argjson field_collections_started "$field_collections_started" \
  --argjson field_source_files_covered "$field_source_files_covered" \
  --argjson field_records_covered "$field_records_covered" \
  --argjson field_active "$field_active" \
  --argjson count_summary_pending "$count_summary_pending" \
  --argjson count_summary_ready "$count_summary_ready" \
  --argjson background_pending "$background_pending" \
  --argjson background_failed "${background_failed:-0}" \
  --argjson population_verified_schemas "$schemas" \
  --argjson elapsed_ms "$metadata_elapsed_ms" \
  --argjson phase_stage_ok "$phase_stage_ok" \
  --argjson phase_stage_failed "$phase_stage_failed" \
  --argjson phase_stage_ms "$phase_stage_ms" \
  --argjson phase_stage_source_bytes "$phase_stage_source_bytes" \
  --argjson phase_stage_output_bytes "$phase_stage_output_bytes" \
  --argjson phase_stage_source_read_ms "$phase_stage_source_read_ms" \
  --argjson phase_stage_extract_ms "$phase_stage_extract_ms" \
  --argjson phase_stage_occurrence_write_ms "$phase_stage_occurrence_write_ms" \
  --argjson phase_stage_posting_write_ms "$phase_stage_posting_write_ms" \
  --argjson phase_stage_finish_ms "$phase_stage_finish_ms" \
  --argjson phase_publish_ok "$phase_publish_ok" \
  --argjson phase_publish_failed "$phase_publish_failed" \
  --argjson phase_publish_ms "$phase_publish_ms" \
  --argjson phase_publish_source_bytes "$phase_publish_source_bytes" \
  --argjson phase_publish_output_bytes "$phase_publish_output_bytes" \
  --argjson coverage_relationship_complete "$coverage_relationship_complete" \
  '{protocol:$protocol,metadata_only:($metadata_only == 1),schema_hosts:$schema_hosts,field_value_generation:$field_value_generation,field_value_extra_hosts:$field_value_extra_hosts,field_value_host_workers:$field_value_host_workers,schema_pending:$schema_pending,field_pending:$field_pending,field_complete:$field_complete,field_collections_started:$field_collections_started,field_source_files_covered:$field_source_files_covered,field_records_covered:$field_records_covered,field_active:$field_active,count_summary_pending:$count_summary_pending,count_summary_ready:$count_summary_ready,coverage_relationship_complete:$coverage_relationship_complete,background_pending:$background_pending,background_failed:$background_failed,population_verified_schemas:$population_verified_schemas,elapsed_ms:$elapsed_ms,field_value_phases:{log:"field-value-phases.log",stage:{succeeded:$phase_stage_ok,failed:$phase_stage_failed,elapsed_ms:$phase_stage_ms,source_bytes:$phase_stage_source_bytes,output_bytes:$phase_stage_output_bytes,source_read_ms:$phase_stage_source_read_ms,extract_ms:$phase_stage_extract_ms,occurrence_write_ms:$phase_stage_occurrence_write_ms,posting_write_ms:$phase_stage_posting_write_ms,finish_ms:$phase_stage_finish_ms},publish:{succeeded:$phase_publish_ok,failed:$phase_publish_failed,elapsed_ms:$phase_publish_ms,source_bytes:$phase_publish_source_bytes,output_bytes:$phase_publish_output_bytes}}}' \
  >"$results/metadata.json"

if [ "$metadata_only" = 1 ]; then
  jq . "$results/metadata.json"
  exit 0
fi

mkdir -p "$results/bin"
if [ "$client_mode" = docker ]; then
  docker build --build-arg "COLLECTIONS_IMAGE=$image" -t "$client_image" \
    -f "$root_dir/tests/lakecontract/Dockerfile.volume-question" "$root_dir"
  docker run --rm --network "$network" \
    -v "$dataset:/volume-dataset:ro" -v "$results:/volume-results" \
    "$client_image" \
    --dataset /volume-dataset \
    --endpoint "http://${service}:8080" \
    --token "$token" \
    --request-timeout 2m \
    --output /volume-results/questions.json
else
  go build -o "$results/bin/volume-question" "$root_dir/cmd/volume-question"
  "$results/bin/volume-question" \
    --dataset "$dataset" \
    --endpoint "http://127.0.0.1:${port}" \
    --token "$token" \
    --request-timeout 2m \
    --output "$results/questions.json"
fi
jq '{passed,passed_trials,trials,elapsed_ms}' "$results/questions.json"
