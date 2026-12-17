#!/bin/bash
set -euo pipefail

: "${P4_BUCKET:?P4_BUCKET is required}"
: "${P4_REGION:?P4_REGION is required}"
: "${P4_HOST_IP:?P4_HOST_IP is required}"

case "${P4_FIELDVALUE_FV1_ONLY:-0}" in 0|1) ;; *) echo 'P4_FIELDVALUE_FV1_ONLY must be 0 or 1' >&2; exit 2 ;; esac
case "${P4_FIELDVALUE_FV2_ONLY:-0}" in 0|1) ;; *) echo 'P4_FIELDVALUE_FV2_ONLY must be 0 or 1' >&2; exit 2 ;; esac
case "${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0}" in 0|1) ;; *) echo 'P4_FIELDVALUE_FV2_CAPACITY_ONLY must be 0 or 1' >&2; exit 2 ;; esac
case "${P4_FIELDVALUE_FV2_SKEW_ONLY:-0}" in 0|1) ;; *) echo 'P4_FIELDVALUE_FV2_SKEW_ONLY must be 0 or 1' >&2; exit 2 ;; esac
case "${P4_FIELDVALUE_FV3_ONLY:-0}" in 0|1) ;; *) echo 'P4_FIELDVALUE_FV3_ONLY must be 0 or 1' >&2; exit 2 ;; esac
if { [ "${P4_FIELDVALUE_FV1_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV2_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV2_SKEW_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV3_ONLY:-0}" = "1" ]; } && { [ "${P4_ARTIFACT_RECLAIM_ONLY:-0}" = "1" ] || [ -n "${P4_RETAINED_WAREHOUSE:-}" ] || [ "${P4_MATCHING_DIAGNOSTIC:-0}" = "1" ]; }; then
  echo 'field-value-only mode cannot be combined with another targeted mode' >&2
  exit 2
fi
if [ $((${P4_FIELDVALUE_FV1_ONLY:-0} + ${P4_FIELDVALUE_FV2_ONLY:-0} + ${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0} + ${P4_FIELDVALUE_FV2_SKEW_ONLY:-0} + ${P4_FIELDVALUE_FV3_ONLY:-0})) -gt 1 ]; then
  echo 'field-value targeted modes are mutually exclusive' >&2
  exit 2
fi

cd /opt/json-storage-p4/source

postgres_image='postgres:16-alpine@sha256:721873c34ceb9f8d8fc265984940dc982404c105f19ad51be9fdc5970a6080ea'
catalog_image='quay.io/lakekeeper/catalog:v0.14.0@sha256:de87eaca929f208ec0ea4594706d3d70cec50620b62fea07c17e18fdb1a4c592'
network='json-storage-p4'
postgres='json-storage-p4-postgres'
catalog='json-storage-p4-catalog'
volume='json-storage-p4-postgres'

docker network inspect "$network" >/dev/null 2>&1 || docker network create "$network" >/dev/null
docker volume inspect "$volume" >/dev/null 2>&1 || docker volume create "$volume" >/dev/null
docker rm -f "$catalog" "$postgres" >/dev/null 2>&1 || true

docker run -d --name "$postgres" --network "$network" \
  --cpus 0.5 --memory 512m \
  -p 5432:5432 \
  -e POSTGRES_USER=lake \
  -e POSTGRES_PASSWORD=lake-p4-isolated-test \
  -e POSTGRES_DB=lake \
  -v "$volume:/var/lib/postgresql/data" \
  "$postgres_image" >/dev/null

for _ in $(seq 1 60); do
  if docker exec "$postgres" pg_isready -U lake -d lake >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker exec "$postgres" pg_isready -U lake -d lake >/dev/null

catalog_pg='postgresql://lake:lake-p4-isolated-test@json-storage-p4-postgres:5432/lake'
setup_log=/opt/json-storage-p4/setup.log
build_log=/opt/json-storage-p4/build.log
if ! docker run --rm --network "$network" \
  -e LAKEKEEPER__PG_DATABASE_URL_READ="$catalog_pg" \
  -e LAKEKEEPER__PG_DATABASE_URL_WRITE="$catalog_pg" \
  -e LAKEKEEPER__PG_ENCRYPTION_KEY='isolated-p4-not-a-production-key' \
  -e LAKEKEEPER__AUTHZ_BACKEND=allowall \
  "$catalog_image" migrate >"$setup_log" 2>&1; then
  tail -200 "$setup_log"
  exit 1
fi

docker run -d --name "$catalog" --network "$network" \
  --cpus 1 --memory 768m \
  -p 8181:8181 \
  -e LAKEKEEPER__PG_DATABASE_URL_READ="$catalog_pg" \
  -e LAKEKEEPER__PG_DATABASE_URL_WRITE="$catalog_pg" \
  -e LAKEKEEPER__PG_ENCRYPTION_KEY='isolated-p4-not-a-production-key' \
  -e LAKEKEEPER__AUTHZ_BACKEND=allowall \
  -e LAKEKEEPER__ENABLE_AWS_SYSTEM_CREDENTIALS=true \
  -e LAKEKEEPER__S3_ENABLE_DIRECT_SYSTEM_CREDENTIALS=true \
  -e AWS_REGION="$P4_REGION" \
  -e AWS_DEFAULT_REGION="$P4_REGION" \
  "$catalog_image" serve >/dev/null

for _ in $(seq 1 60); do
  if docker exec "$catalog" /home/nonroot/lakekeeper healthcheck >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker exec "$catalog" /home/nonroot/lakekeeper healthcheck >/dev/null

build_args=()
if [ "${P4_FIELDVALUE_FV1_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV2_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV2_SKEW_ONLY:-0}" = "1" ] || [ "${P4_FIELDVALUE_FV3_ONLY:-0}" = "1" ]; then
  build_args+=(--build-arg LAKE_COMPACTOR_RACE=0)
fi
if ! docker build "${build_args[@]}" -f tests/lakecontract/Dockerfile -t json-storage-p4-runner:local . >"$build_log" 2>&1; then
  tail -200 "$build_log"
  exit 1
fi

s3_origin="https://s3.${P4_REGION}.amazonaws.com"
result_kind='p4-external-scale'
if [ -n "${P4_RETAINED_WAREHOUSE:-}" ]; then
  result_kind='p4-external-retained'
fi
if [ "${P4_MATCHING_DIAGNOSTIC:-0}" = "1" ]; then
  result_kind="${result_kind}-matching-diagnostic"
fi
if [ "${P4_ARTIFACT_RECLAIM_ONLY:-0}" = "1" ]; then
  result_kind='p4-external-artifact-reclaim'
fi
if [ "${P4_FIELDVALUE_FV1_ONLY:-0}" = "1" ]; then
  result_kind='field-value-fv1'
fi
if [ "${P4_FIELDVALUE_FV2_ONLY:-0}" = "1" ]; then
  result_kind='field-value-fv2'
fi
if [ "${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0}" = "1" ]; then
  result_kind='field-value-fv2-capacity'
fi
if [ "${P4_FIELDVALUE_FV2_SKEW_ONLY:-0}" = "1" ]; then
  result_kind='field-value-fv2-skew'
fi
if [ "${P4_FIELDVALUE_FV3_ONLY:-0}" = "1" ]; then
  result_kind='field-value-fv3'
fi
result="/opt/json-storage-p4/${result_kind}-$(date -u +%Y%m%dT%H%M%SZ).log"

run_phase() {
  phase=$1
  cpus=$2
  memory=$3
  timeout=$4
  test_name=$5
  shift 5
  echo "P4_PHASE_START name=${phase} cpus=${cpus} memory=${memory} test=${test_name}" | tee -a "$result"
  set +e
  docker run --rm --name "json-storage-p4-${phase}" --network host \
    --cpus "$cpus" --memory "$memory" --memory-swap "$memory" \
    -e LAKE_INTEGRATION=1 \
    -e LAKE_P4_EXTERNAL=1 \
    -e LAKE_P4_EXTERNAL_BOUNDARY=separate-host \
    -e LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions \
    -e LAKE_TEST_CATALOG_ORIGIN="http://${P4_HOST_IP}:8181" \
    -e LAKE_TEST_BUCKET_ORIGIN="$s3_origin" \
    -e LAKE_TEST_STORAGE_PROFILE_ENDPOINT="$s3_origin" \
    -e LAKE_TEST_CONTROL_DSN="postgres://lake:lake-p4-isolated-test@${P4_HOST_IP}:5432/lake?sslmode=disable" \
    -e LAKE_TEST_BUCKET="$P4_BUCKET" \
    -e LAKE_TEST_S3_REGION="$P4_REGION" \
    -e LAKE_TEST_S3_FLAVOR=aws \
    -e AWS_REGION="$P4_REGION" \
    -e AWS_DEFAULT_REGION="$P4_REGION" \
    "$@" \
    json-storage-p4-runner:local \
    -test.run "^${test_name}$" -test.count=1 -test.v -test.timeout "$timeout" \
    2>&1 | tee -a "$result"
  phase_status=${PIPESTATUS[0]}
  set -e
  echo "P4_PHASE_END name=${phase} status=${phase_status}" | tee -a "$result"
  return "$phase_status"
}

status=0
run_fieldvalue_capacity() {
  capacity_phase=$1
  capacity_label=$2
  run_phase "field-value-${capacity_phase}-capacity-one" 2 2g 15m TestLakeFieldValueFV2CapacityArm \
    -e FIELDVALUE_FV2_CAPACITY=1 \
    -e FIELDVALUE_FV2_CAPACITY_WORKERS=1 || status=$?
  if [ "$status" -eq 0 ]; then
    docker update --cpus 1 "$postgres" >/dev/null
    docker update --cpus 2 "$catalog" >/dev/null
    run_phase "field-value-${capacity_phase}-capacity-two" 4 4g 15m TestLakeFieldValueFV2CapacityArm \
      -e FIELDVALUE_FV2_CAPACITY=1 \
      -e FIELDVALUE_FV2_CAPACITY_WORKERS=2 || status=$?
  fi
  if [ "$status" -eq 0 ]; then
    baseline_rate=$(sed -n 's/.*FV2_CAPACITY_RESULT workers=1.*records_per_second=\([0-9.]*\).*/\1/p' "$result" | tail -1)
    added_rate=$(sed -n 's/.*FV2_CAPACITY_RESULT workers=2.*records_per_second=\([0-9.]*\).*/\1/p' "$result" | tail -1)
    if [ -z "$baseline_rate" ] || [ -z "$added_rate" ]; then
      echo "${capacity_label} dual-table real-S3 capacity rates were not reported" | tee -a "$result"
      status=1
    else
      ratio=$(awk -v baseline="$baseline_rate" -v added="$added_rate" 'BEGIN { printf "%.6f", added / baseline }')
      echo "${capacity_label}_CAPACITY_COMPARISON baseline_records_per_second=${baseline_rate} added_records_per_second=${added_rate} ratio=${ratio} required=1.500000" | tee -a "$result"
      if ! awk -v ratio="$ratio" 'BEGIN { exit !(ratio >= 1.5) }'; then
        status=1
      fi
    fi
  fi
}

if [ "${P4_FIELDVALUE_FV1_ONLY:-0}" = "1" ]; then
  run_phase field-value-fv1 2 4g 15m TestLakeFieldValueFV1Mutation \
    -e FIELDVALUE_FV1_ICEBERG=1 || status=$?
elif [ "${P4_FIELDVALUE_FV2_ONLY:-0}" = "1" ]; then
  run_phase field-value-fv2 2 4g 15m TestLakeFieldValueFV2AutonomousLifecycle \
    -e FIELDVALUE_FV2_ICEBERG=1 || status=$?
elif [ "${P4_FIELDVALUE_FV2_CAPACITY_ONLY:-0}" = "1" ]; then
  run_fieldvalue_capacity fv2 FV2
elif [ "${P4_FIELDVALUE_FV2_SKEW_ONLY:-0}" = "1" ]; then
  run_phase field-value-fv2-skew 4 4g 15m TestLakeFieldValueFV2HotShard \
    -e FIELDVALUE_FV2_HOT_SHARD=1 || status=$?
elif [ "${P4_FIELDVALUE_FV3_ONLY:-0}" = "1" ]; then
  run_fieldvalue_capacity fv3 FV3
  if [ "$status" -eq 0 ]; then
    run_phase field-value-fv3-large-catalog 2 2g 15m TestLakeFieldValueFV3LargeCatalogNomination \
      -e FIELDVALUE_FV3_LARGE_CATALOG=1 || status=$?
  fi
elif [ "${P4_ARTIFACT_RECLAIM_ONLY:-0}" = "1" ]; then
  run_phase artifact-reclaim-only 2 2g 10m TestLakeProjectionArtifactReclamation || status=$?
elif [ -n "${P4_RETAINED_WAREHOUSE:-}" ]; then
  run_phase retained 4 4g 45m TestLakeP4ExternalHostRetainedCompletion \
    -e LAKE_P4_RETAINED_WAREHOUSE="$P4_RETAINED_WAREHOUSE" \
    -e LAKE_P4_MATCHING_DIAGNOSTIC="${P4_MATCHING_DIAGNOSTIC:-0}" || status=$?
elif [ "${P4_MATCHING_DIAGNOSTIC:-0}" = "1" ]; then
  run_phase matching-diagnostic 4 4g 45m TestLakeP4ExternalHostPreCompaction \
    -e LAKE_P4_MATCHING_DIAGNOSTIC=1 || status=$?
else
  run_phase publish 4 4g 45m TestLakeP4ExternalHostPreCompaction || status=$?
  retained_warehouse=$(sed -n 's/.*p4_external_automatic_maintenance.*warehouse=\([^ ]*\).*/\1/p' "$result" | tail -1)
  if [ "$status" -eq 0 ] && [ -z "$retained_warehouse" ]; then
    echo 'P4 retained warehouse was not reported by the publication phase' | tee -a "$result"
    status=1
  fi
  if [ "$status" -eq 0 ]; then
    run_phase large-query 2 2g 20m TestLakeP4ExternalLargeQuery \
      -e LAKE_P4_EXTERNAL_LARGE_QUERY=1 \
      -e LAKE_P4_RETAINED_WAREHOUSE="$retained_warehouse" || status=$?
  fi
  if [ "$status" -eq 0 ]; then
    run_phase replica-one 2 2g 25m TestLakeP4ExternalReplicaArm \
      -e LAKE_P4_EXTERNAL_REPLICA=1 \
      -e LAKE_P4_RESOURCE_READERS=1 \
      -e LAKE_P4_RETAINED_WAREHOUSE="$retained_warehouse" || status=$?
  fi
  if [ "$status" -eq 0 ]; then
    run_phase replica-two 4 4g 25m TestLakeP4ExternalReplicaArm \
      -e LAKE_P4_EXTERNAL_REPLICA=1 \
      -e LAKE_P4_RESOURCE_READERS=2 \
      -e LAKE_P4_RETAINED_WAREHOUSE="$retained_warehouse" || status=$?
  fi
  if [ "$status" -eq 0 ]; then
    baseline_qps=$(sed -n 's/.*P4_EXTERNAL_REPLICA_RESULT.*readers=1.*throughput_qps=\([0-9.]*\).*/\1/p' "$result" | tail -1)
    added_qps=$(sed -n 's/.*P4_EXTERNAL_REPLICA_RESULT.*readers=2.*throughput_qps=\([0-9.]*\).*/\1/p' "$result" | tail -1)
    if [ -z "$baseline_qps" ] || [ -z "$added_qps" ]; then
      echo 'P4 replica throughput results were not reported' | tee -a "$result"
      status=1
    else
      ratio=$(awk -v baseline="$baseline_qps" -v added="$added_qps" 'BEGIN { printf "%.6f", added / baseline }')
      echo "P4_EXTERNAL_REPLICA_COMPARISON baseline_qps=${baseline_qps} added_qps=${added_qps} ratio=${ratio} required=1.500000" | tee -a "$result"
      if ! awk -v ratio="$ratio" 'BEGIN { exit !(ratio >= 1.5) }'; then
        status=1
      fi
    fi
  fi
  if [ "$status" -eq 0 ]; then
    run_phase artifact-reclaim 2 2g 10m TestLakeP4ExternalArtifactReclamation \
      -e LAKE_P4_EXTERNAL_ARTIFACT_RECLAIM=1 \
      -e LAKE_P4_RETAINED_WAREHOUSE="$retained_warehouse" || status=$?
  fi
fi

/usr/bin/aws s3 cp "$result" "s3://${P4_BUCKET}/qualification-results/$(basename "$result")" --only-show-errors
echo "P4_RESULT_S3=s3://${P4_BUCKET}/qualification-results/$(basename "$result")"
exit "$status"
