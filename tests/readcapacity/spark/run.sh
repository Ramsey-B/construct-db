#!/usr/bin/env bash
# Finite, local Spark preparation screen over the retained synthetic mutation fork.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?usage: run.sh NEW_EVIDENCE_DIRECTORY}
mkdir "$out"
out=$(cd "$out" && pwd)
context=${SPARK_PROBE_DOCKER_CONTEXT:-colima-json-capacity}
project=constructdb-spark-probe
prefix="spark_probe_$(date +%s)"
spark_home=/opt/spark-4.1.2-bin-hadoop3
object_service=json-storage-count-stream-test-objects-1

docker() { command docker --context "$context" "$@"; }
compose() { docker compose --env-file /dev/null -p "$project" -f "$here/compose.yaml" --profile two "$@"; }
if [ -n "$(compose ps --all --quiet)" ]; then
    echo "Existing probe containers found. Use a stack with no active probe." >&2
    exit 1
fi
free_kib() { docker exec "$object_service" df -Pk /tmp | awk 'END {print $4}'; }
test "$(free_kib)" -gt 2411724
docker image inspect --format '{{.Id}}' constructdb-spark-preparation:4.1.2 > "$out/image-id.txt"
io_impl=org.apache.iceberg.aws.s3.S3FileIO
probe=PreparationProbe
warehouse=large_mutation_1795115366
deadline=300
sources=(PreparationProbe.java)
case ${SPARK_PROBE_ARM:-all} in
    counts|1_counts|2_counts|changes|count_audit)
        probe=CountProbe
        warehouse=trino_application
        deadline=600
        sources=(CountProbe.java CountReduction.java CountFileIO.java)
        io_impl=CountFileIO
        if [ "$SPARK_PROBE_ARM" = changes ]; then
            probe=ChangeProbe
            sources+=(ChangeProbe.java CountChanges.java)
        elif [ "$SPARK_PROBE_ARM" = count_audit ]; then
            probe=CountAudit
            sources+=(CountAudit.java)
            : "${COUNT_ONE_NAMESPACE:?set the saved one-worker namespace}"
            : "${COUNT_TWO_NAMESPACE:?set the saved two-worker namespace}"
        fi
        cp "$here/../large-mutation-spill-2026-11-18/retained-entry.json" "$out/"
        ;;
esac
for source in "${sources[@]}"; do
    openssl dgst -sha256 "$here/$source" >> "$out/source.sha256"
done
trap 'compose down --timeout 10' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cgroup() {
    docker exec "$1" sh -c 'cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.swap.current'
}

arm() {
    local workers=$1 cut=$2 phase=${1}_${2} driver worker_count attempt status=0
    local services=(spark-master driver worker1)
    if [ "$workers" -eq 2 ]; then services+=(worker2); fi
    compose up --detach --no-build "${services[@]}" > "$out/$phase-start.log" 2>&1
    driver=$(compose ps --quiet driver)
    for attempt in $(seq 1 40); do
        worker_count=$(docker exec "$driver" curl -fsS --max-time 3 http://spark-master:8080/json/ 2>/dev/null |
            python3 -c 'import json,sys; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null || true)
        if [ "$worker_count" = "$workers" ]; then break; fi
        sleep 1
    done
    if [ "$worker_count" != "$workers" ]; then
        compose logs --no-color > "$out/$phase-containers.log" 2>&1
        echo "Spark worker registration did not reach $workers" >&2
        return 1
    fi
    printf '%s\n' "$worker_count" > "$out/$phase-workers.txt"
    for source in "${sources[@]}"; do
        docker cp "$here/$source" "$driver:/tmp/$source"
    done
    if [ "$probe" = CountProbe ] || [ "$probe" = CountAudit ]; then
        docker cp "$out/retained-entry.json" "$driver:/tmp/retained-entry.json"
    fi
    docker exec "$driver" /bin/bash -c '
        set -e
        mkdir -p /tmp/probe-classes
        javac -proc:none --release 17 -cp "$SPARK_HOME/jars/*" -d /tmp/probe-classes /tmp/*.java
        jar cf /tmp/preparation-probe.jar -C /tmp/probe-classes .
    '
    local service
    for service in "${services[@]}"; do
        cgroup "$(compose ps --quiet "$service")" > "$out/$phase-$service-before.txt"
    done
    cgroup "$object_service" > "$out/$phase-bucket-before.txt"
    local disk
    disk=$(free_kib)
    test "$disk" -gt 524288
    printf '%s\n' "$disk" > "$out/$phase-disk-before.txt"
    local arguments=("${prefix}_$phase" "$cut")
    if [ "$probe" = CountAudit ]; then
        arguments=("$COUNT_ONE_NAMESPACE" "$COUNT_TWO_NAMESPACE")
    fi
    printf '%s\n' "${arguments[@]}" > "$out/$phase-inputs.txt"
    date +%s > "$out/$phase-wall-start.txt"
    # Capture a failed submit before errexit can tear down the cgroups.
    set +e
    docker exec -e AWS_REGION=us-east-1 "$driver" timeout "$deadline" "$spark_home/bin/spark-submit" \
        --class "$probe" --master spark://spark-master:7077 --driver-memory 1024m \
        --executor-memory 1024m --executor-cores 1 --total-executor-cores "$workers" \
        --conf spark.driver.host=driver --conf spark.driver.bindAddress=0.0.0.0 \
        --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=32 \
        --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
        --conf spark.scheduler.maxRegisteredResourcesWaitingTime=30s \
        --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
        --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
        --conf spark.sql.catalog.lake.type=rest \
        --conf spark.sql.catalog.lake.uri=http://catalog:8181/catalog \
        --conf spark.sql.catalog.lake.warehouse="$warehouse" \
        --conf spark.sql.catalog.lake.io-impl="$io_impl" \
        --conf spark.sql.catalog.lake.client.region=us-east-1 \
        --conf spark.sql.catalog.lake.s3.endpoint=http://objects:9000 \
        --conf spark.sql.catalog.lake.s3.path-style-access=true \
        --conf spark.sql.catalog.lake.s3.access-key-id=count-task-test \
        --conf spark.sql.catalog.lake.s3.secret-access-key=count-task-local-test \
        /tmp/preparation-probe.jar "${arguments[@]}" > "$out/$phase.log" 2>&1
    status=$?
    set -e
    printf '%s\n' "$status" > "$out/$phase.exit"
    date +%s > "$out/$phase-wall-end.txt"
    for service in "${services[@]}"; do
        cgroup "$(compose ps --quiet "$service")" > "$out/$phase-$service-after.txt"
        awk '($1=="oom_kill" && $2!=0){bad=1} END{exit (bad || $1!=0)}' "$out/$phase-$service-after.txt"
    done
    cgroup "$object_service" > "$out/$phase-bucket-after.txt"
    if [ "$probe" = ChangeProbe ]; then
        for service in worker1 worker2; do
            docker exec "$(compose ps --quiet "$service")" sh -c 'grep -h "^COUNT_RANGES " /tmp/spark-work/*/*/stdout || true' > "$out/$phase-$service-ranges.txt"
        done
    fi
    free_kib > "$out/$phase-disk-after.txt"
    compose logs --no-color > "$out/$phase-containers.log" 2>&1
    compose down --timeout 10 > "$out/$phase-stop.log" 2>&1
    test "$status" -eq 0
    if [ "$probe" = ChangeProbe ]; then
        python3 "$here/check-selective.py" "$out" > "$out/lookup.json"
    fi
    test "$(( $(cat "$out/$phase-wall-end.txt") - $(cat "$out/$phase-wall-start.txt") ))" -le "$deadline"
    rg '^PROBE_(PASS|EXACT) ' "$out/$phase.log"
}

case ${SPARK_PROBE_ARM:-all} in
    all)
        arm 1 before
        arm 2 before
        arm 2 after
        ;;
    1_before) arm 1 before ;;
    2_before) arm 2 before ;;
    2_after) arm 2 after ;;
    counts)
        arm 1 counts
        arm 2 counts
        ;;
    1_counts) arm 1 counts ;;
    2_counts) arm 2 counts ;;
    changes) arm 2 changes ;;
    count_audit) arm 2 count_audit ;;
    *) echo "Unknown probe arm: $SPARK_PROBE_ARM" >&2; exit 1 ;;
esac
