import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.iceberg.spark.Spark3Util;
import static org.apache.spark.sql.functions.*;

public final class CountProbe {
    static final class Metrics extends SparkListener {
        final AtomicLong spill = new AtomicLong();
        final AtomicLong bytes = new AtomicLong();
        final AtomicLong rows = new AtomicLong();
        final AtomicLong cpu = new AtomicLong();
        final AtomicLong shuffle = new AtomicLong();

        @Override public void onTaskEnd(SparkListenerTaskEnd task) {
            var metrics = task.taskMetrics();
            if (metrics == null) return;
            spill.addAndGet(metrics.diskBytesSpilled());
            bytes.addAndGet(metrics.inputMetrics().bytesRead());
            rows.addAndGet(metrics.inputMetrics().recordsRead());
            cpu.addAndGet(metrics.executorCpuTime());
            shuffle.addAndGet(metrics.shuffleWriteMetrics().bytesWritten());
        }

        void report(String phase, long start) {
            System.out.printf("COUNT_METRICS phase=%s ms=%d spill_bytes=%d input_bytes=%d input_rows=%d executor_cpu_ms=%d shuffle_bytes=%d%n",
                phase, (System.nanoTime()-start)/1000000, spill.getAndSet(0), bytes.getAndSet(0),
                rows.getAndSet(0), cpu.getAndSet(0)/1000000, shuffle.getAndSet(0));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].matches("spark_probe_[a-z0-9_]+"))
            throw new IllegalArgumentException("Expected an isolated namespace and test arm");
        SparkSession spark = SparkSession.builder().appName("ConstructDB count qualification").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        Metrics metrics = new Metrics();
        spark.sparkContext().addSparkListener(metrics);
        String destination = "lake." + args[0];
        try {
            spark.sql("CREATE NAMESPACE " + destination);
            if (args[1].equals("counts")) {
                full(spark, destination, metrics);
            } else {
                throw new IllegalArgumentException("Invalid arm");
            }
        } finally {
            spark.stop();
        }
    }

    static Dataset<Row> source(SparkSession spark) throws Exception {
        JsonNode entry = new ObjectMapper().readTree(new File("/tmp/retained-entry.json"));
        JsonNode source = entry.required("Source");
        JsonNode coverage = source.required("coverage");
        JsonNode input = source.required("occurrences");
        String table = "lake.fieldvalue.occurrences_v2_s0005";
        var actual = Spark3Util.loadIcebergTable(spark, table);
        String snapshot = input.required("snapshot").asText();
        if (!actual.uuid().toString().equals(input.required("table_uuid").asText()) ||
            !snapshot.equals("3282839878873216029") || actual.snapshot(Long.parseLong(snapshot)) == null)
            throw new IllegalStateException("Retained reference identity mismatch");
        System.out.println("COUNT_SOURCE uuid=" + actual.uuid() + " snapshot=" + snapshot);
        return spark.sql("SELECT * FROM " + table + " VERSION AS OF " + Long.parseLong(snapshot))
            .where(col("tenant").equalTo(coverage.required("tenant").asText())
                .and(col("namespace").equalTo(coverage.required("namespace").asText()))
                .and(col("collection").equalTo(coverage.required("collection").asText()))
                .and(col("digest_key_id").equalTo(coverage.required("digest_key_id").asText())))
            .withColumn("occurrence_count", when(
                col("table_uuid").equalTo(coverage.required("source").required("table_uuid").asText())
                .and(col("source_snapshot").notEqual(""))
                .and(col("extraction_version").equalTo(coverage.required("extraction_version").asText()))
                .and(col("normalization_version").equalTo(coverage.required("normalization_version").asText())),
                col("occurrence_count")).otherwise(expr("raise_error('wrong occurrence origin')")))
            .select("field_id","value_type","record_id","value_digest","known_noise","occurrence_count");
    }

    static void full(SparkSession spark, String destination, Metrics metrics) throws Exception {
        long start = System.nanoTime();
        // Pin just the unaggregated occurrence columns on executor disk.
        // Both algorithms see the identical input. All source I/O and cache
        // creation are inside the build timer. No reducer output is cached
        // as the independent distinct-aggregate reference.
        Dataset<Row> input = source(spark).persist(org.apache.spark.storage.StorageLevel.DISK_ONLY());
        try {
            new CountReduction(spark).build(input, destination);
            metrics.report("build", start);
            start = System.nanoTime();
            audit(spark, input, destination);
        } finally {
            input.unpersist(true);
        }
        Row totals = spark.sql("SELECT sum(occurrences),sum(memberships),sum(distinct_values) FROM " +
            destination + ".field_counts").first();
        if (totals.getLong(0)!=16777216 || totals.getLong(1)!=14680064 || totals.getLong(2)!=3670024)
            throw new IllegalStateException("Incorrect retained population " + totals);
        metrics.report("audit", start);
        System.out.println("PROBE_PASS exact_values_and_fields=true totals=" + totals + " namespace=" + destination);
    }

    // Independent reference uses distinct aggregates directly on source rows,
    // including duplicates distributed across files. Compare bags in both directions.
    static void audit(SparkSession spark, Dataset<Row> input, String destination) {
        input.createOrReplaceTempView("oracle_input");
        Dataset<Row> expected = spark.sql("""
            SELECT field_id, value_type, value_digest, count(DISTINCT record_id) memberships,
                   sum(occurrence_count) occurrences, known_noise
            FROM oracle_input GROUP BY field_id, value_type, value_digest, known_noise
            """);
        Dataset<Row> actual = spark.table(destination + ".value_counts");
        equalRows(expected, actual, "values");
        actual.createOrReplaceTempView("verified_values");
        Dataset<Row> fields = spark.sql("""
            WITH parents AS (
                SELECT field_id,value_type,record_id,count(DISTINCT value_digest) n
                FROM oracle_input GROUP BY field_id,value_type,record_id
            ), widths AS (
                SELECT field_id,value_type,count(*) keyed_records,max(n) max_values_per_record
                FROM parents GROUP BY field_id,value_type
            )
            SELECT field_id,value_type,keyed_records,sum(occurrences),sum(memberships),count(*),
                   sum(if(memberships>1,1L,0L)),max(memberships),max_values_per_record
            FROM verified_values JOIN widths USING(field_id,value_type)
            GROUP BY field_id,value_type,keyed_records,max_values_per_record
            """);
        equalRows(fields, spark.table(destination + ".field_counts"), "fields");
    }

    static void equalRows(Dataset<Row> expected, Dataset<Row> actual, String kind) {
        // A single signed multiset difference avoids evaluating both sides twice.
        var diff = expected.withColumn("balance",lit(1L))
            .union(actual.withColumn("balance",lit(-1L)));
        if (!diff.groupBy(java.util.Arrays.stream(expected.columns()).map(org.apache.spark.sql.functions::col)
                .toArray(org.apache.spark.sql.Column[]::new))
            .agg(sum("balance").alias("net")).filter("net <> 0").isEmpty())
            throw new IllegalStateException("Mismatched " + kind);
    }
}
