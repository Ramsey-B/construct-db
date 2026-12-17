import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

public final class ChangeProbe {
    // Two independent physical files contain the same parent/value key.
    // A single parent has 32,768 distinct values and is deleted. One value
    // loses its only occurrence, another keeps membership but changes frequency.
    private static Dataset<Row> fixture(SparkSession spark, String query) {
        return spark.sql("""
            SELECT 'path-a' field_id,'string' value_type,cast(parent AS string) record_id,
                   sha2(cast(item AS string),256) value_digest,false known_noise,cast(n AS bigint) occurrence_count
            FROM (
            """ + query + ")");
    }

    public static void main(String[] args) throws Exception {
        if (args.length!=2 || !args[0].matches("spark_probe_[a-z0-9_]+") || !args[1].equals("changes"))
            throw new IllegalArgumentException("Expected an isolated changes namespace");
        SparkSession spark = SparkSession.builder().appName("ConstructDB changed-parent qualification").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        var metrics = new CountProbe.Metrics();
        spark.sparkContext().addSparkListener(metrics);
        try {
            for (int unrelated : new int[]{100000,1000000})
                run(spark, metrics, "lake." + args[0] + "_" + unrelated, unrelated);
        } finally {
            spark.stop();
        }
    }

    private static void run(SparkSession spark, CountProbe.Metrics metrics, String root, int unrelated) throws Exception {
        String base = root + "_base";
        String next = root + "_next";
        spark.sql("CREATE NAMESPACE " + base);
        spark.sql("CREATE NAMESPACE " + next);
        long start = System.nanoTime();
        Dataset<Row> old = fixture(spark, """
            SELECT id parent,if(id<80,1,id) item,1 n FROM range(100)
            UNION ALL SELECT 99 parent,10000000+id item,1 n FROM range(32768)
            """);
        CountReduction.write(old, base + ".before_images");
        fixture(spark,"SELECT id parent,1 item,2 n FROM range(80)")
            .writeTo(base + ".before_images").append();
        CountReduction.write(fixture(spark, """
            SELECT id parent,if(id<30,1,20000000+id) item,4 n FROM range(99)
            UNION ALL SELECT 0 parent,20000001 item,1 n
            """), next + ".after_images");
        CountReduction.write(fixture(spark,
            "SELECT 100+id parent,if(id%10=0,1,100+id) item,1 n FROM range(" + unrelated + ")"),
            base + ".untouched");
        Dataset<Row> untouched = spark.table(base + ".untouched");
        Dataset<Row> before = spark.table(base + ".before_images");
        Dataset<Row> after = spark.table(next + ".after_images");
        Dataset<Row> original = untouched.union(before);
        new CountReduction(spark).build(original, base);
        CountChanges changes = new CountChanges(spark);
        changes.index(base);
        metrics.report("base_" + unrelated, start);
        start = System.nanoTime();
        String sparse = root + "_sparse";
        spark.sql("CREATE NAMESPACE " + sparse);
        // Same 100 parent IDs, now without the wide array on either side.
        // One new reference hits a previously unrelated singleton and
        // another hits a shared value. Also vary an existing frequency.
        Dataset<Row> smallBefore = before.filter("record_id <> '99'").union(
            fixture(spark, "SELECT 99 parent,99 item,1 n"));
        CountReduction.write(smallBefore, sparse + ".before_images");
        CountReduction.write(fixture(spark, """
            SELECT id parent, CASE WHEN id<80 THEN 1 WHEN id=80 THEN 101
                WHEN id=81 THEN 1 ELSE 30000000+id END item,2 n FROM range(100)
            """), sparse + ".after_images");
        // Use a separate baseline so the sparse replacement also supplies
        // the complete previous parent, including its last value.
        String smallBase = sparse + "_base";
        spark.sql("CREATE NAMESPACE " + smallBase);
        var sparseBefore = spark.table(sparse + ".before_images");
        var sparseAfter = spark.table(sparse + ".after_images");
        new CountReduction(spark).build(untouched.union(sparseBefore), smallBase);
        changes.index(smallBase);
        metrics.report("sparse_base_" + unrelated, start);
        check(spark, metrics, changes, smallBase, sparse, untouched, sparseBefore, sparseAfter, unrelated, "sparse");
        check(spark, metrics, changes, base, next, untouched, before, after, unrelated, "wide");
    }

    // The node counters include all clients of this local MinIO instance.
    // They expose read-ahead and metadata GETs omitted by Spark task metrics.
    private record Reads(long gets, long bytes) {
        static Reads sample() throws Exception {
            var connection = java.net.URI.create("http://objects:9000/minio/metrics/v3/api/requests")
                .toURL().openConnection();
            connection.setConnectTimeout(3000);
            connection.setReadTimeout(3000);
            long gets = -1, bytes = -1;
            try (var stream = connection.getInputStream()) {
                for (String line : new String(stream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\n")) {
                    if (line.startsWith("minio_api_requests_total{") && line.contains("name=\"GetObject\""))
                        gets = (long) Double.parseDouble(line.substring(line.lastIndexOf(' ')+1));
                    if (line.startsWith("minio_api_requests_traffic_sent_bytes{"))
                        bytes = (long) Double.parseDouble(line.substring(line.lastIndexOf(' ')+1));
                }
            }
            if (gets < 0 || bytes < 0) throw new IllegalStateException("Missing bucket counters");
            return new Reads(gets, bytes);
        }
    }

    private static void check(SparkSession spark, CountProbe.Metrics metrics, CountChanges changes,
            String base, String next, Dataset<Row> untouched, Dataset<Row> before, Dataset<Row> after,
            int unrelated, String shape) throws Exception {
        String tag = shape + "_" + unrelated;
        long prepared = System.nanoTime();
        var prior = spark.sql("SELECT sum(file_size_in_bytes),sum(record_count),sum(size(split_offsets)) FROM "
            + base + ".value_counts.files").first();
        metrics.report("prepare_" + tag, prepared);
        long start = System.nanoTime();
        changes.stage(before, after, next);
        metrics.report("delta_" + tag, start);
        var location = org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark, base + ".value_counts").location();
        spark.sparkContext().setLocalProperty(CountFileIO.REFRESH + ".root", location + "/");
        var initial = Reads.sample();
        start = System.nanoTime();
        spark.sparkContext().setLocalProperty(CountFileIO.REFRESH, tag);
        try {
            changes.refresh(base, next);
        } finally {
            spark.sparkContext().setLocalProperty(CountFileIO.REFRESH, null);
            spark.sparkContext().setLocalProperty(CountFileIO.REFRESH + ".root", null);
        }
        metrics.report("refresh_" + tag, start);
        var end = Reads.sample();
        System.out.printf("COUNT_IO test=%s prior_bytes=%s prior_rows=%s prior_groups=%s gets=%d sent_bytes=%d%n",
            tag, prior.get(0), prior.get(1), prior.get(2), end.gets-initial.gets, end.bytes-initial.bytes);
        start = System.nanoTime();
        changes.consolidate(base, next);
        metrics.report("consolidate_" + tag, start);

        start = System.nanoTime();
        CountProbe.audit(spark, untouched.union(after), next);
        CountProbe.audit(spark, untouched.union(before), base);
        long deltaRows = spark.table(next + ".changes").count();
        metrics.report("audit_" + tag, start);
        System.out.printf("PROBE_PASS unrelated=%d shape=%s changed_records=100 signed_rows=%d current=true previous=true%n",
            unrelated, shape, deltaRows);
    }
}
