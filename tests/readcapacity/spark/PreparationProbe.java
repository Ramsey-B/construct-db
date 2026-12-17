import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public final class PreparationProbe {
    private static final String SOURCE =
        "lake.generic.c_15a2f514731f35d1331708559a962b3de74259d9812606352cc03c1a";
    private static final String TENANT = "large_mutation_1795115366";
    private static final long BEFORE = 1447213603352217672L;
    private static final long AFTER = 9223282745225923608L;
    private static final long COPIES = 524288L;
    private static final long ROWS = 6 * COPIES;

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].matches("spark_probe_[a-z0-9_]+")
            || !(args[1].equals("before") || args[1].equals("after"))) {
            throw new IllegalArgumentException("Expected an isolated probe namespace and a frozen cut");
        }
        SparkSession spark = SparkSession.builder().appName("ConstructDB preparation probe").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            prepare(spark, args[0], args[1].equals("after"));
        } finally {
            spark.stop();
        }
    }

    private static void prepare(SparkSession spark, String namespace, boolean after) throws Exception {
        long snapshot = after ? AFTER : BEFORE;
        String typed = "lake." + namespace + ".typed";
        String counts = "lake." + namespace + ".counts";
        String binding = " TBLPROPERTIES ('probe.source-snapshot' = '" + snapshot + "') ";
        spark.sql("CREATE NAMESPACE lake." + namespace);

        long start = System.nanoTime();
        spark.sql("CREATE TABLE " + typed + " USING iceberg" + binding + """
            AS SELECT record_id, revision, operation_id, content_hash, source_hash, source_bytes,
                      d.cost AS cost, d.label AS label, label_present,
                      d.prefix AS prefix, d.suffix AS suffix, d.name AS name, d.links AS links
            FROM (
                SELECT record_id, revision, operation_id, content_hash, sha2(raw_bytes, 256) AS source_hash,
                       length(raw_bytes) AS source_bytes,
                       array_contains(json_object_keys(decode(raw_bytes, 'UTF-8')), 'label') AS label_present,
                       from_json(decode(raw_bytes, 'UTF-8'),
                         'STRUCT<cost:BIGINT,label:STRING,prefix:STRING,suffix:STRING,name:STRING,
                          links:ARRAY<STRUCT<user:STRING,realm:STRING,enabled:BOOLEAN,team:STRING>>>',
                          map('mode','FAILFAST')) AS d
                FROM """ + " " + SOURCE + " VERSION AS OF " + snapshot
                + " WHERE tenant_id = '" + TENANT + "' AND collection_id = 'assets' AND NOT deleted)");
        long typedMs = elapsed(start);
        long countStart = System.nanoTime();
        spark.sql("CREATE TABLE " + counts + " USING iceberg" + binding + """
            AS SELECT entry.dimension AS dimension, entry.value AS value, count(*) AS parents
            FROM """ + " " + typed + " " + """
            LATERAL VIEW explode(concat(
              array(
                named_struct('dimension','cost','value',cast(cost AS STRING)),
                named_struct('dimension','label','value',
                  CASE WHEN NOT label_present THEN 'missing'
                       WHEN label IS NULL THEN 'null'
                       ELSE concat('string:',label) END)
              ),
              transform(array_distinct(links),
                link -> named_struct('dimension','link','value',to_json(link)))
            )) entries AS entry
            GROUP BY entry.dimension, entry.value
            """);
        long countsMs = elapsed(countStart);
        long validationStart = System.nanoTime();
        verify(spark, typed, counts, after);
        System.out.printf("PROBE_PASS cut=%s snapshot=%d rows=%d typed_ms=%d counts_ms=%d validation_ms=%d%n",
            after ? "after" : "before", snapshot, ROWS, typedMs, countsMs, elapsed(validationStart));
    }

    private static void verify(SparkSession spark, String typed, String counts, boolean after) throws Exception {
        BigInteger expectedSum = new BigInteger("4722366482869968699392");
        if (after) {
            expectedSum = expectedSum.add(BigInteger.valueOf(20));
        }
        Row summary = spark.sql("""
            SELECT count(*) AS rows, count(DISTINCT record_id) AS distinct_ids,
                   sum(cast(cost AS DECIMAL(38,0))) AS cost_sum, sum(source_bytes) AS source_bytes,
                   count_if(NOT (source_hash <=> content_hash) OR cost IS NULL OR links IS NULL) AS invalid,
                   count_if(exists(links, l -> l.enabled AND substring_index(l.team,'/',1)='g2')) AS witnesses
            FROM """ + " " + typed).first();
        require(summary.getLong(0) == ROWS && summary.getLong(1) == ROWS, "rows or distinct IDs");
        require(summary.getDecimal(2).toBigIntegerExact().equals(expectedSum), "integer sum");
        require(after || summary.getLong(3) == 775421952L, "initial raw bytes");
        require(summary.getLong(4) == 0, "raw checksums and typed values");
        require(summary.getLong(5) == COPIES, "same-member enabled/team filter");

        Map<String, Long> actual = new TreeMap<>();
        for (Row r : spark.sql("SELECT value, parents FROM " + counts + " WHERE dimension='label' LIMIT 8").collectAsList()) {
            actual.put(r.getString(0), r.getLong(1));
        }
        require(actual.equals(Map.of("string:A", COPIES, "string:B", COPIES + (after ? 4 : 0),
            "string:C", COPIES - (after ? 4 : 0), "string:D", COPIES, "null", COPIES,
            "missing", COPIES)), "label counts including null and missing");

        Map<String, Long> costs = new TreeMap<>();
        for (Row row : spark.sql("SELECT value, parents FROM " + counts + " WHERE dimension='cost' LIMIT 16").collectAsList()) {
            costs.put(row.getString(0), row.getLong(1));
        }
        Map<String, Long> expectedCosts = new TreeMap<>(Map.of(
            "9007199254740993", COPIES, "100", COPIES, "200", COPIES, "300", COPIES,
            "7", COPIES, "9", COPIES));
        if (after) {
            expectedCosts.put("100", COPIES - 4);
            expectedCosts.put("200", COPIES - 4);
            for (int i = 0; i < 4; i++) {
                expectedCosts.put(Integer.toString(101 + i), 1L);
                expectedCosts.put(Integer.toString(201 + i), 1L);
            }
        }
        require(costs.equals(expectedCosts), "exact integer value counts");

        Row links = spark.sql("SELECT count(*),sum(parents),count_if(parents=3),count_if(parents=1) FROM "
            + counts + " WHERE dimension='link'").first();
        long removed = after ? 12 : 0;
        require(links.getLong(0) == 5 * COPIES - removed && links.getLong(1) == 7 * COPIES - removed
            && links.getLong(2) == COPIES && links.getLong(3) == 4 * COPIES - removed,
            "distinct link parents and duplicate-child handling");

        if (after) {
            verifyMutationReceipts(spark, typed);
        }
        System.out.printf("PROBE_EXACT cut=%s count=%d sum=%s bytes=%d link_keys=%d link_parents=%d%n",
            after ? "after" : "before", ROWS, expectedSum, summary.getLong(3), links.getLong(0), links.getLong(1));
    }

    private static void verifyMutationReceipts(SparkSession spark, String typed) throws Exception {
        Map<String, ChangedRecord> expected = new TreeMap<>();
        var selected = new ArrayList<String>();
        for (int i = 0; i < 4; i++) {
            String suffix = digest("MD5", Integer.toString(i));
            String replace = "a2/" + suffix;
            String create = "large-mutation-new-" + i;
            selected.add(replace);
            selected.add(create);
            selected.add("a3/" + suffix);
            expected.put(replace, new ChangedRecord(2, mutationHash(101 + i)));
            expected.put(create, new ChangedRecord(1, mutationHash(201 + i)));
        }
        String predicate = "'" + String.join("','", selected) + "'";
        for (Row row : spark.sql("SELECT record_id,revision,content_hash FROM " + typed
                + " WHERE record_id IN (" + predicate + ") LIMIT 13").collectAsList()) {
            var actual = new ChangedRecord(row.getLong(1), row.getString(2));
            require(actual.equals(expected.remove(row.getString(0))), "changed revision, raw bytes, or deleted ID");
        }
        require(expected.isEmpty(), "missing changed record");
    }

    private record ChangedRecord(long revision, String contentHash) {}

    private static String mutationHash(int cost) throws Exception {
        return digest("SHA-256", "{\"cost\":" + cost + ",\"label\":\"B\",\"links\":[]}");
    }

    private static String digest(String algorithm, String value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance(algorithm)
            .digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static long elapsed(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private static void require(boolean condition, String description) {
        if (!condition) {
            throw new IllegalStateException("Exact fixture oracle disagrees: " + description);
        }
    }
}
