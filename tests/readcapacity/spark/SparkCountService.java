import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.*;
import org.apache.spark.sql.Row;
import java.io.*;
import java.nio.file.*;
import java.security.*;
import java.util.*;
import static org.apache.spark.sql.functions.*;

// One authenticated count request at a time. Only immutable input cuts are read
// from the bucket. The scratch catalog is disposable and has no query authority.
final class SparkCountService {
    private static final Path ROOT = Path.of("/var/constructdb-counts");
    private record Scope(String namespace, String tenant, String collection, String table,
                         String uuid, String rawUUID, String key, String extraction, String normalization) {}
    private record State(String db, long snapshot, String proof, Path directory) {}
    private final Map<Scope,State> recent = new LinkedHashMap<>(4,0.75f,true);

    private static String text(JsonNode node,String key) {
        var value = node.required(key);
        if (!value.isTextual() || value.asText().isEmpty()) throw new IllegalArgumentException("Missing count identity");
        return value.asText();
    }

    private static Dataset<Row> source(SparkSession spark, Scope s, long snapshot, String legacySnapshot,
                                        Object[] changed, String afterOrigin) {
        var data = spark.sql("SELECT * FROM lake.fieldvalue.`"+s.table+"` VERSION AS OF "+snapshot)
            .where(col("tenant").equalTo(s.tenant).and(col("namespace").equalTo(s.namespace))
                .and(col("collection").equalTo(s.collection)).and(col("digest_key_id").equalTo(s.key)));
        if (changed != null) data = data.where(col("record_id").isin(changed));
        // Complete parent replacements share one origin. Prune historical
        // files by that constant only on the new side of a proven transition.
        if (afterOrigin != null) data = data.where(col("source_snapshot").equalTo(afterOrigin));
        var valid = col("table_uuid").equalTo(s.rawUUID)
            .and(col("source_snapshot").notEqual(""))
            .and(col("extraction_version").equalTo(s.extraction))
            .and(col("normalization_version").equalTo(s.normalization));
        if (legacySnapshot!=null) valid = valid.and(col("source_snapshot").equalTo(legacySnapshot));
        return data.withColumn("occurrence_count",when(valid,col("occurrence_count"))
                .otherwise(expr("raise_error('wrong occurrence origin')")))
            .select("field_id","value_type","record_id","value_digest","known_noise","occurrence_count");
    }

    private static void export(Dataset<Row> data, Scope s, Path dir, boolean values) {
        var scoped = data.withColumn("tenant",lit(s.tenant)).withColumn("namespace",lit(s.namespace))
            .withColumn("collection",lit(s.collection)).withColumn("digest_key_id",lit(s.key));
        String columns = "tenant,namespace,collection,field_id,value_type," +
            (values ? "value_digest,digest_key_id,memberships,occurrences,known_noise"
                    : "digest_key_id,keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record");
        // Final Parquet order is part of the existing Go publication contract.
        // The sort spills on an executor. No collection of rows on the driver.
        scoped.selectExpr(columns.split(",")).coalesce(1)
            .sortWithinPartitions("field_id",values ? new String[]{"value_type","value_digest"} : new String[]{"value_type"})
            .write().option("compression","zstd").option("parquet.block.size","8388608")
            .parquet(dir.resolve(values?"values":"fields").toUri().toString());
    }

    private static void sendFile(DataOutputStream out,Path directory) throws Exception {
        try (var files = Files.list(directory)) {
            var paths = files.filter(p -> p.toString().endsWith(".parquet")).limit(2).toList();
            if (paths.size()!=1) throw new IOException("Expected one sorted artifact");
            Path file = paths.get(0);
            long bytes = Files.size(file);
            out.writeLong(bytes);
            var digest = MessageDigest.getInstance("SHA-256");
            try (var in = new DigestInputStream(Files.newInputStream(file),digest)) {
                if (in.transferTo(out)!=bytes) throw new EOFException();
            }
            out.write(digest.digest());
        }
    }

    private static void remove(Path root) throws IOException {
        if (!root.getParent().equals(ROOT) || !root.getFileName().toString().startsWith("batch_"))
            throw new IOException("Invalid count scratch directory");
        try (var files = Files.walk(root)) {
            for (var file:files.sorted(Comparator.reverseOrder()).toList()) Files.delete(file);
        }
    }

    void serve(HttpExchange exchange, SparkSession session, byte[] body, JsonNode task) throws IOException {
        long start = System.nanoTime();
        Path pending = null;
        try {
            var entry = task.required("source");
            var c = entry.required("coverage");
            var cut = entry.required("occurrences");
            var s = new Scope(text(c,"namespace"),text(c,"tenant"),text(c,"collection"),text(task,"table"),
                text(cut,"table_uuid"),text(c.required("source"),"table_uuid"),text(c,"digest_key_id"),
                text(c,"extraction_version"),text(c,"normalization_version"));
            if (!s.table.matches("[a-zA-Z_][a-zA-Z_0-9]*") || !s.namespace.matches("[a-zA-Z_][a-zA-Z_0-9]*")
                    || !text(task,"input").matches("[0-9a-f]{64}") || !text(c,"status").equals("complete"))
                throw new IllegalArgumentException("Invalid count source");
            long snapshot = Long.parseLong(text(cut,"snapshot"));
            System.out.println("COUNT_BATCH_START");
            var spark = session.newSession();
            SparkSession.setActiveSession(spark);
            for (var option : session.sparkContext().getConf().getAllWithPrefix("spark.sql.catalog."))
                spark.conf().set("spark.sql.catalog."+option._1(),option._2());
            spark.conf().set("spark.sql.catalog.lake.warehouse",s.namespace);
            var table = Spark3Util.loadIcebergTable(spark,"lake.fieldvalue."+s.table);
            if (!s.uuid.equals(table.uuid().toString()) || table.snapshot(snapshot)==null)
                throw new IllegalStateException("Stale count source");
            var previous = recent.get(s);
            boolean widths = task.path("widths").asBoolean(false);
            String proof = text(task,"input") + (widths ? "_widths" : "");
            String mode = "reuse";
            State result = previous;
            if (previous==null || !previous.proof.equals(proof) || previous.snapshot!=snapshot) {
                pending = ROOT.resolve("batch_"+UUID.randomUUID().toString().replace("-",""));
                String db = "scratch."+pending.getFileName();
                spark.sql("CREATE NAMESPACE " + db);
                var changes = new CountChanges(spark);
                var transition = task.path("transition");
                if (previous!=null && transition.isObject() && entry.hasNonNull("content_revision")
                        && s.uuid.equals(text(transition,"uuid")) && snapshot==Long.parseLong(text(transition,"to"))
                        && previous.snapshot==Long.parseLong(text(transition,"from")) && table.snapshot(previous.snapshot)!=null) {
                    var ids = transition.required("ids");
                    if (!ids.isArray() || ids.isEmpty() || ids.size()>128) throw new IllegalArgumentException("Invalid transition");
                    Set<String> keys = new HashSet<>();
                    for (var id:ids) if (!id.isTextual() || id.asText().isEmpty() || !keys.add(id.asText()))
                        throw new IllegalArgumentException("Invalid changed parent");
                    Object[] changed = keys.toArray();
                    mode = "delta";
                    String origin = transition.hasNonNull("after_origin") ? text(transition,"after_origin") : null;
                    if (origin != null && !origin.equals(text(c.required("source"),"snapshot")))
                        throw new IllegalArgumentException("Inconsistent replacement origin");
                    changes.stage(source(spark,s,previous.snapshot,null,changed,null),
                        source(spark,s,snapshot,null,changed,origin),db);
                    System.out.printf("COUNT_DELTA_STAGED origin_pruned=%b elapsed_ms=%d%n",
                        origin!=null,(System.nanoTime()-start)/1000000);
                    changes.refresh(previous.db,db);
                    changes.consolidate(previous.db,db);
                    System.out.printf("COUNT_DELTA_CONSOLIDATED elapsed_ms=%d%n",(System.nanoTime()-start)/1000000);
                } else {
                    mode = "full";
                    String origin = entry.hasNonNull("content_revision") ? null : text(c.required("source"),"snapshot");
                    new CountReduction(spark).build(source(spark,s,snapshot,origin,null,null),db);
                    changes.index(db);
                }
                export(spark.table(db+".value_counts"),s,pending,true);
                export(spark.table(db+".field_counts"),s,pending,false);
                if (widths) spark.table(db+".parent_widths").coalesce(1).write()
                    .option("compression","zstd").parquet(pending.resolve("widths").toUri().toString());
                result = new State(db,snapshot,proof,pending);
                recent.put(s,result);
                pending = null;
                if (previous!=null) remove(previous.directory);
                if (recent.size()>4) remove(recent.remove(recent.keySet().iterator().next()).directory);
            }
            exchange.sendResponseHeaders(200,0);
            try (var out = new DataOutputStream(new BufferedOutputStream(exchange.getResponseBody(),65536))) {
                out.write(MessageDigest.getInstance("SHA-256").digest(body));
                sendFile(out,result.directory.resolve("values"));
                sendFile(out,result.directory.resolve("fields"));
                if (widths) sendFile(out,result.directory.resolve("widths"));
            }
            System.out.printf("COUNT_BATCH_OK mode=%s elapsed_ms=%d%n",mode,(System.nanoTime()-start)/1000000);
        } catch (Exception ex) {
            while (ex.getCause() instanceof Exception cause) ex=cause;
            System.err.printf("COUNT_BATCH_FAILED class=%s at=%s%n",ex.getClass().getSimpleName(),
                ex.getStackTrace().length==0?"unknown":ex.getStackTrace()[0]);
            if (exchange.getResponseCode()<0) exchange.sendResponseHeaders(503,-1);
        } finally {
            SparkSession.clearActiveSession();
            if (pending!=null && Files.exists(pending)) remove(pending);
        }
    }
}
