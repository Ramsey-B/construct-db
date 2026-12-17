import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;
import static org.apache.spark.sql.functions.col;

// One session per protected (tenant, namespace, collection, digest key) cut.
// Inputs are complete occurrence sets. Group on the full parent/value key
// before splitting into the two independent distributions.
final class CountReduction {
    private final SparkSession spark;

    CountReduction(SparkSession spark) {
        this.spark = spark;
    }

    Dataset<Row> memberships(Dataset<Row> rows) {
        rows.createOrReplaceTempView("count_input");
        return spark.sql("""
            SELECT field_id, value_type, record_id, value_digest,
                   sum(CASE WHEN field_id <> '' AND record_id <> '' AND value_type IS NOT NULL
                           AND length(value_digest)=64 AND occurrence_count>0
                           AND known_noise IS NOT NULL AND (NOT known_noise OR value_type='string')
                       THEN occurrence_count ELSE raise_error('invalid occurrence') END) AS occurrences,
                   min(known_noise) AS lo, max(known_noise) AS hi
            FROM count_input GROUP BY field_id, value_type, record_id, value_digest
            """);
    }

    Dataset<Row> values() {
        return spark.sql("""
            SELECT field_id, value_type, value_digest, count(*) AS memberships,
                   sum(occurrences) AS occurrences,
                   CASE WHEN min(lo)=max(hi) THEN min(lo)
                        ELSE raise_error('inconsistent noise') END AS known_noise
            FROM count_members GROUP BY field_id, value_type, value_digest
            """);
    }

    // Keeping the frequency of each parent width permits removal of the sole
    // widest parent without needing to reconstruct any unchanged records.
    Dataset<Row> widths() {
        return spark.sql("""
            SELECT field_id, value_type, width, count(*) AS parents FROM (
                SELECT field_id, value_type, record_id, count(*) AS width
                FROM count_members GROUP BY field_id, value_type, record_id
            ) GROUP BY field_id, value_type, width
            """);
    }

    Dataset<Row> fields(Dataset<Row> values, Dataset<Row> widths) {
        values.createOrReplaceTempView("count_values");
        widths.createOrReplaceTempView("count_widths");
        return spark.sql("""
            WITH v AS (
                SELECT field_id, value_type, sum(occurrences) AS occurrences,
                       sum(memberships) AS memberships, count(*) AS distinct_values,
                       count_if(memberships>1) AS duplicate_values, max(memberships) AS max_multiplicity
                FROM count_values GROUP BY field_id, value_type
            ), p AS (
                SELECT field_id, value_type, sum(parents) AS keyed_records,
                       sum(width*parents) AS memberships, max(width) AS max_values_per_record
                FROM count_widths GROUP BY field_id, value_type
            )
            SELECT field_id, value_type, p.keyed_records, v.occurrences,
                   CASE WHEN p.memberships=v.memberships THEN v.memberships
                        ELSE raise_error('parent/value mismatch') END AS memberships,
                   v.distinct_values, v.duplicate_values, v.max_multiplicity, p.max_values_per_record
            FROM v FULL JOIN p USING(field_id,value_type)
            """);
    }

    void build(Dataset<Row> rows, String destination) throws Exception {
        Dataset<Row> members = memberships(rows).persist(StorageLevel.DISK_ONLY());
        try {
            members.createOrReplaceTempView("count_members");
            writeValues(values(), destination + ".value_counts");
            write(widths(), destination + ".parent_widths");
        } finally {
            members.unpersist(true);
        }
        write(fields(spark.table(destination + ".value_counts"), spark.table(destination + ".parent_widths")),
              destination + ".field_counts");
    }

    // Cluster singletons separately. A complete before image already proves a
    // value exists, so only exceptions to the singleton count need a lookup.
    // The digest is the leading key within each tier for Parquet min/max pruning.
    static void writeValues(Dataset<Row> values, String table) throws Exception {
        var repeated = col("occurrences").gt(1L);
        var digest = col("value_digest");
        values.repartitionByRange(repeated, digest).sortWithinPartitions(repeated, digest)
            .writeTo(table).using("iceberg").tableProperty("format-version", "2")
            .tableProperty("write.distribution-mode", "none")
            // Iceberg charges the open cost for every row-group split during
            // planning. Keep adjacent offsets together for a single file read.
            .tableProperty("read.split.adaptive-size.enabled", "false")
            .tableProperty("read.split.open-file-cost", "32768")
            .tableProperty("write.parquet.row-group-size-bytes", "65536")
            .tableProperty("write.parquet.page-size-bytes", "16384")
            .tableProperty("write.parquet.row-group-check-max-record-count", "512")
            .create();
    }

    static void write(Dataset<Row> rows, String table) throws Exception {
        rows.writeTo(table).using("iceberg").tableProperty("format-version", "2").create();
    }
}
