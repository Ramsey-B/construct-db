import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;

// Audit saved, immutable probe outputs without rerunning either timed build.
public final class CountAudit {
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].matches("spark_probe_[0-9]+_1_counts")
                || !args[1].matches("spark_probe_[0-9]+_2_counts"))
            throw new IllegalArgumentException("Expected both retained count namespaces");
        SparkSession spark = SparkSession.builder().appName("ConstructDB retained count audit").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            String one = "lake." + args[0];
            String two = "lake." + args[1];
            for (String table : new String[]{".field_counts", ".value_counts", ".parent_widths"}) {
                CountProbe.equalRows(spark.table(one + table), spark.table(two + table), table);
                System.out.println("COUNT_MATCH table=" + table);
            }
            var source = CountProbe.source(spark).persist(StorageLevel.DISK_ONLY());
            try {
                CountProbe.audit(spark, source, one);
                var totals = spark.sql("SELECT sum(occurrences),sum(memberships),sum(distinct_values) FROM "
                    + one + ".field_counts").first();
                if (totals.getLong(0)!=16777216 || totals.getLong(1)!=14680064 || totals.getLong(2)!=3670024)
                    throw new IllegalStateException("Incorrect retained population " + totals);
                System.out.println("PROBE_PASS source_and_both_arms=true totals=" + totals);
            } finally {
                source.unpersist(true);
            }
        } finally {
            spark.stop();
        }
    }
}
