import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;
import static org.apache.spark.sql.functions.*;

// A delta consumes both COMPLETE versions of just the changed parents in
// one protected scope. Never subtract occurrence files as if each file were
// a disjoint set of parents. A deleted record contributes only to 'before'.
final class CountChanges {
    private final SparkSession spark;
    private final CountReduction reduction;

    CountChanges(SparkSession spark) {
        this.spark = spark;
        this.reduction = new CountReduction(spark);
    }

    private Dataset<Row> contributions(Dataset<Row> members, long sign) {
        members.createOrReplaceTempView("count_members");
        Dataset<Row> values = reduction.values().selectExpr(
            "field_id", "value_type", "value_digest", "known_noise",
            "cast(null as bigint) AS width", "memberships AS weight", "occurrences");
        Dataset<Row> widths = reduction.widths().selectExpr(
            "field_id", "value_type", "cast(null as string) AS value_digest",
            "cast(null as boolean) AS known_noise", "width", "parents AS weight", "0L AS occurrences");
        return values.union(widths)
            .withColumn("weight", col("weight").multiply(sign))
            .withColumn("occurrences", col("occurrences").multiply(sign));
    }

    // One atomic, create-only commit contains both signed distributions.
    // The caller supplies an isolated namespace for this transition.
    void stage(Dataset<Row> before, Dataset<Row> after, String destination) throws Exception {
        Dataset<Row> oldMembers = reduction.memberships(before).persist(StorageLevel.DISK_ONLY());
        Dataset<Row> newMembers = reduction.memberships(after).persist(StorageLevel.DISK_ONLY());
        try {
            Dataset<Row> changes = contributions(oldMembers, -1).union(contributions(newMembers, 1));
            Dataset<Row> delta = changes.groupBy("field_id","value_type","value_digest","known_noise","width")
                .agg(sum("weight").alias("weight"), sum("occurrences").alias("occurrences"),
                     min("weight").lt(0L).alias("had_before"))
                .filter("weight<>0 OR occurrences<>0");
            CountReduction.write(delta, destination + ".changes");
        } finally {
            oldMembers.unpersist(true);
            newMembers.unpersist(true);
        }
    }

    // Number of values of each multiplicity, plus their occurrence total.
    // Removing the last value at the maximum exposes the next occupied bin.
    private Dataset<Row> frequencies(Dataset<Row> values, long sign) {
        return values.groupBy("field_id", "value_type", "memberships")
            .agg(count(lit(1)).multiply(sign).alias("n_values"),
                 sum("occurrences").multiply(sign).alias("occurrences"));
    }

    void index(String base) throws Exception {
        CountReduction.write(frequencies(spark.table(base + ".value_counts"), 1), base + ".frequencies");
    }

    private Dataset<Row> updateWidths(String base) {
        spark.table(base + ".parent_widths").createOrReplaceTempView("base_widths");
        return spark.sql("""
            SELECT field_id,value_type,width,
               CASE WHEN sum(parents)>0 THEN sum(parents)
                    ELSE raise_error('invalid parent delta') END AS parents
            FROM (
              SELECT * FROM base_widths UNION ALL
              SELECT field_id,value_type,width,weight FROM changes WHERE width IS NOT NULL
            ) GROUP BY field_id,value_type,width HAVING sum(parents)<>0
            """);
    }

    private Dataset<Row> changedValues(Dataset<Row> previous) {
        previous.createOrReplaceTempView("previous_values");
        return spark.sql("""
            WITH net AS (
              SELECT field_id,value_type,value_digest,known_noise,
                     sum(memberships) AS n, sum(occurrences) AS total
              FROM (
                SELECT * FROM previous_values UNION ALL
                SELECT field_id,value_type,value_digest,weight,occurrences,known_noise
                FROM changes WHERE value_digest IS NOT NULL
              ) GROUP BY field_id,value_type,value_digest,known_noise
            )
            SELECT field_id,value_type,value_digest,
                   CASE WHEN min(n)>0 AND min(total-n)>=0 AND count(*)=1 THEN sum(n)
                        ELSE raise_error('invalid membership delta') END AS memberships,
                   sum(total) AS occurrences,min(known_noise) AS known_noise
            FROM net WHERE n<>0 OR total<>0 GROUP BY field_id,value_type,value_digest
            """);
    }

    private Dataset<Row> updateFrequencies(String base, Dataset<Row> oldValues, Dataset<Row> newValues) {
        spark.table(base + ".frequencies")
            .union(frequencies(oldValues, -1))
            .union(frequencies(newValues, 1))
            .createOrReplaceTempView("frequency_updates");
        return spark.sql("""
            SELECT field_id,value_type,memberships,
                   CASE WHEN sum(n_values)>0 AND sum(occurrences)>=memberships*sum(n_values)
                        THEN sum(n_values) ELSE raise_error('invalid frequency delta') END AS n_values,
                   sum(occurrences) AS occurrences
            FROM frequency_updates GROUP BY field_id,value_type,memberships
            HAVING sum(n_values)<>0 OR sum(occurrences)<>0
            """);
    }

    private Dataset<Row> updatedFields(String destination) {
        spark.table(destination + ".frequencies").createOrReplaceTempView("frequencies");
        spark.table(destination + ".parent_widths").createOrReplaceTempView("widths");
        return spark.sql("""
            WITH v AS (
                SELECT field_id,value_type,sum(occurrences) occurrences,
                       sum(memberships*n_values) memberships,sum(n_values) distinct_values,
                       sum(if(memberships>1,n_values,0L)) duplicate_values,max(memberships) max_multiplicity
                FROM frequencies GROUP BY field_id,value_type
            ), p AS (
                SELECT field_id,value_type,sum(parents) keyed_records,
                       sum(width*parents) memberships,max(width) max_values_per_record
                FROM widths GROUP BY field_id,value_type
            )
            SELECT field_id,value_type,p.keyed_records,v.occurrences,
                   CASE WHEN p.memberships=v.memberships THEN v.memberships
                        ELSE raise_error('parent/value mismatch after update') END AS memberships,
                   v.distinct_values,v.duplicate_values,v.max_multiplicity,p.max_values_per_record
            FROM v FULL JOIN p USING(field_id,value_type)
            """);
    }

    private static final String[] VALUE_KEY = {"field_id", "value_type", "value_digest"};

    private Dataset<Row> affected(String destination) {
        return spark.table(destination + ".changes").where("value_digest IS NOT NULL").selectExpr(VALUE_KEY);
    }

    // Bound the driver to 129 digests per tier regardless of the number of
    // changed parents. For dense probes scan that tier once, never one scan
    // per batch. The full composite key always decides membership.
    private Dataset<Row> lookup(Dataset<Row> prior, Dataset<Row> keys, boolean repeated) {
        var probes = keys.select("value_digest").distinct().limit(129).collectAsList();
        boolean dense = probes.size() > 128;
        System.out.printf("COUNT_LOOKUP repeated=%s probes=%s%n", repeated, dense ? "dense" : probes.size());
        if (probes.isEmpty()) return prior.limit(0);
        var rows = prior.filter(repeated ? "occurrences > 1" : "occurrences = 1");
        if (!dense) {
            Object[] digests = probes.stream().map(row -> row.getString(0)).toArray();
            rows = rows.filter(col("value_digest").isin(digests));
        }
        return rows;
    }

    private Dataset<Row> previousValues(String base, String destination) {
        var prior = spark.table(base + ".value_counts");
        var changes = spark.table(destination + ".changes").filter("value_digest IS NOT NULL")
            .groupBy("field_id","value_type","value_digest")
            .agg(max("had_before").alias("had_before"),
                 expr("if(min(known_noise)=max(known_noise), min(known_noise), raise_error('changed noise'))")
                     .alias("known_noise"));
        var exceptions = lookup(prior, changes, true);
        var newKeys = lookup(prior, changes.filter("NOT had_before"), false);
        return changes.alias("c").join(exceptions.unionByName(newKeys).alias("p"), VALUE_KEY, "left")
            .where("c.had_before OR p.memberships IS NOT NULL")
            .selectExpr("field_id", "value_type", "value_digest",
                "coalesce(p.memberships,1L) memberships", "coalesce(p.occurrences,1L) occurrences",
                "coalesce(p.known_noise,c.known_noise) known_noise");
    }

    // Stage only replacement rows for touched keys. Keys present in changes
    // and absent from replacements are tombstones for the old generation.
    void refresh(String base, String destination) throws Exception {
        Dataset<Row> delta = spark.table(destination + ".changes").persist(StorageLevel.DISK_ONLY());
        try {
            delta.createOrReplaceTempView("changes");
            refreshCounts(base, destination);
        } finally {
            delta.unpersist(true);
        }
    }

    private void refreshCounts(String base, String destination) throws Exception {
        Dataset<Row> previous = previousValues(base, destination).persist(StorageLevel.DISK_ONLY());
        try {
            CountReduction.write(changedValues(previous), destination + ".replacements");
            CountReduction.write(updateFrequencies(base, previous, spark.table(destination + ".replacements")),
                destination + ".frequencies");
        } finally {
            previous.unpersist(true);
        }
        CountReduction.write(updateWidths(base), destination + ".parent_widths");
        CountReduction.write(updatedFields(destination), destination + ".field_counts");
    }

    Dataset<Row> currentValues(String base, String destination) {
        return spark.table(base + ".value_counts").join(affected(destination), VALUE_KEY, "left_anti")
            .union(spark.table(destination + ".replacements"));
    }

    // Compact reduced state separately. Retain the original generation for pinned readers.
    void consolidate(String base, String destination) throws Exception {
        CountReduction.writeValues(currentValues(base, destination), destination + ".value_counts");
    }
}
