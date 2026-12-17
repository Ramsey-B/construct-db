package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

// Immutable receipts are metadata. Values, parent width histograms and range
// statistics stay in the bucket. The latter two are rebuildable accelerators.
type digestPair struct{ Values, Members BulkRegistrationFile }
type digestCollection struct {
	Source        fieldvalue.CountSummarySource
	Compact       bool
	Ranges        map[int]digestPair
	Fields, Stats BulkRegistrationFile
}

// Below one Parquet row group, avoid up to 128 tiny objects per
// collection. Store the layout with the receipts so reads, updates and
// deletes always use the same partition function, even across restarts.
const compactDigestRows = 8192

func (b rangeBuild) rangeSQL() string {
	if b.compact {
		return "(CAST('0x'||left(value_digest,2) AS INTEGER)//32)"
	}
	return "(CAST('0x'||left(value_digest,2) AS INTEGER)//4)"
}

func (c digestCollection) needsExpansion() bool {
	if !c.Compact {
		return false
	}
	var n int64
	for _, p := range c.Ranges {
		n += p.Values.Rows
	}
	return n > compactDigestRows
}

const digestKeys = "field_id,value_type,value_digest"
const digestScope = "tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id"

type rangeBuild struct {
	compact bool
	ctx     context.Context
	db      *sql.DB
	dir     string
	source  fieldvalue.CountSummarySource
}

func (b rangeBuild) exec(q string, args ...any) error {
	_, err := b.db.ExecContext(b.ctx, q, args...)
	return err
}
func (b rangeBuild) check(q string, args ...any) error {
	var invalid int64
	if err := b.db.QueryRowContext(b.ctx, q, args...).Scan(&invalid); err != nil {
		return err
	}
	if invalid != 0 {
		return ErrEvidence
	}
	return nil
}

// Reconstruct complete parent/value tuples before counting. An array with
// repeated values contributes one membership and potentially many occurrences.
func (b rangeBuild) changes(cut TableSnapshot, t countTransition) error {
	c := b.source.Coverage
	if len(t.IDs) == 0 || len(t.IDs) > maxFieldValueChangesPerTurn || t.UUID != cut.TableUUID || t.To != fmtSnapshot(cut.SnapshotID) || t.AfterOrigin != c.Source.Snapshot {
		return ErrEvidence
	}
	before, err := strconv.ParseInt(t.From, 10, 64)
	if err != nil || before < 1 || before == cut.SnapshotID {
		return ErrEvidence
	}
	q := `CREATE TEMP TABLE edits AS SELECT field_id,value_type,record_id,value_digest,known_noise,
 sum(CASE WHEN table_uuid=? AND extraction_version=? AND normalization_version=? AND
 source_snapshot<>'' AND occurrence_count>0 AND known_noise IS NOT NULL AND length(value_digest)=64
 THEN occurrence_count ELSE error('invalid occurrence') END)::BIGINT AS n, ?::BIGINT AS sign
 FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? AND digest_key_id=?
 AND record_id IN (` + nominationPlaceholders(len(t.IDs)) + `)`
	for _, id := range []int64{before, cut.SnapshotID} {
		stmt := q
		sign := -1
		if id == cut.SnapshotID {
			sign = 1
			stmt = strings.Replace(stmt, "CREATE TEMP TABLE edits AS", "INSERT INTO edits", 1)
		}
		args := []any{c.Source.TableUUID, c.Extraction, c.Normalization, sign, cut.MetadataLocation, id, c.Tenant, c.Namespace, c.Collection, c.DigestKeyID}
		for _, key := range t.IDs {
			args = append(args, key)
		}
		if sign == 1 {
			stmt += " AND source_snapshot=?"
			args = append(args, t.AfterOrigin)
		}
		if err = b.exec(stmt+" GROUP BY field_id,value_type,record_id,value_digest,known_noise", args...); err != nil {
			return err
		}
	}
	return nil
}

// All relations below are private to this connection. A deleted final
// occurrence removes the digest. A vanished width bin exposes the next maximum.
func (b rangeBuild) delta(prior digestCollection) (map[int]bool, error) {
	if err := b.exec(`CREATE TEMP TABLE net AS SELECT field_id,value_type,value_digest,known_noise,
 sum(sign)::BIGINT memberships,sum(n*sign)::BIGINT occurrences FROM edits
 GROUP BY ALL HAVING sum(sign)<>0 OR sum(n*sign)<>0`); err != nil {
		return nil, err
	}
	rows, err := b.db.QueryContext(b.ctx, "SELECT DISTINCT "+b.rangeSQL()+" FROM net ORDER BY 1")
	if err != nil {
		return nil, err
	}
	touched := map[int]bool{}
	var files []string
	for rows.Next() {
		var part int
		if err = rows.Scan(&part); err != nil {
			rows.Close()
			return nil, err
		}
		touched[part] = true
		if f, ok := prior.Ranges[part]; ok && f.Values.Rows > 0 {
			files = append(files, f.Values.Source)
		}
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	if err = b.exec("CREATE TEMP TABLE previous_stats AS FROM read_parquet(?)", prior.Stats.Source); err != nil {
		return nil, err
	}
	if err = b.exec(`CREATE TEMP TABLE widths AS WITH bins AS (
 SELECT field_id,value_type,width,parents FROM previous_stats WHERE part=-1 UNION ALL
 SELECT field_id,value_type,count(*) AS width,sign FROM edits GROUP BY field_id,value_type,record_id,sign)
 SELECT field_id,value_type,width,sum(parents)::BIGINT AS parents FROM bins GROUP BY ALL HAVING sum(parents)<>0`); err != nil {
		return nil, err
	}
	if err = b.exec("CREATE TEMP TABLE previous_values AS SELECT * FROM net LIMIT 0"); err != nil {
		return nil, err
	}
	if len(files) > 0 {
		if err = b.exec("INSERT INTO previous_values SELECT "+digestKeys+",known_noise,memberships,occurrences FROM read_parquet(?)", files); err != nil {
			return nil, err
		}
	}
	c := b.source.Coverage
	err = b.exec(`CREATE TEMP TABLE refreshed AS WITH updates AS (FROM previous_values UNION ALL FROM net)
 SELECT ?::VARCHAR AS tenant, ?::VARCHAR AS namespace,?::VARCHAR AS collection,
 field_id,value_type,value_digest,?::VARCHAR AS digest_key_id,sum(memberships)::BIGINT AS memberships,
 sum(occurrences)::BIGINT AS occurrences,CASE WHEN min(known_noise)=max(known_noise) THEN min(known_noise)
 ELSE error('inconsistent noise') END AS known_noise FROM updates GROUP BY field_id,value_type,value_digest
 HAVING sum(memberships)<>0 OR sum(occurrences)<>0`, c.Tenant, c.Namespace, c.Collection, c.DigestKeyID)
	return touched, err
}

func (b rangeBuild) baseline(values, fields string) error {
	c := b.source.Coverage
	for _, path := range []string{values, fields} {
		if err := b.check(`SELECT count(*) FROM read_parquet(?) WHERE tenant IS DISTINCT FROM ? OR namespace IS DISTINCT FROM ?
  OR collection IS DISTINCT FROM ? OR digest_key_id IS DISTINCT FROM ?`, path, c.Tenant, c.Namespace, c.Collection, c.DigestKeyID); err != nil {
			return err
		}
	}
	if _, err := inspectCountSummaryArtifact(b.ctx, b.db, values, true); err != nil {
		return err
	}
	if _, err := inspectCountSummaryArtifact(b.ctx, b.db, fields, false); err != nil {
		return err
	}
	if err := verifyCountSummaryFiles(b.ctx, b.db, values, fields); err != nil {
		return err
	}
	if err := b.exec("CREATE TEMP TABLE widths AS FROM read_parquet(?)", values+".widths"); err != nil {
		return err
	}
	return b.exec("CREATE TEMP VIEW refreshed AS FROM read_parquet('" + membershipSQLString(values) + "')")
}

func (b rangeBuild) rollup(touched map[int]bool) error {
	if err := b.check(`SELECT count(*) FROM widths WHERE width IS NULL OR parents IS NULL OR width<1 OR parents<1`); err != nil {
		return err
	}
	if err := b.exec(`CREATE TEMP TABLE stats AS SELECT field_id,value_type,` + b.rangeSQL() + ` AS part,
 0::BIGINT AS width,0::BIGINT AS parents,sum(memberships)::BIGINT AS memberships,
 sum(occurrences)::BIGINT AS occurrences,count(*) AS distinct_values,count(*) FILTER (WHERE memberships>1) AS duplicate_values,
 max(memberships) AS max_multiplicity FROM refreshed GROUP BY ALL
 UNION ALL SELECT field_id,value_type,-1,width,parents,0,0,0,0,0 FROM widths`); err != nil {
		return err
	}
	if touched != nil {
		var skip []string
		for p := range touched {
			skip = append(skip, strconv.Itoa(p))
		}
		q := "INSERT INTO stats FROM previous_stats WHERE part>=0"
		if len(skip) > 0 {
			q += " AND part NOT IN (" + strings.Join(skip, ",") + ")"
		}
		if err := b.exec(q); err != nil {
			return err
		}
	}
	c := b.source.Coverage
	if err := b.exec(`CREATE TEMP TABLE totals AS SELECT ?::VARCHAR tenant,?::VARCHAR namespace,?::VARCHAR collection,
 field_id,value_type,?::VARCHAR digest_key_id,sum(parents)::BIGINT keyed_records,
 sum(occurrences)::BIGINT occurrences,sum(memberships)::BIGINT memberships,sum(distinct_values)::BIGINT distinct_values,
 sum(duplicate_values)::BIGINT duplicate_values,max(max_multiplicity) max_multiplicity,max(width) max_values_per_record,
 sum(width*parents)::BIGINT width_total FROM stats GROUP BY field_id,value_type`, c.Tenant, c.Namespace, c.Collection, c.DigestKeyID); err != nil {
		return err
	}
	return b.check(`SELECT count(*) FROM totals WHERE keyed_records<1 OR keyed_records>? OR memberships<>width_total
 OR occurrences<memberships OR max_multiplicity>keyed_records OR max_values_per_record>distinct_values
 OR max_values_per_record<1 OR max_multiplicity<1`, c.IndexedRecords)
}

func (b rangeBuild) output(file, query string) error {
	return b.exec("COPY (" + query + ") TO '" + membershipSQLString(file) + "' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)")
}

func (b rangeBuild) split() (map[int]string, error) {
	if err := b.check(`SELECT count(*) FROM refreshed WHERE NOT regexp_full_match(value_digest,'[a-f0-9]{64}')
 OR memberships<1 OR occurrences<memberships OR (known_noise AND value_type<>'string')
 OR known_noise IS NULL OR value_digest IS NULL OR memberships IS NULL OR occurrences IS NULL`); err != nil {
		return nil, err
	}
	root := filepath.Join(b.dir, "ranges")
	if err := b.exec("COPY (SELECT *," + b.rangeSQL() + " AS part FROM refreshed) TO '" + membershipSQLString(root) +
		"' (FORMAT PARQUET,PARTITION_BY(part),ROW_GROUP_SIZE 8192,COMPRESSION ZSTD)"); err != nil {
		return nil, err
	}
	dirs, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	out := map[int]string{}
	for _, d := range dirs {
		part, e := strconv.Atoi(strings.TrimPrefix(d.Name(), "part="))
		if e != nil || part < 0 || part >= 64 || !d.IsDir() {
			return nil, ErrEvidence
		}
		out[part] = filepath.Join(root, d.Name(), "*.parquet")
	}
	return out, nil
}
