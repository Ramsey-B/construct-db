package records

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
)

const maxDescriptionSummaryCells = 2048
const maxDescriptionSummaryFields = 65536
const maxDescriptionSummaryBytes = 16 * 1024 * 1024

// One cell covers an exact collection value and structural cohort. Counts are
// Field presence counts are per record; ArrayLengths separately charges every
// root-scope array element for preflight. Non-string/missing collections use JSON
// null, distinct from the actual empty-string collection. No payload values are
// copied; field IDs are already tenant/cohort/path bound.
type descriptionSummary struct {
	Collection    string
	CollectionSet bool
	Cohort        string
	Records       int64
	Truncated     int64
	Fields        map[string]int64
	ScanBytes     int64
	ArrayLengths  map[string]int64
}

func initDescriptionSummaries(db *sql.DB) error {
	_, err := db.Exec(`
CREATE TABLE IF NOT EXISTS description_summary_state(tenant_id VARCHAR PRIMARY KEY, overflow BOOLEAN NOT NULL);
CREATE TABLE IF NOT EXISTS description_summaries(
 tenant_id VARCHAR, collection_id VARCHAR, cohort_id VARCHAR, collection_json VARCHAR,
 record_count BIGINT, truncated_count BIGINT, fields VARCHAR, field_entries BIGINT, body_bytes BIGINT,
 PRIMARY KEY(tenant_id,collection_id,cohort_id));
ALTER TABLE description_summaries ADD COLUMN IF NOT EXISTS scan_bytes BIGINT DEFAULT 0;
ALTER TABLE description_summaries ADD COLUMN IF NOT EXISTS array_lengths VARCHAR DEFAULT '{}';
CREATE TABLE IF NOT EXISTS description_summary_migration(id INTEGER PRIMARY KEY, tenant_id VARCHAR, record_id VARCHAR, complete BOOLEAN);
INSERT INTO description_summary_migration VALUES(1,'','',false) ON CONFLICT DO NOTHING;`)
	return err
}

// Only derived metadata is reset; records, revisions and semantic versions are
// untouched. The reset and migration checkpoint are one atomic transaction.
func resetDescriptionSummaries(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("DELETE FROM description_summaries; DELETE FROM description_summary_state; UPDATE description_summary_migration SET tenant_id='',record_id='',complete=false WHERE id=1"); err != nil {
		return err
	}
	return tx.Commit()
}

func collectionJSON(metadata string) string {
	var object map[string]json.RawMessage
	var collection string
	if json.Unmarshal([]byte(metadata), &object) == nil {
		value := object["collection"]
		if len(value) > 0 && value[0] == '"' && json.Unmarshal(value, &collection) == nil {
			raw, _ := json.Marshal(collection)
			return string(raw)
		}
	}
	return "null"
}

// Apply old/new contributions inside the same transaction as the head/profile
// mutation. Overflow disables this optional acceleration, not record ingestion.
// Its partial rows are removed, so readers can only use a complete summary or
// the original bounded exact resolver, never a silently truncated aggregate.
func applyDescriptionSummary(ctx context.Context, tx *sql.Tx, tenant, metadata, cohort string, p profile, sign int64) error {
	if _, err := tx.ExecContext(ctx, "INSERT INTO description_summary_state VALUES (?,false) ON CONFLICT DO NOTHING", tenant); err != nil {
		return err
	}
	var overflow bool
	if err := tx.QueryRowContext(ctx, "SELECT overflow FROM description_summary_state WHERE tenant_id=?", tenant).Scan(&overflow); err != nil || overflow {
		return err
	}
	if (sign != 1 && sign != -1) || p.ScanBytes < 4096 {
		return fmt.Errorf("invalid query cost contribution")
	}
	collection := collectionJSON(metadata)
	key := Hash([]byte(collection))
	var raw, arrayJSON string
	var count, truncated, scanBytes int64
	fields := map[string]int64{}
	arrays := map[string]int64{}
	err := tx.QueryRowContext(ctx, "SELECT record_count,truncated_count,fields,scan_bytes,array_lengths FROM description_summaries WHERE tenant_id=? AND collection_id=? AND cohort_id=?", tenant, key, cohort).Scan(&count, &truncated, &raw, &scanBytes, &arrayJSON)
	if err == nil {
		if err = json.Unmarshal([]byte(raw), &fields); err != nil {
			return err
		}
		if err = json.Unmarshal([]byte(arrayJSON), &arrays); err != nil {
			return err
		}
	} else if err != sql.ErrNoRows {
		return err
	}
	count += sign
	if scanBytes, err = addQueryCost(scanBytes, sign*p.ScanBytes); err != nil {
		return err
	}
	for id, n := range p.ArrayLengths {
		if n <= 0 {
			return fmt.Errorf("invalid array length contribution")
		}
		if arrays[id], err = addQueryCost(arrays[id], sign*n); err != nil {
			return err
		}
		if arrays[id] == 0 {
			delete(arrays, id)
		}
	}
	if p.Truncated {
		truncated += sign
	}
	if count < 0 || truncated < 0 || truncated > count {
		return fmt.Errorf("invalid description summary contribution")
	}
	for _, f := range p.Fields {
		fields[f.FieldID] += sign
		if fields[f.FieldID] < 0 || fields[f.FieldID] > count {
			return fmt.Errorf("invalid description field contribution")
		}
		if fields[f.FieldID] == 0 {
			delete(fields, f.FieldID)
		}
	}
	if count == 0 {
		if scanBytes != 0 || len(arrays) != 0 {
			return fmt.Errorf("nonzero query costs for empty summary")
		}
		_, err = tx.ExecContext(ctx, "DELETE FROM description_summaries WHERE tenant_id=? AND collection_id=? AND cohort_id=?", tenant, key, cohort)
		return err
	}
	body, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	arrayBody, _ := json.Marshal(arrays)
	if _, err = tx.ExecContext(ctx, `INSERT INTO description_summaries (tenant_id,collection_id,cohort_id,collection_json,record_count,truncated_count,fields,field_entries,body_bytes,scan_bytes,array_lengths) VALUES (?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(tenant_id,collection_id,cohort_id) DO UPDATE SET record_count=excluded.record_count,truncated_count=excluded.truncated_count,fields=excluded.fields,field_entries=excluded.field_entries,body_bytes=excluded.body_bytes,scan_bytes=excluded.scan_bytes,array_lengths=excluded.array_lengths`, tenant, key, cohort, collection, count, truncated, string(body), len(fields)+len(arrays), len(body)+len(arrayBody)+len(collection), scanBytes, string(arrayBody)); err != nil {
		return err
	}
	var cells, entries, size int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*),COALESCE(sum(field_entries),0),COALESCE(sum(body_bytes),0) FROM description_summaries WHERE tenant_id=?", tenant).Scan(&cells, &entries, &size); err != nil {
		return err
	}
	if cells > maxDescriptionSummaryCells || entries > maxDescriptionSummaryFields || size > maxDescriptionSummaryBytes {
		if _, err = tx.ExecContext(ctx, "DELETE FROM description_summaries WHERE tenant_id=?", tenant); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE description_summary_state SET overflow=true WHERE tenant_id=?", tenant)
	}
	return err
}

func changeDescriptionSummary(ctx context.Context, tx *sql.Tx, tenant, id, metadata string, sign int64) error {
	var raw, cohort, arrays string
	var bytes int64
	err := tx.QueryRowContext(ctx, "SELECT profile,cohort_id,payload_bytes+4096,query_costs FROM record_profiles WHERE tenant_id=? AND record_id=?", tenant, id).Scan(&raw, &cohort, &bytes, &arrays)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	var p profile
	if err = json.Unmarshal([]byte(raw), &p); err != nil {
		return err
	}
	p.ScanBytes = bytes
	if err = json.Unmarshal([]byte(arrays), &p.ArrayLengths); err != nil {
		return err
	}
	return applyDescriptionSummary(ctx, tx, tenant, metadata, cohort, p, sign)
}

// Startup migration uses restartable 32-record pages. Contributions and cursor
// commit together; a crash cannot double count. Open has not admitted writers.
func (s *Store) backfillDescriptionSummaries(ctx context.Context) error {
	for {
		var tenant, id string
		var complete bool
		if err := s.db.QueryRowContext(ctx, "SELECT tenant_id,record_id,complete FROM description_summary_migration WHERE id=1").Scan(&tenant, &id, &complete); err != nil || complete {
			return err
		}
		rows, err := s.db.QueryContext(ctx, `SELECT p.tenant_id,p.record_id,p.cohort_id,p.profile,h.metadata,CAST(p.payload_bytes+4096 AS VARCHAR),p.query_costs
FROM record_profiles p JOIN heads h ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id
WHERE NOT h.deleted AND (p.tenant_id>? OR (p.tenant_id=? AND p.record_id>?)) ORDER BY p.tenant_id,p.record_id LIMIT 32`, tenant, tenant, id)
		if err != nil {
			return err
		}
		var page [][7]string
		pageBytes := 0
		for rows.Next() {
			var row [7]string
			if err = rows.Scan(&row[0], &row[1], &row[2], &row[3], &row[4], &row[5], &row[6]); err != nil {
				break
			}
			rowBytes := len(row[3]) + len(row[4]) + len(row[6])
			if len(page) > 0 && pageBytes+rowBytes > maxResolutionBytes {
				break // Cursor remains at the last admitted row; no record skipped.
			}
			pageBytes += rowBytes
			page = append(page, row)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		err = func() error {
			for _, row := range page {
				var p profile
				if err := json.Unmarshal([]byte(row[3]), &p); err != nil {
					return err
				}
				p.ScanBytes, err = strconv.ParseInt(row[5], 10, 64)
				if err != nil {
					return err
				}
				if err := json.Unmarshal([]byte(row[6]), &p.ArrayLengths); err != nil {
					return err
				}
				if err := applyDescriptionSummary(ctx, tx, row[0], row[4], row[2], p, 1); err != nil {
					return err
				}
				tenant, id = row[0], row[1]
			}
			_, err := tx.ExecContext(ctx, "UPDATE description_summary_migration SET tenant_id=?,record_id=?,complete=? WHERE id=1", tenant, id, len(page) == 0)
			return err
		}()
		if err != nil {
			tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
	}
}

// nil, false means the tenant overflowed: use the legacy bounded exact path.
func (s *Store) descriptionSummariesLocked(ctx context.Context, tenant string, scope Scope) ([]descriptionSummary, bool, error) {
	var overflow bool
	err := s.db.QueryRowContext(ctx, "SELECT overflow FROM description_summary_state WHERE tenant_id=?", tenant).Scan(&overflow)
	if err == sql.ErrNoRows {
		return nil, true, nil // No current or historical record contributions.
	}
	if err != nil || overflow {
		return nil, false, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT collection_json,cohort_id,record_count,truncated_count,fields,scan_bytes,array_lengths FROM description_summaries WHERE tenant_id=? ORDER BY collection_id,cohort_id", tenant)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []descriptionSummary
	for rows.Next() {
		var cell descriptionSummary
		var collection, fields, arrays string
		if err = rows.Scan(&collection, &cell.Cohort, &cell.Records, &cell.Truncated, &fields, &cell.ScanBytes, &arrays); err != nil {
			return nil, false, err
		}
		if collection != "null" {
			cell.CollectionSet = true
			if err = json.Unmarshal([]byte(collection), &cell.Collection); err != nil {
				return nil, false, err
			}
		}
		if (len(scope.Collections) > 0 && !cell.CollectionSet) || !metadataScopeMatches(scope, cell.Collection, cell.Cohort) {
			continue
		}
		if err = json.Unmarshal([]byte(fields), &cell.Fields); err != nil {
			return nil, false, err
		}
		if err = json.Unmarshal([]byte(arrays), &cell.ArrayLengths); err != nil {
			return nil, false, err
		}
		out = append(out, cell)
	}
	return out, true, rows.Err()
}
