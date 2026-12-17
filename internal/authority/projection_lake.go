package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"

	"jsonstorage/internal/records"
)

type projectionQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func checkProjectionFormat(ctx context.Context, q projectionQuerier, binding string) error {
	var n, version int
	var got string
	if err := q.QueryRowContext(ctx, "SELECT count(*),coalesce(min(version),0),coalesce(min(binding),'') FROM lake.projection_format").Scan(&n, &version, &got); err != nil {
		return err
	}
	if n != 1 || version != 2 || got != binding {
		return ErrInvariant
	}
	return nil
}

func InitializeLakeProjections(ctx context.Context, db *sql.DB, binding string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = fence(ctx, tx, binding); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `CREATE TABLE lake.projection_format(version INTEGER,binding VARCHAR);
CREATE TABLE lake.projection_manifests(key VARCHAR,tenant VARCHAR,descriptor VARCHAR,fingerprint VARCHAR,records BIGINT,cells BIGINT,bytes BIGINT,scope_key VARCHAR,catalog VARCHAR,catalog_hash VARCHAR,source_bytes BIGINT);
CREATE TABLE lake.projection_records(key VARCHAR,record_id VARCHAR,revision BIGINT,hash VARCHAR,cells BIGINT);
CREATE TABLE lake.projection_values(key VARCHAR,record_id VARCHAR,revision BIGINT,ordinals BIGINT[],state VARCHAR,number DECIMAL(38,18));`)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.projection_format VALUES(2,?)", binding); err != nil {
		return err
	}
	return tx.Commit()
}

type projectionEnvelope struct {
	ID       string              `json:"id"`
	Revision string              `json:"revision"`
	Hash     string              `json:"hash"`
	Cells    []records.ExactCell `json:"cells"`
}

// MigrateLakeProjectionCatalog upgrades only the optional projection format.
// Stop all feature workers first. Existing typed artifacts remain readable but
// cannot supply a cached catalog until normal workload learning rebuilds them.
func MigrateLakeProjectionCatalog(ctx context.Context, db *sql.DB, binding string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = fence(ctx, tx, binding); err != nil {
		return err
	}
	var n, version int
	var got string
	if err = tx.QueryRowContext(ctx, `SELECT count(*),coalesce(min(version),0),coalesce(min(binding),'') FROM lake.projection_format`).Scan(&n, &version, &got); err != nil {
		return err
	}
	if n != 1 || got != binding || (version != 1 && version != 2) {
		return ErrInvariant
	}
	if version == 2 {
		return nil
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake.write_fence SET serial=serial+1;
ALTER TABLE lake.projection_manifests ADD COLUMN scope_key VARCHAR;
ALTER TABLE lake.projection_manifests ADD COLUMN catalog VARCHAR;
ALTER TABLE lake.projection_manifests ADD COLUMN catalog_hash VARCHAR;
ALTER TABLE lake.projection_manifests ADD COLUMN source_bytes BIGINT;
UPDATE lake.projection_format SET version=2`); err != nil {
		return err
	}
	return tx.Commit()
}

// Called only by the owner supervisor. Read, build, fence, manifest and typed
// values share one lake commit. Changes to raw records need not update caches:
// readers require exact revision/hash coverage before admitting a cache hit.
func (p *Publisher) promoteProjection(ctx context.Context, l *ProjectionLearning, t promotionTask) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.epoch == 0 {
		return ErrFenced
	}
	var d projectionDescriptor
	if json.Unmarshal(t.descriptor, &d) != nil || records.Hash(t.descriptor) != t.key || d.Tenant != t.tenant {
		return ErrInvariant
	}
	// Revalidate persisted descriptors, rather than trusting a workload table as SQL.
	refs := make([]records.SampleRecord, len(d.IDs))
	for i, id := range d.IDs {
		refs[i].ID = id
	}
	var key string
	var body []byte
	var err error
	switch {
	case d.Version == 1 && d.Selector == nil:
		key, body, err = describeProjection(d.Tenant, refs, d.Path)
	case d.Version == 2 && len(d.IDs) == 0 && d.Selector != nil:
		key, body, err = describeSelectorProjection(d.Tenant, d.Selector, d.Path)
	default:
		return ErrInvariant
	}
	if err != nil || key != t.key || string(body) != string(t.descriptor) {
		return ErrInvariant
	}
	tx, err := p.Lake.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := fence(ctx, tx, p.Store.Binding)
	if err != nil {
		return err
	}
	if current != p.epoch {
		return ErrFenced
	}
	if err = checkProjectionFormat(ctx, tx, p.Store.Binding); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.write_fence SET serial=serial+1"); err != nil {
		return err
	}
	if t.retire {
		if err = deleteProjection(ctx, tx, t.key); err != nil {
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		p.stage("after_projection_retire")
		return nil
	}
	selection, args := selectionSQL(d.Tenant, d.IDs, d.Selector)
	var count, size int64
	// Reject an oversized selector before touching any raw data column.
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM (SELECT id`+selection+` LIMIT 1001) selected`, args...).Scan(&count); err != nil {
		return err
	}
	if (d.Selector == nil && count != int64(len(d.IDs))) || count < 1 || count > 1000 {
		return ErrCapacity
	}
	if err = tx.QueryRowContext(ctx, `SELECT coalesce(sum(octet_length(encode(data))),0)`+selection, args...).Scan(&size); err != nil {
		return err
	}
	if size > 8<<20 || size < int64(l.cfg.MinSourceBytes) {
		return ErrCapacity
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,revision,data`+selection+` ORDER BY id`, args...)
	if err != nil {
		return err
	}
	docs := []records.SampleRecord{}
	actual := 0
	for rows.Next() {
		var r records.SampleRecord
		var raw string
		if err = rows.Scan(&r.ID, &r.Revision, &raw); err != nil {
			break
		}
		actual += len(raw)
		if actual > int(size) || len(docs) >= int(count) {
			err = ErrInvariant
			break
		}
		r.Data = json.RawMessage(raw)
		docs = append(docs, r)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	if int64(len(docs)) != count || int64(actual) != size {
		return ErrInvariant
	}
	if projectionFingerprint(docs) != t.fingerprint {
		return errors.New("observed revisions changed before projection build")
	}
	var manifests int
	var existing, existingCatalog string
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(min(fingerprint),''),coalesce(min(catalog),'') FROM lake.projection_manifests WHERE key=?", t.key).Scan(&manifests, &existing, &existingCatalog); err != nil {
		return err
	}
	if manifests > 1 {
		return ErrInvariant
	}
	if manifests == 1 && existing == t.fingerprint && existingCatalog != "" {
		// Unknown commit responses replay safely without rewriting the artifact.
		if err = validateProjectionCoverage(ctx, tx, t.key, refsForDocs(docs)); err != nil {
			return err
		}
		return tx.Commit()
	}
	catalog, err := records.InferSample(ctx, docs)
	if err != nil {
		return err
	}
	if !catalog.Complete {
		return ErrCapacity
	}
	catalogJSON, _ := json.Marshal(catalog)
	if len(catalogJSON) > 2<<20 {
		return ErrCapacity
	}
	all := []projectionEnvelope{}
	cells, encodedBytes, numbers := 0, 2, 0
	for _, r := range docs {
		if err = ctx.Err(); err != nil {
			return err
		}
		values, e := records.ProjectExactNumbers(r.Data, d.Path, 100000-cells, 8<<20)
		if e != nil {
			return e
		}
		for _, v := range values {
			if v.State == "unsupported" {
				return records.ErrExactNumericRange
			}
			if v.State == "number" {
				numbers++
			}
		}
		envelope := projectionEnvelope{r.ID, strconv.FormatInt(r.Revision, 10), records.Hash(r.Data), values}
		b, _ := json.Marshal(envelope)
		encodedBytes += len(b) + 1
		cells += len(values)
		if encodedBytes > 8<<20 {
			return ErrCapacity
		}
		all = append(all, envelope)
	}
	encodedBytes += len(catalogJSON)
	if encodedBytes > 8<<20 {
		return ErrCapacity
	}
	// Conservative benefit proxy, not measured I/O savings: stable repeat parse
	// demand must pay twice the representation size, with bounded amplification.
	if numbers == 0 || int64(encodedBytes) > size*2 || size*t.uses < int64(encodedBytes)*2 {
		return ErrCapacity
	}
	var active int64
	if err = tx.QueryRowContext(ctx, "SELECT coalesce(sum(bytes),0) FROM lake.projection_manifests WHERE key<>?", t.key).Scan(&active); err != nil {
		return err
	}
	if active+int64(encodedBytes) > int64(l.cfg.MaxActiveBytes) {
		return ErrCapacity
	}
	if err = deleteProjection(ctx, tx, t.key); err != nil {
		return err
	}
	encoded, _ := json.Marshal(all)
	_, err = tx.ExecContext(ctx, `INSERT INTO lake.projection_records
SELECT $1,json_extract_string(r.value,'$.id'),CAST(json_extract_string(r.value,'$.revision') AS BIGINT),json_extract_string(r.value,'$.hash'),json_array_length(r.value,'$.cells')
FROM json_each($2::JSON) r`, t.key, string(encoded))
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake.projection_values
SELECT $1,json_extract_string(r.value,'$.id'),CAST(json_extract_string(r.value,'$.revision') AS BIGINT),CAST(json_extract(c.value,'$.ordinals') AS BIGINT[]),json_extract_string(c.value,'$.state'),CAST(json_extract_string(c.value,'$.decimal') AS DECIMAL(38,18))
FROM json_each($2::JSON) r,json_each(r.value,'$.cells') c`, t.key, string(encoded))
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.projection_manifests VALUES(?,?,?,?,?,?,?,?,?,?,?)", t.key, d.Tenant, string(t.descriptor), t.fingerprint, len(docs), cells, encodedBytes, scopeKey(d.Tenant, d.IDs, d.Selector), string(catalogJSON), records.Hash(catalogJSON), size); err != nil {
		return err
	}
	if err = validateProjectionCoverage(ctx, tx, t.key, refsForDocs(docs)); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	p.stage("after_projection_commit")
	return nil
}

func deleteProjection(ctx context.Context, tx *sql.Tx, key string) error {
	for _, table := range []string{"projection_values", "projection_records", "projection_manifests"} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM lake."+table+" WHERE key=?", key); err != nil {
			return err
		}
	}
	return nil
}

// Validate every record's revision/hash AND its complete occurrence count in the
// same pinned transaction. Missing/extra coverage never yields a partial hit.
func validateProjectionCoverage(ctx context.Context, tx *sql.Tx, key string, docs []projectionRef) error {
	want := map[string]projectionRef{}
	for _, d := range docs {
		if _, ok := want[d.ID]; ok {
			return ErrInvariant
		}
		want[d.ID] = d
	}
	rows, err := tx.QueryContext(ctx, `SELECT r.record_id,r.revision,r.hash,r.cells,count(v.record_id),count(DISTINCT v.ordinals)
FROM lake.projection_records r LEFT JOIN lake.projection_values v ON v.key=r.key AND v.record_id=r.record_id AND v.revision=r.revision
WHERE r.key=? GROUP BY r.record_id,r.revision,r.hash,r.cells`, key)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	total := int64(0)
	for rows.Next() {
		var id, hash string
		var revision, cells, actual, distinctOrdinals int64
		if err = rows.Scan(&id, &revision, &hash, &cells, &actual, &distinctOrdinals); err != nil {
			break
		}
		d, ok := want[id]
		if !ok || seen[id] || revision != d.Revision || hash != d.Hash || cells < 1 || cells != actual || distinctOrdinals != actual {
			err = ErrInvariant
			break
		}
		seen[id] = true
		total += cells
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	if len(seen) != len(want) {
		return ErrInvariant
	}
	var all, manifestCount, manifestCells, manifestRecords int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.projection_values WHERE key=?", key).Scan(&all); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(min(cells),0),coalesce(min(records),0) FROM lake.projection_manifests WHERE key=?", key).Scan(&manifestCount, &manifestCells, &manifestRecords); err != nil {
		return err
	}
	if all != total || manifestCount != 1 || manifestCells != total || manifestRecords != int64(len(docs)) {
		return ErrInvariant
	}
	return nil
}
