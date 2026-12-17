package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"jsonstorage/internal/records"
)

// OpenLearningQuerySession is reference-test-only. Learning configuration still
// needs a supervised worker integration before production reader use.
func OpenLearningQuerySession(ctx context.Context, db *sql.DB, tenant string, b QueryBudget, l *ProjectionLearning) (*QuerySession, error) {
	if !referenceReadersEnabled {
		return nil, ErrUnguardedReader
	}
	return openLearningQuerySession(ctx, db, tenant, b, l)
}

func openLearningQuerySession(ctx context.Context, db *sql.DB, tenant string, b QueryBudget, l *ProjectionLearning) (*QuerySession, error) {
	if l == nil {
		return nil, ErrInvalid
	}
	q, err := openQuerySession(ctx, db, tenant, b)
	if err != nil {
		return nil, err
	}
	if q.binding != l.s.Binding {
		q.Close()
		return nil, ErrInvariant
	}
	if err = checkProjectionFormat(q.ctx, q.tx, q.binding); err != nil {
		q.Close()
		return nil, err
	}
	q.learning = l
	return q, nil
}

func (q *QuerySession) observeProjection(s *readerScope, f records.Field) {
	if q.learning == nil {
		return
	}
	key, descriptor, err := scopeProjection(q.tenant, s, f.Segments)
	if err != nil {
		q.usage.TelemetryFailures++
		return
	}
	if q.observed[key] {
		return
	}
	q.observed[key] = true
	err = q.learning.observe(q.ctx, key, descriptor, fingerprintRefs(s.refs), s.bytes, q.durable[s.evidence.ID+f.FieldID] && s.catalogCached, q.published)
	if err != nil {
		q.usage.TelemetryFailures++
	}
}

func (q *QuerySession) durableProjection(s *readerScope, f records.Field) (string, bool, error) {
	if q.learning == nil {
		return "", false, nil
	}
	key, descriptor, err := scopeProjection(q.tenant, s, f.Segments)
	// A descriptor too large to track may still use the bounded local route.
	if errors.Is(err, ErrCapacity) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var count int
	var tenant, stored, fingerprint string
	var cells, bytes, recordCount int64
	err = q.tx.QueryRowContext(q.ctx, `SELECT count(*),coalesce(min(tenant),''),coalesce(min(descriptor),''),coalesce(min(fingerprint),''),coalesce(min(cells),0),coalesce(min(bytes),0),coalesce(min(records),0) FROM lake.projection_manifests WHERE key=?`, key).Scan(&count, &tenant, &stored, &fingerprint, &cells, &bytes, &recordCount)
	if err != nil {
		return "", false, err
	}
	if count == 0 {
		return "", false, nil
	}
	if count != 1 || tenant != q.tenant || stored != string(descriptor) || cells < 1 || cells > 100000 || bytes < 1 || bytes > 8<<20 || recordCount < 1 || recordCount > 1000 {
		return "", false, ErrInvariant
	}
	if fingerprint != fingerprintRefs(s.refs) {
		return "", false, nil
	} // Stale: use exact fallback, never partial cache coverage.
	q.usage.Cells += int(cells)
	q.usage.ProjectionBytes += int(bytes)
	if err = q.check(); err != nil {
		return "", false, err
	}
	if err = validateProjectionCoverage(q.ctx, q.tx, key, s.refs); err != nil {
		return "", false, err
	}
	localKey := s.evidence.ID + f.FieldID
	table := "query_numeric_" + strings.TrimPrefix(records.Hash([]byte(localKey)), "sha256:")
	_, err = q.tx.ExecContext(q.ctx, `CREATE TEMP TABLE `+table+` AS SELECT record_id,revision,ordinals,state,number FROM lake.projection_values WHERE key=?`, key)
	if err != nil {
		q.err = err
		return "", false, err
	}
	q.projections[localKey] = table
	q.durable[localKey] = true
	q.usage.DurableProjectionHits++
	return table, true, nil
}

// cachedCatalog validates against the exact current identity set without reading
// raw payloads. A different membership, revision or hash is always a cache miss.
func (q *QuerySession) cachedCatalog(s *readerScope) (records.SampleCatalog, bool, error) {
	var cat records.SampleCatalog
	if q.learning == nil {
		return cat, false, nil
	}
	var key, hash string
	var size, source, count int64
	err := q.tx.QueryRowContext(q.ctx, `SELECT key,catalog_hash,octet_length(encode(catalog)),source_bytes,records FROM lake.projection_manifests WHERE tenant=? AND scope_key=? AND fingerprint=? AND catalog IS NOT NULL ORDER BY key LIMIT 1`, q.tenant, scopeKey(q.tenant, s.ids, s.selector), fingerprintRefs(s.refs)).Scan(&key, &hash, &size, &source, &count)
	if errors.Is(err, sql.ErrNoRows) {
		return cat, false, nil
	}
	if err != nil {
		return cat, false, err
	}
	if size < 1 || size > 2<<20 || source < 1 || source > 8<<20 || count != int64(len(s.refs)) {
		return cat, false, ErrInvariant
	}
	q.usage.ProjectionBytes += int(size)
	if err = q.check(); err != nil {
		return cat, false, err
	}
	var raw string
	if err = q.tx.QueryRowContext(q.ctx, `SELECT catalog FROM lake.projection_manifests WHERE key=?`, key).Scan(&raw); err != nil {
		return cat, false, err
	}
	if int64(len(raw)) != size || records.Hash([]byte(raw)) != hash || json.Unmarshal([]byte(raw), &cat) != nil || !cat.Complete || cat.Records != len(s.refs) || len(cat.Fields) > 2048 {
		return cat, false, ErrInvariant
	}
	for _, f := range cat.Fields {
		if f.Occurrences < 0 || f.Occurrences > 100000 {
			return cat, false, ErrInvariant
		}
	}
	s.bytes = int(source)
	s.catalogCached = true
	q.usage.CatalogHits++
	return cat, true, nil
}

// loadScopeData is lazy: covered warm numeric queries never call it. Identity
// checks and byte preflight share the already pinned transaction.
func (q *QuerySession) loadScopeData(s *readerScope) error {
	if s.docs != nil {
		return nil
	}
	ids := make([]string, len(s.refs))
	expected := map[string]projectionRef{}
	for i, r := range s.refs {
		ids[i] = r.ID
		expected[r.ID] = r
	}
	selection, args := selectionSQL(q.tenant, ids, nil)
	var count, size int64
	if err := q.tx.QueryRowContext(q.ctx, `SELECT count(*),coalesce(sum(octet_length(encode(data))),0)`+selection, args...).Scan(&count, &size); err != nil {
		return err
	}
	if count != int64(len(s.refs)) || size < 0 {
		return ErrInvariant
	}
	if size > int64(q.budget.RawBytes-q.usage.RawBytes) || size > int64(q.budget.WorkBytes-q.usage.WorkBytes) {
		q.err = ErrQueryBudget
		return q.err
	}
	q.usage.RawBytes += int(size)
	rows, err := q.tx.QueryContext(q.ctx, `SELECT id,revision,data`+selection+` ORDER BY id`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	docs := []records.SampleRecord{}
	actual := 0
	for rows.Next() {
		var d records.SampleRecord
		var raw string
		if err = rows.Scan(&d.ID, &d.Revision, &raw); err != nil {
			return err
		}
		r, ok := expected[d.ID]
		actual += len(raw)
		if !ok || d.Revision != r.Revision || records.Hash([]byte(raw)) != r.Hash || int64(actual) > size {
			return ErrInvariant
		}
		delete(expected, d.ID)
		d.Data = json.RawMessage(raw)
		docs = append(docs, d)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(expected) != 0 || int64(actual) != size {
		return ErrInvariant
	}
	s.docs = docs
	s.bytes = actual
	return nil
}
