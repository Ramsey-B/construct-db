package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func selectionPredicate(ids []string, param func(any) string) string {
	if ids == nil {
		return ""
	}
	if len(ids) == 0 {
		return " AND FALSE"
	}
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = param(id)
	}
	// Keep explicit bounds as well as exact membership: DuckDB can otherwise
	// expose IN only as an optional filter without pruning Parquet row groups.
	return " AND record_id IN (" + strings.Join(values, ",") + ") AND record_id>=" + param(ids[0]) + " AND record_id<=" + param(ids[len(ids)-1])
}

func selectionFieldID(tenant, collection string, f QueryField) (string, error) {
	chain, err := f.ArrayChain()
	if err != nil || queryspec.ValidatePath(f.Path) != nil {
		return "", ErrQueryPlan
	}
	path := "$"
	appendKeys := func(keys []string) {
		for _, key := range keys {
			b, _ := json.Marshal(key)
			path += "[" + string(b) + "]"
		}
	}
	for _, keys := range chain {
		appendKeys(keys)
		path += "[]"
	}
	appendKeys(f.Path)
	return jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, path), nil
}

// Opening the seed index and crossing join edges costs several extra
// catalog and object-store round trips. Prefer the ordinary guarded scan
// when the published join inputs together fit one target Parquet row group
// and a small file fanout. Unpublished inputs cannot be pruned by postings.
// These are access-path estimates, never bounds on results or ingestion.
func smallPreparedJoin(cut QueryCut, plan QueryPlan) bool {
	if plan.Version != queryspec.JoinTreeV1 || len(plan.Relations) == 0 {
		return false
	}
	rows, files := int64(8192), int64(16)
	for _, s := range cut.tables {
		a := s.projectionArtifact
		if a == nil {
			continue
		}
		if a.RowCount < 0 || a.FileCount <= 0 || a.RowCount > rows || a.FileCount > files {
			return false
		}
		rows -= a.RowCount
		files -= a.FileCount
	}
	return files < 16
}

// One equality seed and optional join hops share a bounded lookup deadline.
// This is an access optimization, never an admission requirement or a new
// data-volume/result-size limit.
func (r *QueryReader) withPostingSelections(ctx context.Context, cut QueryCut, cat QueryCatalog, plan QueryPlan) (QueryCut, error) {
	if r.rawBaseline || r.postingReader == nil || !r.publishedFieldContracts || !r.protectCuts || cat.Tenant != cut.tenant || smallPreparedJoin(cut, plan) {
		return cut, nil
	}
	for _, pred := range plan.Predicates {
		snapshot, ok := cut.tables[pred.Side]
		if !ok || !snapshot.publishedFor(cut.tenant, pred.Side) || pred.Op != queryspec.OpEqual {
			continue
		}
		field, ok := cat.Collections[pred.Side].Fields[pred.Field]
		if !ok || (field.Type != "string" && field.Type != "integer") {
			continue
		}
		id, err := selectionFieldID(cut.tenant, pred.Side, field)
		if err != nil || id != pred.Field {
			continue
		} // no invented catalog aliases
		value, err := queryspec.PredicateLiteral(field, pred)
		if err != nil {
			continue
		}
		canonical := fmt.Sprint(value) // strings, booleans and exact int64 only
		if field.Type == "string" && fieldvalue.KnownNoiseCanonical(canonical) {
			continue // Deliberately absent from postings, not an empty match set.
		}
		lookupCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		end := queryPhase(ctx, "posting_lookup", -1)
		selection, err := r.lookupPostingSelection(lookupCtx, cut, snapshot, pred, field, canonical)
		end()
		if ctx.Err() != nil {
			return cut, ctx.Err()
		}
		if selectionUnavailable(lookupCtx, err) {
			return cut, nil
		}
		if err != nil {
			return cut, err
		}
		if selection == nil {
			return cut, nil
		}
		tables := make(map[string]TableSnapshot, len(cut.tables))
		for name, s := range cut.tables {
			tables[name] = s
		}
		snapshot.selection = selection
		tables[pred.Side] = snapshot
		cut.tables = tables
		// Distinguish a completed, admitted lookup from an attempted lookup
		// that fell back. This emits no IDs, values, SQL or source identity.
		queryPhase(ctx, "posting_selection_admitted", -1)()
		return r.propagateSelections(ctx, lookupCtx, cut, cat, plan)
	}
	return cut, nil
}

func (r *QueryReader) lookupPostingSelection(ctx context.Context, cut QueryCut, raw TableSnapshot, pred QueryPredicate, field QueryField, canonical string) (selection *queryspec.RecordSelection, resultErr error) {
	scope := fieldvalue.Scope{Tenant: cut.tenant, Namespace: r.admission.namespace, Collection: pred.Side}
	endCapture := queryPhase(ctx, "posting_seed_capture", -1)
	index, err := r.admission.captureFieldValueCut(ctx, scope, r.postingReader.load, true, pred.Field, raw)
	endCapture()
	if err != nil {
		return nil, withQueryStage("posting_seed_capture", err)
	}
	defer func() {
		end := queryPhase(ctx, "posting_seed_release", -1)
		resultErr = errors.Join(resultErr, withQueryStage("posting_seed_release", r.admission.ReleaseFieldValueCut(context.Background(), index)))
		end()
	}()
	if !index.coversRaw(raw) {
		return nil, fieldvalue.ErrIncompleteCoverage
	}
	reader := r.postingReader
	if reader.DigestKeyID() != index.Coverage.DigestKeyID {
		return nil, fieldvalue.ErrIncompleteCoverage
	}
	digest, err := reader.EqualityDigest(cut.tenant, field.Type, canonical)
	if err != nil {
		return nil, err
	}
	var ids []string
	complete := false
	err = r.admission.UseFieldValueCut(ctx, index, func(ctx context.Context, snapshot TableSnapshot) error {
		db, release, err := r.queryDBFor(ctx, cut.tenant, "posting_seed")
		if err != nil {
			return err
		}
		ok := false
		defer func() { release(ok) }()
		endRead := queryPhase(ctx, "posting_seed_scan", -1)
		ids, complete, err = readPostingSelection(ctx, db, snapshot, scope, pred.Field, field.Type, digest, index.Coverage.DigestKeyID)
		endRead()
		ok = err == nil
		return withQueryStage("posting_seed_scan", err)
	})
	if err != nil {
		err = withQueryStage("posting_seed_use", err)
	}
	if err != nil || !complete {
		return nil, err
	}
	return queryspec.NewRecordSelection(cut.tenant, pred.Side, raw.TableUUID, raw.SnapshotID, pred, field, ids)
}

func readPostingSelection(ctx context.Context, db *sql.DB, snapshot TableSnapshot, scope fieldvalue.Scope, field, kind, digest, key string) ([]string, bool, error) {
	return readPostingSelections(ctx, db, snapshot, scope, field, kind, []string{digest}, key)
}

func readPostingSelections(ctx context.Context, db *sql.DB, snapshot TableSnapshot, scope fieldvalue.Scope, field, kind string, digests []string, key string) ([]string, bool, error) {
	if len(digests) == 0 {
		return []string{}, true, nil
	}
	if len(digests) > queryspec.MaxSelectionRecords {
		return nil, false, nil
	}
	args := []any{snapshot.MetadataLocation, snapshot.SnapshotID, scope.Tenant, scope.Namespace, scope.Collection, field, kind, key}
	lo, hi := digests[0], digests[0]
	for _, digest := range digests {
		args = append(args, digest)
		lo, hi = min(lo, digest), max(hi, digest)
	}
	// IN may become an optional Parquet filter, leaving unrelated row groups
	// readable. Explicit bounds make pruning mandatory without replacing exact
	// membership. Compute extrema rather than assuming probe order; digests are
	// byte-ordered ASCII. This adds no scan, sort, or retained population state.
	args = append(args, lo, hi)
	// LIMIT is a completeness sentinel, not a truncated answer. Avoid DISTINCT
	// or ORDER BY that would force consuming a broad match before falling back.
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`SELECT CASE WHEN octet_length(encode(record_id))<=4096 THEN record_id END,record_revision
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=? AND digest_key_id=? AND value_digest IN (%s) AND value_digest>=? AND value_digest<=?
LIMIT %d`, strings.TrimSuffix(strings.Repeat("?,", len(digests)), ","), queryspec.MaxSelectionRecords+1), args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var ids []string
	n := 0
	for rows.Next() {
		var id sql.NullString
		var revision int64
		if err := rows.Scan(&id, &revision); err != nil {
			return nil, false, err
		}
		if !id.Valid {
			return nil, false, nil
		}
		if id.String == "" || revision < 1 {
			return nil, false, withQueryStage("posting_row_identity", ErrEvidence)
		}
		ids = append(ids, id.String)
		n += len(id.String)
		if len(ids) > queryspec.MaxSelectionRecords || n > queryspec.MaxSelectionBytes {
			return nil, false, nil
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return ids, true, nil
}
