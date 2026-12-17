package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Real PostgreSQL publication/pin/use lifecycle, with only the physical table
// function substituted. Bucket transport is qualified separately.
func TestPostingSelectionProtectedCut(t *testing.T) {
	ctx, a, held := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), held)
	field := QueryField{Path: []string{"owner"}, Type: "string"}
	id, err := selectionFieldID(held.Coverage.Tenant, held.Coverage.Collection, field)
	if err != nil {
		t.Fatal(err)
	}
	pred := QueryPredicate{Side: held.Coverage.Collection, Field: id, Op: "eq", Value: []byte(`"u1"`)}
	var opened int
	var digest, key string
	open := func(context.Context) (*sql.DB, error) {
		opened++
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return nil, err
		}
		_, err = db.Exec(`CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE SELECT ` +
			bulkSQLLiteral(held.Coverage.Tenant) + ` tenant,` + bulkSQLLiteral(a.namespace) + ` namespace,` + bulkSQLLiteral(held.Coverage.Collection) + ` collection,` + bulkSQLLiteral(id) + ` field_id,'string' value_type,` + bulkSQLLiteral(digest) + ` value_digest,` + bulkSQLLiteral(key) + ` digest_key_id,'record-one' record_id,1::BIGINT record_revision`)
		if err != nil {
			db.Close()
			return nil, err
		}
		return db, nil
	}
	indexReader, err := NewFieldValueLakeReader(a, open, func(context.Context, string) (TableSnapshot, error) { return held.Snapshot, nil })
	if err != nil {
		t.Fatal(err)
	}
	key = indexReader.DigestKeyID()
	digest, err = indexReader.EqualityDigest(held.Coverage.Tenant, "string", "u1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET posting_table_name=derived_table_name,posting_table_uuid=derived_table_uuid,posting_snapshot=derived_snapshot,digest_key_id=$2 WHERE namespace=$1`, a.namespace, key); err != nil {
		t.Fatal(err)
	}
	r := &QueryReader{admission: a, open: open, postingReader: indexReader, session: &querySession{gate: make(chan struct{}, 1)}}
	defer r.closeQueryEngine()
	raw := TableSnapshot{TableUUID: held.Coverage.Source.TableUUID, SnapshotID: 11}
	cut := QueryCut{tenant: held.Coverage.Tenant}
	// Population-complete but field-unqualified coverage must not fabricate an
	// empty answer, even if the physical posting table happens to be empty.
	if sel, err := r.lookupPostingSelection(ctx, cut, raw, pred, field, "u1"); sel != nil || !errors.Is(err, fieldvalue.ErrIncompleteCoverage) || opened != 0 {
		t.Fatal("unqualified field admitted", sel, err, opened)
	}
	manifest, err := publishedQueryFields(&fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{"owner": {ID: id}}}, true, nil, fieldvalue.SourceCut{}, held.Coverage.Source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET query_field_coverage=$2 WHERE namespace=$1`, a.namespace, manifest); err != nil {
		t.Fatal(err)
	}
	sel, err := r.lookupPostingSelection(ctx, cut, raw, pred, field, "u1")
	if err != nil || sel == nil || opened != 1 {
		t.Fatal(sel, err, opened)
	}
	ids, ok := sel.Records(cut.tenant, pred.Side, raw.TableUUID, 11, QueryPlan{Predicates: []QueryPredicate{pred}}, map[string]QueryField{id: field})
	if !ok || len(ids) != 1 || ids[0] != "record-one" {
		t.Fatal(ids, ok)
	}
	if again, err := r.lookupPostingSelection(ctx, cut, raw, pred, field, "u1"); err != nil || again == nil || opened != 1 {
		t.Fatal("protected repeat did not reuse reader", again, err, opened)
	}
	other := pred
	other.Field = "not-enrolled"
	if sel, err = r.lookupPostingSelection(ctx, cut, raw, other, field, "u1"); sel != nil || !errors.Is(err, fieldvalue.ErrIncompleteCoverage) || opened != 1 {
		t.Fatal("unenrolled field admitted", sel, err, opened)
	}
	// A replacement or delete advances the raw cut. A complete older index
	// must be rejected BEFORE opening the data connection.
	raw.SnapshotID++
	if sel, err = r.lookupPostingSelection(ctx, cut, raw, pred, field, "u1"); sel != nil || !errors.Is(err, fieldvalue.ErrIncompleteCoverage) || opened != 1 {
		t.Fatal(sel, err, opened)
	}
	// Only a trusted full-content transition can admit the old physical index
	// for the new raw cut. The resulting selection binds the NEW raw snapshot.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	verified := raw
	verified.maintenanceContent = maintenanceContentVersion
	job := MaintenanceJob{Collection: fieldValueScope(held.Coverage.Scope), Base: MaintenanceBase{raw.TableUUID, 11}}
	if err = a.carryMaintenanceCoverage(ctx, tx, job, &verified); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if sel, err = r.lookupPostingSelection(ctx, cut, raw, pred, field, "u1"); err != nil || sel == nil {
		t.Fatal("verified rewrite lost index", err)
	}
	ids, ok = sel.Records(cut.tenant, pred.Side, raw.TableUUID, raw.SnapshotID, QueryPlan{Predicates: []QueryPredicate{pred}}, map[string]QueryField{id: field})
	if !ok || len(ids) != 1 || ids[0] != "record-one" {
		t.Fatal("alias bound wrong raw cut", ids, ok)
	}
	if _, ok = sel.Records(cut.tenant, pred.Side, raw.TableUUID, 11, QueryPlan{Predicates: []QueryPredicate{pred}}, map[string]QueryField{id: field}); ok {
		t.Fatal("selection escaped its raw snapshot")
	}
	// An older publisher can advance population coverage without knowing this
	// new field descriptor. The descriptor's own source binding must reject it.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='12' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if sel, err = r.lookupPostingSelection(ctx, cut, raw, pred, field, "u1"); sel != nil || !errors.Is(err, fieldvalue.ErrIncompleteCoverage) || opened != 1 {
		t.Fatal("stale field descriptor admitted", sel, err, opened)
	}
	var uses, pins int
	if err = a.control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1),(SELECT count(*) FROM lake_admission.field_value_pins WHERE namespace=$1 AND token<>$2 AND until_at>clock_timestamp())`, a.namespace, held.token).Scan(&uses, &pins); err != nil || uses != 0 || pins != 0 {
		t.Fatal(uses, pins, err)
	}
}

func TestSelectionFieldIdentity(t *testing.T) {
	for _, tc := range []struct {
		field QueryField
		path  string
	}{
		{QueryField{Path: []string{"a.b", "id"}, Type: "string"}, `$["a.b"]["id"]`},
		{QueryField{Array: []string{}, Nested: [][]string{{"owners"}}, Path: []string{"id"}, Type: "string"}, `$[]["owners"][]["id"]`},
	} {
		id, err := selectionFieldID("t", "c", tc.field)
		if err != nil || id != jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, tc.path) {
			t.Fatal(id, err)
		}
	}
}

func TestPostingSelectionBounds(t *testing.T) {
	db := stageTestDB(t)
	// Substitute only the Iceberg table function with a local table. The
	// production scoped/typed SQL, sentinel handling and byte limits are used.
	_, err := db.Exec(`CREATE TABLE postings AS SELECT 't' tenant,'ns' namespace,'c' collection,'f' field_id,'string' value_type,'digest' value_digest,'key' digest_key_id,'id' record_id,1::BIGINT record_revision;
CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE SELECT * FROM postings`)
	if err != nil {
		t.Fatal(err)
	}
	read := func() ([]string, bool, error) {
		return readPostingSelection(context.Background(), db, TableSnapshot{MetadataLocation: "unused", SnapshotID: 7}, fieldvalue.Scope{Tenant: "t", Namespace: "ns", Collection: "c"}, "f", "string", "digest", "key")
	}
	for _, tc := range []struct {
		name, sql string
		count     int
		complete  bool
	}{
		{"one", "", 1, true},
		{"wrong-tenant", `UPDATE postings SET tenant='other'`, 0, true},
		{"wrong-type", `UPDATE postings SET tenant='t',value_type='integer'`, 0, true},
		{"wrong-key", `UPDATE postings SET value_type='string',digest_key_id='other'`, 0, true},
		{"at-limit", fmt.Sprintf(`UPDATE postings SET digest_key_id='key'; INSERT INTO postings SELECT postings.* REPLACE ('id'||i::VARCHAR AS record_id) FROM postings CROSS JOIN range(%d) r(i)`, queryspec.MaxSelectionRecords-1), queryspec.MaxSelectionRecords, true},
		{"overflow", `INSERT INTO postings SELECT * FROM postings LIMIT 1`, 0, false},
		{"large-id", `DELETE FROM postings; INSERT INTO postings VALUES ('t','ns','c','f','string','digest','key',repeat('x',4097),1)`, 0, false},
		{"empty", `DELETE FROM postings`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.sql != "" {
				if _, err := db.Exec(tc.sql); err != nil {
					t.Fatal(err)
				}
			}
			ids, complete, err := read()
			if err != nil || len(ids) != tc.count || complete != tc.complete {
				t.Fatal(len(ids), complete, err)
			}
		})
	}
}

func TestPostingSelectionDigestBoundsPreserveMembership(t *testing.T) {
	db := stageTestDB(t)
	_, err := db.Exec(`CREATE TABLE postings AS SELECT 't' tenant,'ns' namespace,'c' collection,'f' field_id,'string' value_type,digest value_digest,'key' digest_key_id,digest record_id,1::BIGINT record_revision FROM (VALUES ('a'),('b'),('c'),('d'),('e')) v(digest);
CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE SELECT * FROM postings`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name         string
		probes, want []string
	}{
		{"unsorted-with-gap", []string{"e", "a", "c"}, []string{"a", "c", "e"}},
		{"duplicate-probe", []string{"e", "a", "e"}, []string{"a", "e"}},
		{"one", []string{"c"}, []string{"c"}},
		{"absent", []string{"0", "z"}, nil},
		{"empty", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := slices.Clone(tc.probes)
			ids, complete, err := readPostingSelections(context.Background(), db, TableSnapshot{MetadataLocation: "unused", SnapshotID: 1}, fieldvalue.Scope{Tenant: "t", Namespace: "ns", Collection: "c"}, "f", "string", tc.probes, "key")
			slices.Sort(ids)
			if err != nil || !complete || !slices.Equal(ids, tc.want) || !slices.Equal(before, tc.probes) {
				t.Fatal(ids, complete, err, tc.probes)
			}
		})
	}
	// A bounded-optimization refusal must not touch storage or masquerade as
	// a complete empty selection. nil DB makes an accidental query fail loudly.
	if ids, complete, err := readPostingSelections(context.Background(), nil, TableSnapshot{}, fieldvalue.Scope{}, "f", "string", make([]string, queryspec.MaxSelectionRecords+1), "key"); err != nil || complete || ids != nil {
		t.Fatal(ids, complete, err)
	}
}

func TestSmallPreparedJoinScanChoice(t *testing.T) {
	plan := QueryPlan{Version: queryspec.JoinTreeV1, Relations: []string{"link"}}
	left := &projectionArtifact{RowCount: 6000, FileCount: 8}
	right := &projectionArtifact{RowCount: 2192, FileCount: 8}
	cut := QueryCut{tables: map[string]TableSnapshot{"a": {projectionArtifact: left}, "b": {projectionArtifact: right}}}
	if !smallPreparedJoin(cut, plan) {
		t.Fatal("small join paid for posting lookups")
	}
	right.RowCount++
	if smallPreparedJoin(cut, plan) {
		t.Fatal("larger graph lost pruning")
	}
	right.RowCount--
	left.FileCount++
	if smallPreparedJoin(cut, plan) {
		t.Fatal("fragmented graph lost pruning")
	}
	left.FileCount = 1
	plan.Relations = nil
	if smallPreparedJoin(cut, plan) {
		t.Fatal("single-collection lookup changed")
	}
}
