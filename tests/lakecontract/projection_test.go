package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"jsonstorage/internal/lakerecords"
	"os"
	"reflect"
	"testing"
)

// Qualify maintained schema/property publication before using it for projection
// registration. No custom REST commits or replacement tables are involved.
func TestLakeProjectionDDL(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, _, _, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "old", `{"key":"old"}`))
	before := batchState(t, warehouse)
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, stmt := range []string{"ALTER TABLE " + before.table + " ADD COLUMN p_0001 VARCHAR", "ALTER TABLE " + before.table + " ADD COLUMN p_0001_s INTEGER", "ALTER TABLE " + before.table + " ADD COLUMN p_0001_h VARCHAR"} {
		if _, err = tx.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = tx.ExecContext(ctx, `CALL set_iceberg_table_properties(?, map(['jsonstorage.projections.v1'], [?]))`, before.table, `[{"alias":"p_0001","path":["key"],"type":"string"}]`); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	after := batchState(t, warehouse)
	fresh, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	rows, err := fresh.QueryContext(ctx, `SELECT * FROM iceberg_table_properties(?)`, before.table)
	if err != nil {
		t.Fatal(err)
	}
	columns, _ := rows.Columns()
	t.Logf("properties columns=%v", columns)
	found := false
	for rows.Next() {
		var k, v string
		if err = rows.Scan(&k, &v); err != nil {
			t.Fatal(err)
		}
		if k == "jsonstorage.projections.v1" {
			found = true
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if !found {
		t.Fatal("registry missing")
	}
	var value sql.NullString
	// Pinned scans use the snapshot's schema, NOT the metadata's newest schema.
	if err = fresh.QueryRowContext(ctx, `SELECT p_0001 FROM iceberg_scan(?,snapshot_from_id:=?)`, after.path, after.snapshot).Scan(&value); err == nil {
		t.Fatal("old snapshot unexpectedly exposed future column")
	}
	if before.snapshot != after.snapshot {
		t.Fatal("DDL changed data snapshot")
	}
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{"key": {Path: []string{"key"}, Type: "string"}}}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "key", `"old"`)}}
	if got, e := reader.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 4096}); e != nil || got.Count != 1 || got.Strategy != "pinned_raw_json" {
		t.Fatalf("schema-only registry applied to old snapshot: %+v %v", got, e)
	}
	if _, err = fresh.ExecContext(ctx, "INSERT INTO "+before.table+" (record_id,p_0001,p_0001_s) VALUES ('new','value',4)"); err != nil {
		t.Fatal(err)
	}
	latest := batchState(t, warehouse)
	if err = fresh.QueryRowContext(ctx, `SELECT p_0001 FROM iceberg_scan(?,snapshot_from_id:=?) WHERE record_id='old'`, latest.path, latest.snapshot).Scan(&value); err != nil || value.Valid {
		t.Fatalf("new snapshot must expose NULL for old row: %+v %v", value, err)
	}
	t.Logf("atomic columns + registry; schema-only commit leaves pinned data schema unchanged; next data snapshot exposes unprojected old rows as NULL; warehouse=%s", warehouse)
}

func TestLakeScalarProjections(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, control, s, a, c := queueFixture(t)
	old := newQueueWrite(t, a, c, "old", `{"key":"match","amount":9007199254740993,"enabled":true}`)
	publishQueue(t, a, old)
	reader := lakeQueryReader(t, a, warehouse)
	oldCut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	pa, err := lakerecords.NewAdmission(control, projected, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	raw := map[string]map[string]string{c.CollectionID: {"old": string(old.Raw), "new": `{"key":"match","amount":7,"enabled":true,"Name":"upper","name":"lower","items":[{"name":"editor","version":8}]}`, "null": `{"key":null,"amount":-2}`, "mismatch": `{"key":3,"amount":"7"}`, "missing": `{}`}}
	raw[c.CollectionID]["decimal"] = `{"key":"numeric","amount":1.0,"enabled":"true"}`
	raw[c.CollectionID]["exponent"] = `{"key":"numeric","amount":1e0}`
	raw[c.CollectionID]["overflow"] = `{"key":"numeric","amount":9223372036854775808}`
	var writes []lakerecords.Write
	for id, b := range raw[c.CollectionID] {
		if id != "old" {
			writes = append(writes, newQueueWrite(t, pa, c, id, b))
		}
	}
	publishQueue(t, pa, writes...)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{
		"key": {Path: []string{"key"}, Type: "string"}, "amount": {Path: []string{"amount"}, Type: "integer"}, "enabled": {Path: []string{"enabled"}, Type: "boolean"}, "Name": {Path: []string{"Name"}, Type: "string"}, "name": {Path: []string{"name"}, Type: "string"}, "item": {Array: []string{"items"}, Path: []string{"name"}, Type: "string"},
	}}}}
	limits := lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20}
	base := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records"}
	var plans []lakerecords.QueryPlan
	for _, pred := range []lakerecords.QueryPredicate{lakeEq("left", "key", `"match"`), {Side: "left", Field: "key", Op: "null"}, {Side: "left", Field: "key", Op: "missing"}, lakeEq("left", "amount", `9007199254740993`), lakeEq("left", "enabled", `true`), lakeEq("left", "Name", `"upper"`), lakeEq("left", "name", `"upper"`)} {
		p := base
		p.Predicates = []lakerecords.QueryPredicate{pred}
		plans = append(plans, p)
		p.Mode = "count"
		plans = append(plans, p)
	}
	sum := base
	sum.Mode, sum.SumField = "sum", "amount"
	sum.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "key", `"match"`)}
	plans = append(plans, sum)
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range plans {
		got, e := reader.Execute(ctx, cut, cat, p, limits)
		want := queryOracle(t, raw, cat, p)
		if e != nil || got.Strategy != "pinned_typed_scalar" || !got.Complete || got.Count != want.Count || !reflect.DeepEqual(got.Records, want.Records) || !reflect.DeepEqual(got.Sum, want.Sum) {
			t.Fatalf("typed oracle %d got %+v want %+v: %v", i, got, want, e)
		}
	}
	if got, e := reader.Execute(ctx, oldCut, cat, plans[0], limits); e != nil || got.Strategy != "pinned_raw_json" || got.Count != 1 || got.Records[0].Raw != string(old.Raw) {
		t.Fatalf("old schema cut: %+v %v", got, e)
	}
	array := base
	array.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "item", `"editor"`)}
	if got, e := reader.Execute(ctx, cut, cat, array, limits); e != nil || got.Strategy != "pinned_raw_json" || got.Count != 1 {
		t.Fatalf("array fallback: %+v %v", got, e)
	}
	// A reconstructed, non-inferring worker must still maintain the registered
	// columns. No-op stays a no-op; changed data advances all representations.
	noop := newQueueWrite(t, a, c, "new", raw[c.CollectionID]["new"])
	before := batchState(t, warehouse)
	if receipt := publishQueue(t, a, noop)[0]; !receipt.Unchanged {
		t.Fatal("same bytes rewrote projection")
	}
	if batchState(t, warehouse).snapshot != before.snapshot {
		t.Fatal("no-op made snapshot")
	}
	publishQueue(t, a, newQueueWrite(t, a, c, "new", `{"key":"changed","amount":17,"enabled":false}`))
	fresh, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, e := reader.Execute(ctx, fresh, cat, plans[0], limits); e != nil || got.Count != 1 || got.Records[0].ID != "old" {
		t.Fatalf("replacement projection: %+v %v", got, e)
	}
	// Tampering with the value alone must fail even when it would be filtered
	// out. The field proof is checked before predicate pruning.
	state := batchState(t, warehouse)
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wire string
	if err = db.QueryRowContext(ctx, `SELECT value FROM iceberg_table_properties(?) WHERE key='jsonstorage.projections.v1'`, state.table).Scan(&wire); err != nil {
		t.Fatal(err)
	}
	var registry []struct {
		Alias string
		Path  []string
		Type  string
	}
	if err = json.Unmarshal([]byte(wire), &registry); err != nil {
		t.Fatal(err)
	}
	alias := ""
	for _, p := range registry {
		if reflect.DeepEqual(p.Path, []string{"key"}) && p.Type == "string" {
			alias = p.Alias
		}
	}
	if alias == "" {
		t.Fatal("missing inferred alias")
	}
	if _, err = db.ExecContext(ctx, "UPDATE "+state.table+" SET "+alias+"='tampered' WHERE record_id='new'"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	bad, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, e := reader.Execute(ctx, bad, cat, plans[0], limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
		t.Fatalf("corrupt projection accepted: %+v %v", got, e)
	}
	lagging := cat
	lagging.Collections = make(map[string]lakerecords.QueryCollection)
	for name, col := range cat.Collections {
		col.ValidateTypes = true
		lagging.Collections[name] = col
	}
	if got, e := reader.Execute(ctx, bad, lagging, plans[0], limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
		t.Fatalf("corruption must dominate simultaneous schema mismatch: %+v %v", got, e)
	}
	if got, e := reader.Execute(ctx, cut, cat, sum, limits); e != nil || got.Sum == nil || *got.Sum != "9007199254741000" {
		t.Fatalf("held projection cut drifted: %+v %v", got, e)
	}
	t.Logf("%d scalar oracle plans; old rows/schema snapshots, arrays, no-op, reconstructed writer, replacement and corruption guard; warehouse=%s", len(plans), warehouse)
}
