package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/records"
)

type scaleFamily struct{ source, target, account, owner, array, first, second, wantFirst, wantSecond string }

var scaleFamilies = []scaleFamily{
	{"intune_devices", "entra_users", "account", "userId", "detectedApps", "displayName", "version", "Notepad++", "8.6.2"},
	{"orders", "customers", "store", "customerId", "lineItems", "sku", "fulfillment", "widget-A", "backordered"},
	{"cloud_resources", "principals", "project", "principalId", "bindings", "role", "environment", "roles/viewer", "prod"},
}

func scalePath(keys ...string) string {
	p := "$"
	for _, k := range keys {
		if k == "*" {
			p += "[*]"
		} else {
			b, _ := json.Marshal(k)
			p += "[" + string(b) + "]"
		}
	}
	return p
}

// SQL generates payloads; the oracle below separately uses Go branches/sets.
// All interpolation is fixture-owned, not proposals, JSON keys, or user SQL.
func scaleFixtureSQL(f scaleFamily, from, to int, tenant string, targets bool) string {
	base := "json_object(" + quote(f.account) + ",'a'||(i%4)::VARCHAR,'id','u'||(i%97)::VARCHAR,'name','Person '||(i%97)::VARCHAR)"
	if !targets {
		base = "json_object(" + quote(f.account) + ",'a'||(i%4)::VARCHAR," + quote(f.owner) + ",'u'||(i%97)::VARCHAR,'label','record-'||i::VARCHAR"
		noise := []string{}
		for k := 0; k < 16; k++ {
			noise = append(noise, fmt.Sprintf("sha256(i::VARCHAR||':%d')", k))
		}
		base += ",'_padding'," + strings.Join(noise, "||")
		item := func(a, b string) string {
			return "json_object(" + quote(f.first) + "," + quote(a) + "," + quote(f.second) + "," + quote(b) + ")"
		}
		good := item(f.wantFirst, f.wantSecond)
		arr := "CASE i%6 WHEN 0 THEN json_array(" + good + ") WHEN 1 THEN json_array(" + good + "," + good + ") WHEN 2 THEN json_array(" + item(f.wantFirst, "other") + "," + item("other", f.wantSecond) + ") WHEN 3 THEN NULL ELSE json_array() END"
		base = "CASE WHEN i%6=4 THEN " + base + ") ELSE " + base + "," + quote(f.array) + "," + arr + ") END"
	}
	source := f.source
	if targets {
		source = f.target
	}
	where := ""
	if targets {
		where = " WHERE NOT (i%4=3 AND i%97=96)"
	}
	return fmt.Sprintf("SELECT %s::VARCHAR AS tenant, %s||':'||i::VARCHAR AS id, %s::VARCHAR AS \"source\", (%s)::VARCHAR AS data FROM range(%d,%d) x(i)%s", quote(tenant), quote(source), quote(source), base, from, to, where)
}

func scaleInfer(t *testing.T, ctx context.Context, db *sql.DB, source, table string) scaleSource {
	t.Helper()
	rows, err := db.QueryContext(ctx, "SELECT id,data FROM ingest LIMIT 32")
	if err != nil {
		t.Fatal(err)
	}
	docs := []records.SampleRecord{}
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			t.Fatal(err)
		}
		docs = append(docs, records.SampleRecord{ID: id, Revision: 1, Data: json.RawMessage(raw)})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	cat, err := records.InferSample(ctx, docs)
	if err != nil || !cat.Complete {
		t.Fatal("schema inference", err)
	}
	return scaleSource{ID: source, Table: table, Fields: cat.Fields}
}

func scaleOracle(p scalePlan, n int) int64 {
	var f scaleFamily
	for _, v := range scaleFamilies {
		if v.source == p.Source {
			f = v
		}
	}
	count := int64(0)
	related := map[string]bool{}
	for i := 0; i < n; i++ {
		account, owner := fmt.Sprintf("a%d", i%4), fmt.Sprintf("u%d", i%97)
		root := map[string]string{scalePath(f.account): account, scalePath(f.owner): owner, scalePath("label"): fmt.Sprintf("record-%d", i)}
		match := true
		for _, w := range p.Where {
			v, ok := root[w.Field]
			match = match && ok && v == w.Equals
		}
		items := []map[string]string{}
		good := map[string]string{scalePath(f.array, "*", f.first): f.wantFirst, scalePath(f.array, "*", f.second): f.wantSecond}
		switch i % 6 {
		case 0:
			items = append(items, good)
		case 1:
			items = append(items, good, good)
		case 2:
			items = append(items, map[string]string{scalePath(f.array, "*", f.first): f.wantFirst, scalePath(f.array, "*", f.second): "other"}, map[string]string{scalePath(f.array, "*", f.first): "other", scalePath(f.array, "*", f.second): f.wantSecond})
		}
		for _, a := range p.Any {
			found := false
			for _, item := range items {
				good := true
				for _, w := range a.Where {
					v, ok := item[w.Field]
					good = good && ok && v == w.Equals
				}
				found = found || good
			}
			match = match && found
		}
		if match {
			count++
			if !(i%4 == 3 && i%97 == 96) {
				related[account+":"+owner] = true
			}
		}
	}
	if p.Operation == "related_count" {
		return int64(len(related))
	}
	return count
}

type scaleCase struct {
	ID, Question string
	Plan         scalePlan
}

func scaleCases() []scaleCase {
	var out []scaleCase
	for _, f := range scaleFamilies {
		p := scalePlan{Status: "proposed", Source: f.source, Operation: "record_count", Where: []scaleCondition{}, Any: []scaleAny{{Field: scalePath(f.array), Where: []scaleCondition{{scalePath(f.array, "*", f.first), f.wantFirst}, {scalePath(f.array, "*", f.second), f.wantSecond}}}}}
		out = append(out, scaleCase{f.source + "_same_element", fmt.Sprintf("How many %s have at least one %s element with %s equal to %q and %s equal to %q on that same element? Count parent records, not elements.", f.source, f.array, f.first, f.wantFirst, f.second, f.wantSecond), p})
		r := p
		r.Operation = "related_count"
		r.Relationship = f.source + "_owner"
		out = append(out, scaleCase{f.source + "_compound_join", fmt.Sprintf("How many distinct %s records are connected through the approved %s_owner relationship to %s having a %s element with %s %q and %s %q on the same element?", f.target, f.source, f.source, f.array, f.first, f.wantFirst, f.second, f.wantSecond), r})
		s := p
		s.Where = []scaleCondition{{scalePath(f.account), "a0"}}
		out = append(out, scaleCase{f.source + "_scoped", fmt.Sprintf("Count %s where %s is a0 and at least one %s element has %s %q and %s %q together.", f.source, f.account, f.array, f.first, f.wantFirst, f.second, f.wantSecond), s})
		independent := p
		independent.Any = []scaleAny{{Field: scalePath(f.array), Where: []scaleCondition{{scalePath(f.array, "*", f.first), f.wantFirst}}}, {Field: scalePath(f.array), Where: []scaleCondition{{scalePath(f.array, "*", f.second), f.wantSecond}}}}
		out = append(out, scaleCase{f.source + "_independent_elements", fmt.Sprintf("How many %s have some %s element with %s %q, and some (possibly different) element with %s %q?", f.source, f.array, f.first, f.wantFirst, f.second, f.wantSecond), independent})
	}
	// This counterexample is essential: an unscoped broad join may produce the
	// same aggregate even after dropping a compound key. Restricting the source
	// account makes that incorrect implementation overcount target records.
	for i, f := range scaleFamilies {
		p := out[i*4+1].Plan
		p.Where = []scaleCondition{{scalePath(f.account), "a0"}}
		out = append(out, scaleCase{f.source + "_compound_join_scoped", fmt.Sprintf("How many distinct %s records are related through %s_owner to %s where %s is a0 and a single %s element has %s %q and %s %q?", f.target, f.source, f.source, f.account, f.array, f.first, f.wantFirst, f.second, f.wantSecond), p})
	}
	return out
}

func scaleLog(t *testing.T, kind string, value any) {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(kind + " " + string(b))
}

type scaleObservation struct {
	Case          string         `json:"case"`
	Route         string         `json:"route"`
	Cache         string         `json:"cache"`
	RowsPerFamily int            `json:"rows_per_family"`
	Count         int64          `json:"count"`
	Expected      int64          `json:"expected"`
	ElapsedMS     int64          `json:"elapsed_ms"`
	Error         string         `json:"error,omitempty"`
	Profile       map[string]any `json:"engine_profile,omitempty"`
}

func scaleExecute(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, tc scaleCase, n int, typed bool, cache string) bool {
	t.Helper()
	stmt, args, err := c.compile(tc.Plan, "a", typed)
	if err != nil {
		t.Fatal(err)
	}
	o := scaleObservation{Case: tc.ID, RowsPerFamily: n, Expected: scaleOracle(tc.Plan, n), Route: "raw", Cache: cache}
	if typed {
		o.Route = "typed"
	}
	// Engine counters are diagnostics, NOT a claim that remote physical reads are
	// fully instrumented. Fresh engine does not flush MinIO/OS page caches.
	runSQL(t, ctx, db, "SET enable_profiling='json'")
	runSQL(t, ctx, db, "SET profiling_output='/tmp/scale-query-profile.json'")
	started := time.Now()
	qctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = db.QueryRowContext(qctx, stmt, args...).Scan(&o.Count)
	cancel()
	o.ElapsedMS = time.Since(started).Milliseconds()
	if err != nil {
		o.Error = err.Error()
	}
	if raw, e := os.ReadFile("/tmp/scale-query-profile.json"); e == nil && err == nil {
		var profile map[string]any
		if json.Unmarshal(raw, &profile) == nil {
			o.Profile = map[string]any{}
			for _, key := range []string{"total_bytes_read", "cumulative_rows_scanned", "system_peak_buffer_memory", "system_peak_temp_dir_size"} {
				o.Profile[key] = profile[key]
			}
		}
	}
	_, _ = db.ExecContext(ctx, "PRAGMA disable_profiling")
	scaleLog(t, "SCALE_QUERY", o)
	return err == nil && o.Count == o.Expected
}

func TestScaleAccuracy(t *testing.T) {
	if os.Getenv("ARCHITECTURE_SCALE") != "1" {
		t.Skip("explicit scale qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	maxRows := 100000
	if os.Getenv("SCALE_PROFILE") == "large" {
		maxRows = 1000000
	}
	// Count is TOTAL primary records, divided equally among three families.
	levels := []int{10000, 100000}
	if maxRows > 100000 {
		levels = append(levels, maxRows)
	}
	binding := fmt.Sprintf("scale_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	runSQL(t, ctx, db, "CREATE TABLE lake.scale_raw(tenant VARCHAR,id VARCHAR,source VARCHAR,data VARCHAR)")
	catalog := scaleCatalog{}
	specs := map[string]string{}
	// Schema inference and projection construction run once per bounded ingest
	// batch, not once per query or once per matching record set. This fixture
	// contains stable string/list types; general drift is NOT qualified here.
	ingest := func(f scaleFamily, from, to int, tenant string, targets bool) {
		source := f.source
		if targets {
			source = f.target
		}
		runSQL(t, ctx, db, "CREATE OR REPLACE TEMP TABLE ingest AS "+scaleFixtureSQL(f, from, to, tenant, targets))
		spec := scaleStructure(t, ctx, db)
		known, exists := specs[source]
		if exists && known != spec {
			t.Fatal("fixture schema drift requires explicit handling", source)
		}
		if !exists {
			specs[source] = spec
			cat := scaleInfer(t, ctx, db, source, fmt.Sprintf("scale_typed_%d", len(catalog.Sources)))
			catalog.Sources = append(catalog.Sources, cat)
		}
		s, _ := catalog.source(source)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.scale_raw SELECT * FROM ingest"); err != nil {
			t.Fatal(err)
		}
		prefix := "INSERT INTO lake." + scaleIdentifier(s.Table)
		if !exists {
			prefix = "CREATE TABLE lake." + scaleIdentifier(s.Table) + " AS"
		}
		// The pinned engine's strict transform rejects absent keys. Each batch
		// above has the identical inferred structure (including string types), so
		// the non-strict transform supplies null for absent optional fields here.
		// Presence is retained separately; the current query language deliberately
		// does not expose missing/null predicates or unsafe numeric conversions.
		// Independent top-level columns avoid making a correlated array predicate
		// carry an entire wide STRUCT (including unrelated opaque fields).
		var shape map[string]any
		if err := json.Unmarshal([]byte(spec), &shape); err != nil {
			t.Fatal(err)
		}
		keys := []string{}
		for k := range shape {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		columns := []string{"tenant", "id", "present_fields"}
		for _, k := range keys {
			columns = append(columns, "doc."+scaleIdentifier(k)+" AS "+scaleIdentifier("p_"+k))
		}
		if _, err = tx.ExecContext(ctx, prefix+" SELECT "+strings.Join(columns, ",")+" FROM (SELECT tenant,id,json_keys(data) AS present_fields,json_transform(data,"+quote(spec)+") AS doc FROM ingest)"); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range scaleFamilies {
		ingest(f, 0, 388, "a", true)
		ingest(f, 0, 388, "b", true)
		ingest(f, 0, 1000, "b", false)
		catalog.Relationships = append(catalog.Relationships, scaleRelationship{ID: f.source + "_owner", From: f.source, To: f.target, Keys: [][2]string{{scalePath(f.account), scalePath(f.account)}, {scalePath(f.owner), scalePath("id")}}})
	}
	// Optional preflight isolates prompt/schema defects from the large-data
	// experiment. It still executes against synthetic rows and uses the oracle.
	if os.Getenv("SCALE_MODEL_PREFLIGHT") == "1" {
		if failures := scaleLive(t, ctx, db, catalog, scaleCases(), 0); failures != 0 {
			t.Fatalf("model preflight failed: %d", failures)
		}
		t.Log("SCALE_COMPLETE model preflight only; no scale claim")
		return
	}
	cases := scaleCases()
	previous := 0
	failures := 0
	typedFailures, rawFailures, modelFailures := 0, 0, 0
	for _, total := range levels {
		n := total / 3
		started := time.Now()
		for _, f := range scaleFamilies {
			for start := previous; start < n; start += 20000 {
				ingest(f, start, min(start+20000, n), "a", false)
			}
		}
		var rawBytes int64
		if err := db.QueryRowContext(ctx, "SELECT sum(octet_length(encode(data))) FROM lake.scale_raw").Scan(&rawBytes); err != nil {
			t.Fatal(err)
		}
		var fileBytes, files int64
		if err := postgres(t).QueryRowContext(ctx, "SELECT coalesce(sum(file_size_bytes),0),count(*) FROM "+binding+".ducklake_data_file").Scan(&fileBytes, &files); err != nil {
			t.Fatal(err)
		}
		scaleLog(t, "SCALE_DATA", map[string]any{"binding": binding, "primary_records": 3 * n, "raw_logical_bytes": rawBytes, "registered_raw_plus_typed_bytes": fileBytes, "registered_files": files, "ingest_and_measure_ms": time.Since(started).Milliseconds(), "duckdb_memory_limit_bytes": 256000000})
		storage, err := postgres(t).QueryContext(ctx, "SELECT t.table_name,sum(f.file_size_bytes),count(*) FROM "+binding+".ducklake_data_file f JOIN "+binding+".ducklake_table t ON t.table_id=f.table_id WHERE t.end_snapshot IS NULL GROUP BY t.table_name ORDER BY t.table_name")
		if err != nil {
			t.Fatal(err)
		}
		for storage.Next() {
			var name string
			var size, count int64
			if err := storage.Scan(&name, &size, &count); err != nil {
				t.Fatal(err)
			}
			scaleLog(t, "SCALE_STORAGE", map[string]any{"primary_records": 3 * n, "table": name, "registered_bytes": size, "files": count})
		}
		err = storage.Err()
		storage.Close()
		if err != nil {
			t.Fatal(err)
		}
		// Reopen each route to remove writer/reader engine caches. Object-store and
		// OS caches remain, so deliberately do not label these reads fully cold.
		for _, typed := range []bool{true, false} {
			reader := openLake(t, ctx, binding, false)
			for _, tc := range cases {
				if !scaleExecute(t, ctx, reader, catalog, tc, n, typed, "fresh_engine_sequence") {
					failures++
					if typed {
						typedFailures++
					} else {
						rawFailures++
					}
				}
			}
			if !scaleExecute(t, ctx, reader, catalog, cases[0], n, typed, "repeat") {
				failures++
				if typed {
					typedFailures++
				} else {
					rawFailures++
				}
			}
			reader.Close()
		}
		previous = n
	}
	if os.Getenv("SCALE_LIVE_MODEL") == "1" {
		modelFailures = scaleLive(t, ctx, db, catalog, cases, previous)
		failures += modelFailures
	}
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "SCALE_COMPLETE", map[string]any{"failures": failures, "typed_failures": typedFailures, "raw_failures": rawFailures, "model_failures": modelFailures, "primary_records": 3 * previous, "cgroup_memory_peak": strings.TrimSpace(string(peak)), "live_model": os.Getenv("SCALE_LIVE_MODEL") == "1", "production_api": false})
	if failures != 0 {
		t.Fatalf("scale/accuracy gate failed: %d query failures or mismatches", failures)
	}
}

func TestScalePlanValidation(t *testing.T) {
	f := scaleFamilies[0]
	docs := []records.SampleRecord{{ID: "1", Revision: 1, Data: json.RawMessage(`{"account":"a0","userId":"u1","detectedApps":[{"displayName":"Notepad++","version":"8.6.2"}]}`)}}
	cat, err := records.InferSample(context.Background(), docs)
	if err != nil {
		t.Fatal(err)
	}
	c := scaleCatalog{Sources: []scaleSource{{ID: f.source, Table: "typed", Fields: cat.Fields}}}
	p := scaleCases()[0].Plan
	for _, typed := range []bool{true, false} {
		stmt, args, err := c.compile(p, "tenant'; DROP TABLE x;--", typed)
		if err != nil || strings.Contains(stmt, "DROP TABLE") || len(args) == 0 {
			t.Fatal(stmt, err)
		}
	}
	for _, body := range []string{`{"status":"proposed","status":"abstained"}`, `{"sql":"select 1"}`, `{} {}`} {
		if _, err := scaleDecode([]byte(body)); err == nil {
			t.Fatal("invalid accepted")
		}
	}
	bad := p
	bad.Operation = "sql"
	if _, _, err := c.compile(bad, "a", true); err == nil {
		t.Fatal("SQL accepted")
	}
	bad = p
	bad.Operation = "related_count"
	bad.Relationship = "guessed"
	if _, _, err := c.compile(bad, "a", true); err == nil {
		t.Fatal("guessed join accepted")
	}
	bad = p
	bad.Where = []scaleCondition{{scalePath(f.array, "*", f.first), "Notepad++"}}
	if _, _, err := c.compile(bad, "a", true); err == nil {
		t.Fatal("array child outside quantifier accepted")
	}
	// Same-element vs independent quantifiers must disagree on the trap fixture.
	if a, b := scaleOracle(scaleCases()[0].Plan, 12), scaleOracle(scaleCases()[3].Plan, 12); a != 4 || b != 6 {
		t.Fatal(a, b)
	}
	b, _ := json.Marshal(p)
	decoded, err := scaleDecode(b)
	if err != nil || !reflect.DeepEqual(p, decoded) {
		t.Fatal(err)
	}
}
