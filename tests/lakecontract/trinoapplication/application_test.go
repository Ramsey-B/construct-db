// Package trinoapplication qualifies an independently built application. Writes
// go only through HTTP; PostgreSQL and Trino are read-only assertion surfaces.
package trinoapplication

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
	"jsonstorage/tests/capacitymetrics"
)

type fixture struct {
	t                                     *testing.T
	ctx                                   context.Context
	api, token, prefix, tenant, namespace string
	db                                    *sql.DB
	engine                                *trino.Client
}

func (f fixture) call(col, method, path string, body any, op string) (int, []byte) {
	f.t.Helper()
	var wire []byte
	if raw, ok := body.(string); ok {
		wire = []byte(raw)
	} else if body != nil {
		var err error
		wire, err = json.Marshal(body)
		if err != nil {
			f.t.Fatal(err)
		}
	}
	endpoint := f.api + "/v2/collections/" + url.PathEscape(col) + path
	if col == "" {
		endpoint = f.api + "/v2" + path
	}
	r, err := http.NewRequestWithContext(f.ctx, method, endpoint, strings.NewReader(string(wire)))
	if err != nil {
		f.t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer "+f.token)
	r.Header.Set("Content-Type", "application/json")
	if op != "" {
		r.Header.Set("Idempotency-Key", op)
	}
	response, err := (&http.Client{Timeout: 35 * time.Second}).Do(r)
	if err != nil {
		f.t.Fatal(err)
	}
	defer response.Body.Close()
	wire, err = io.ReadAll(io.LimitReader(response.Body, 2<<20))
	if err != nil {
		f.t.Fatal(err)
	}
	return response.StatusCode, wire
}

func (f fixture) expect(col, method, path string, body any, op string, status int) []byte {
	f.t.Helper()
	code, wire := f.call(col, method, path, body, op)
	if code != status {
		f.t.Fatalf("%s %s%s: %d want %d: %s", method, col, path, code, status, wire)
	}
	return wire
}

func (f fixture) write(col, id, raw string) collectionapi.After {
	f.t.Helper()
	path := "/records/" + url.PathEscape(id)
	var op struct {
		ID string `json:"operation_id"`
	}
	if json.Unmarshal(f.expect(col, "POST", path+"/operations", nil, "", 201), &op) != nil || op.ID == "" {
		f.t.Fatal("missing operation")
	}
	method := "PUT"
	if raw == "" {
		method = "DELETE"
	}
	first := f.expect(col, method, path, raw, op.ID, 202)
	second := f.expect(col, method, path, raw, op.ID, 202)
	var a, b collectionapi.Receipt
	if json.Unmarshal(first, &a) != nil || json.Unmarshal(second, &b) != nil || a.Revision < 1 || a.Revision != b.Revision {
		f.t.Fatal("idempotent admission failed")
	}
	return collectionapi.After{RecordID: id, OperationID: op.ID}
}

func (f fixture) schema(col string, after []collectionapi.After, records map[string]string) (collectionapi.Schema, map[string]string) {
	f.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		code, wire := f.call(col, "POST", "/schema", map[string]any{"after": after}, "")
		var g collectionapi.Schema
		if code == 200 && json.Unmarshal(wire, &g) == nil && g.State == "ready" && g.Complete && g.RecordsSeen == int64(len(records)) {
			var page collectionapi.FieldPage
			if json.Unmarshal(f.expect(col, "POST", "/fields/search", collectionapi.FieldSearch{Generation: g.Generation, Limit: 100}, "", 200), &page) != nil || !page.CoverageComplete || page.NextPath != "" {
				f.t.Fatal("incomplete fields")
			}
			ids := map[string]string{}
			for _, field := range page.Fields {
				ids[field.Path] = field.ID
			}
			return g, ids
		}
		if code != 200 && code != 409 {
			f.t.Fatalf("schema %d: %s", code, wire)
		}
		time.Sleep(200 * time.Millisecond)
	}
	f.t.Fatal("schema deadline")
	return collectionapi.Schema{}, nil
}

// Independent oracle over this small raw fixture, not production extraction,
// hashing, SQL generation or the count summary builder. Statistics in order:
// parents, occurrences, memberships, distinct, duplicates, max multiplicity,
// max distinct values per parent. Array containers are not scalar occurrences.
func oracle(records map[string]string) map[string][7]int64 {
	type values map[string]int64
	fields := map[string]map[string]values{}
	for id, raw := range records {
		var doc map[string]any
		dec := json.NewDecoder(strings.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			panic(err)
		}
		for key, value := range doc {
			keyWire, _ := json.Marshal(key)
			path := "$[" + string(keyWire) + "]"
			items := []any{value}
			if array, ok := value.([]any); ok {
				path += "[]"
				items = array
			}
			for _, v := range items {
				// This fixture's integer domains are below the eight-value index
				// enrollment floor. Booleans/null are never relationship keys.
				// They still must survive raw and ordinary API query checks.
				if _, ok := v.(string); !ok {
					continue
				}
				k := path + "/string"
				if fields[k] == nil {
					fields[k] = map[string]values{}
				}
				if fields[k][id] == nil {
					fields[k][id] = values{}
				}
				wire, _ := json.Marshal(v)
				fields[k][id][string(wire)]++
			}
		}
	}
	out := map[string][7]int64{}
	for k, parents := range fields {
		s := [7]int64{int64(len(parents))}
		multiplicity := map[string]int64{}
		for _, vs := range parents {
			s[6] = max(s[6], int64(len(vs)))
			for v, n := range vs {
				s[1] += n
				s[2]++
				multiplicity[v]++
			}
		}
		s[3] = int64(len(multiplicity))
		for _, n := range multiplicity {
			if n > 1 {
				s[4]++
			}
			s[5] = max(s[5], n)
		}
		out[k] = s
	}
	return out
}

func (f fixture) verify(records map[string]map[string]string, after map[string][]collectionapi.After, prior string) string {
	f.t.Helper()
	started := time.Now()
	var before map[string]struct{}
	if os.Getenv("TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR") == "trino" {
		before = f.remoteReads()
	}
	want := map[string][7]int64{}
	for _, col := range sortedKeys(records) {
		rows := records[col]
		g, ids := f.schema(col, after[col], rows)
		for id, raw := range rows {
			if got := f.expect(col, "GET", "/records/"+url.PathEscape(id), nil, "", 200); string(got) != raw {
				f.t.Fatal("raw bytes changed")
			}
		}
		q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: col, Mode: "records", Output: "left"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
		for _, mode := range []string{"records", "count"} {
			q.Plan.Mode = mode
			var result collectionapi.Result
			if json.Unmarshal(f.expect(col, "POST", "/queries/execute", q, "", 200), &result) != nil || !result.Complete || result.Count != int64(len(rows)) || len(result.ExecutedQueries) != 1 {
				f.t.Fatal("exact query or query trace mismatch")
			}
			if mode == "records" {
				got := map[string]string{}
				for _, r := range result.Records {
					if _, exists := got[r.ID]; exists {
						f.t.Fatal("duplicate record")
					}
					got[r.ID] = r.Raw
				}
				if !reflect.DeepEqual(got, rows) {
					f.t.Fatal("raw query differs")
				}
			}
		}
		q.Plan.Mode, q.Limits.Rows = "records", 1
		var page collectionapi.RecordPage
		if json.Unmarshal(f.expect(col, "POST", "/queries/pages/start", q, "", 200), &page) != nil {
			f.t.Fatal("page response")
		}
		paged := map[string]string{}
		firstToken := page.NextCursor
		for turn := 0; ; turn++ {
			if turn > len(rows) || !page.PageComplete || page.Returned != len(page.Records) || len(page.ExecutedQueries) != 1 {
				f.t.Fatal("invalid page", page)
			}
			for _, r := range page.Records {
				if _, exists := paged[r.ID]; exists {
					f.t.Fatal("duplicate page record")
				}
				paged[r.ID] = r.Raw
			}
			if !page.HasMore {
				break
			}
			var next collectionapi.RecordPage
			if page.NextCursor == "" || json.Unmarshal(f.expect(col, "POST", "/queries/pages/continue", map[string]string{"cursor": page.NextCursor}, "", 200), &next) != nil {
				f.t.Fatal("page continuation")
			}
			page = next
		}
		if !reflect.DeepEqual(paged, rows) {
			f.t.Fatal("paged raw query differs", paged, rows)
		}
		if firstToken != "" {
			f.expect(col, "POST", "/queries/pages/close", map[string]string{"cursor": firstToken}, "", 204)
		}
		for key, stats := range oracle(rows) {
			at := strings.LastIndex(key, "/")
			id := ids[key[:at]]
			if id == "" {
				f.t.Fatalf("missing inferred field %s", key)
			}
			want[col+"/"+id+key[at:]] = stats
		}
	}
	if os.Getenv("TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR") == "trino" && !hasNewRemoteRead(before, f.remoteReads()) {
		f.t.Fatal("foreground queries did not use durable Trino execution")
	}
	deadline := time.Now().Add(120 * time.Second)
	var generation, table, snapshot string
	var requested, completed, ready int64
	for time.Now().Before(deadline) {
		err := f.db.QueryRowContext(f.ctx, `SELECT w.requested,w.completed,p.generation,p.fields_table_name,p.fields_snapshot,
 (SELECT count(*) FROM lake_admission.field_value_work v JOIN lake_admission.collections c USING(namespace,scope)
 WHERE c.namespace=w.namespace AND c.tenant=w.tenant AND v.requested=v.completed AND v.coverage_status='complete' AND NOT v.backfill_required)
 FROM lake_admission.count_summary_projection_work w JOIN lake_admission.count_summary_projections p USING(namespace,tenant)
 WHERE w.namespace=$1 AND w.tenant=$2 AND p.sources->>'version'='3'
 AND (p.sources->>'count')::bigint=$3
 AND NOT EXISTS (SELECT 1 FROM lake_admission.trino_summary_admissions a
 WHERE a.namespace=w.namespace AND a.tenant=w.tenant AND NOT a.host_done)`, f.namespace, f.tenant, len(records)).Scan(&requested, &completed, &generation, &table, &snapshot, &ready)
		if err != nil && err != sql.ErrNoRows {
			f.t.Fatal(err)
		}
		if err == nil && requested == completed && generation != prior && ready == int64(len(records)) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if generation == "" || generation == prior || requested != completed || ready != int64(len(records)) {
		f.t.Fatalf("automatic publication deadline: generation=%s requested=%d completed=%d ready=%d", generation, requested, completed, ready)
	}
	if !regexp.MustCompile(`^[a-z][a-z0-9_]+$`).MatchString(table) || !regexp.MustCompile(`^[0-9]+$`).MatchString(snapshot) {
		f.t.Fatal("invalid descriptor")
	}
	r, err := f.engine.Query(f.ctx, fmt.Sprintf(`SELECT collection,field_id,value_type,keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM lake.fieldvalue."%s" FOR VERSION AS OF %s`, table, snapshot))
	if err != nil {
		f.t.Fatal(err)
	}
	got := map[string][7]int64{}
	for _, row := range r.Rows {
		if len(row) != 10 {
			f.t.Fatal("field result width")
		}
		var keys [3]string
		var stats [7]int64
		for i := range keys {
			if json.Unmarshal(row[i], &keys[i]) != nil {
				f.t.Fatal("field key")
			}
		}
		for i := range stats {
			if json.Unmarshal(row[i+3], &stats[i]) != nil {
				f.t.Fatal("field statistic")
			}
		}
		key := strings.Join(keys[:], "/")
		if _, exists := got[key]; exists {
			f.t.Fatal("duplicate field")
		}
		got[key] = stats
	}
	if !reflect.DeepEqual(got, want) {
		f.t.Fatalf("exact seven-statistic mismatch\ngot %v\nwant %v", got, want)
	}
	f.t.Logf("generation=%s revision=%d collections=%d typed_fields=%d verification_elapsed=%s: exact raw/API queries and all seven Trino statistics; lifecycle cleanup complete", generation, completed, len(records), len(want), time.Since(started).Round(time.Millisecond))
	if budget := os.Getenv("TRINO_APPLICATION_MAX_VERIFY_SECONDS"); budget != "" {
		seconds, err := strconv.Atoi(budget)
		if err != nil || seconds < 1 || seconds > 120 {
			f.t.Fatal("invalid full-path verification budget")
		}
		if time.Since(started) > time.Duration(seconds)*time.Second {
			f.t.Fatalf("exact publication/readback exceeded %d-second readiness budget", seconds)
		}
	}
	return generation
}

func TestFixtureOracle(t *testing.T) {
	got := oracle(map[string]string{
		"one":   `{"members":["a","a","b"],"flag":true,"score":1,"absent":null}`,
		"two":   `{"members":["a"]}`,
		"three": `{"members":[]}`,
	})
	want := map[string][7]int64{`$["members"][]/string`: {2, 4, 3, 2, 1, 2, 2}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("oracle: %v, want %v", got, want)
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func applicationFixture(t *testing.T) fixture {
	if os.Getenv("TRINO_APPLICATION_TEST") != "1" {
		t.Skip("requires isolated built application Compose profile")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	f := fixture{t: t, ctx: ctx, api: "http://127.0.0.1:18093", token: "trino-application-local-test-token", tenant: "trino-application", namespace: "trino_application", prefix: os.Getenv("TRINO_APPLICATION_PREFIX")}
	if tenant := os.Getenv("TRINO_APPLICATION_TENANT"); tenant != "" {
		f.tenant = tenant
	}
	if endpoint := os.Getenv("TRINO_APPLICATION_API"); endpoint != "" {
		f.api = endpoint
	}
	if !regexp.MustCompile(`^[a-z][a-z0-9_]{1,40}$`).MatchString(f.prefix) {
		t.Fatal("set a unique TRINO_APPLICATION_PREFIX; reuse only for verify-only restart")
	}
	var err error
	dsn := os.Getenv("TRINO_APPLICATION_DSN")
	if dsn == "" {
		dsn = "postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable"
	}
	f.db, err = sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.db.Close() })
	endpoint := os.Getenv("TRINO_APPLICATION_ENGINE")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:18080"
	}
	f.engine, err = trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if expected := os.Getenv("TRINO_APPLICATION_EXPECT_WORKERS"); expected != "" {
		workers, err := strconv.Atoi(expected)
		if err != nil || (workers != 2 && workers != 4) {
			t.Fatal("expected worker count must be 2 or 4")
		}
		result, err := f.engine.Query(ctx, "SELECT count(*) FROM system.runtime.nodes WHERE state='active' AND NOT coordinator")
		if err != nil || len(result.Rows) != 1 || len(result.Rows[0]) != 1 || string(result.Rows[0][0]) != expected {
			t.Fatal("unexpected capacity topology", result.Rows, err)
		}
	}
	capacitymetrics.Observe(t)
	return f
}

func TestApplicationAutomaticSummary(t *testing.T) {
	f := applicationFixture(t)
	a, b := f.prefix+"_items", f.prefix+"_people"
	records := map[string]map[string]string{
		a: {"one": `{ "owner":"u1", "members":["u1","u1","u2"], "enabled":true, "score":7, "optional":null }`, "two": `{"owner":"u2","members":["u2"],"enabled":false,"score":7}`, "three": `{"owner":"u1","members":[],"enabled":true,"score":9}`},
		b: {"one": `{"id":"u1","members":["u1","u3"]}`, "two": `{"id":"u2","members":["u2"]}`},
	}
	after := map[string][]collectionapi.After{}
	prior := ""
	verifyOnly := os.Getenv("TRINO_APPLICATION_VERIFY_ONLY") == "1"
	if !verifyOnly {
		var existing int
		if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM lake_admission.collections WHERE namespace=$1 AND tenant=$2`, f.namespace, f.tenant).Scan(&existing); err != nil || existing != 0 {
			t.Fatalf("automatic full-tenant statistics oracle requires a fresh tenant (existing collections=%d): %v", existing, err)
		}
		for _, col := range sortedKeys(records) {
			for _, id := range sortedKeys(records[col]) {
				after[col] = append(after[col], f.write(col, id, records[col][id]))
			}
		}
		prior = f.verify(records, after, "")
	}
	records[a]["one"] = `{"owner":"u3","members":["u3","u3"],"enabled":false,"score":11}`
	delete(records[a], "two")
	if !verifyOnly {
		after[a] = []collectionapi.After{f.write(a, "one", records[a]["one"]), f.write(a, "two", "")}
	}
	generation := f.verify(records, after, prior)
	if expected := os.Getenv("TRINO_APPLICATION_EXPECT_GENERATION"); verifyOnly && expected != "" && expected != generation {
		t.Fatal("restart unexpectedly changed the published generation")
	}
	f.expect(a, "GET", "/records/two", nil, "", 404)
	// Optional two-process phase: persist only a synthetic test cursor and its
	// exact expected response, then verify it after application recreation.
	if path := os.Getenv("TRINO_APPLICATION_CURSOR_FILE"); path != "" {
		var state struct {
			Tenant, Collection, Cursor string
			Expected                   collectionapi.RecordPage
		}
		if verifyOnly && os.Getenv("TRINO_APPLICATION_CURSOR_PREPARE") != "1" {
			wire, err := os.ReadFile(path)
			if err != nil || json.Unmarshal(wire, &state) != nil || state.Tenant != f.tenant || state.Collection != a || state.Cursor == "" {
				t.Fatal("restart cursor fixture", err)
			}
			var got collectionapi.RecordPage
			if json.Unmarshal(f.expect(a, "POST", "/queries/pages/continue", map[string]string{"cursor": state.Cursor}, "", 200), &got) != nil || !reflect.DeepEqual(got, state.Expected) {
				t.Fatal("outstanding cursor changed across application restart", got, state.Expected)
			}
			f.expect(a, "POST", "/queries/pages/close", map[string]string{"cursor": state.Cursor}, "", 204)
			t.Log("outstanding signed cursor survived application recreation with exact original response")
		} else {
			g, _ := f.schema(a, nil, records[a])
			q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: a, Mode: "records", Output: "left"}, Limits: queryspec.Limits{Rows: 1, Bytes: 1 << 20}}
			var first collectionapi.RecordPage
			if json.Unmarshal(f.expect(a, "POST", "/queries/pages/start", q, "", 200), &first) != nil || !first.HasMore || first.NextCursor == "" {
				t.Fatal("restart initial page")
			}
			state.Tenant, state.Collection, state.Cursor = f.tenant, a, first.NextCursor
			if json.Unmarshal(f.expect(a, "POST", "/queries/pages/continue", map[string]string{"cursor": state.Cursor}, "", 200), &state.Expected) != nil {
				t.Fatal("restart expected page")
			}
			wire, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := file.Write(wire)
			closeErr := file.Close()
			if writeErr != nil || closeErr != nil {
				t.Fatal(writeErr, closeErr)
			}
			t.Log("saved outstanding signed cursor for bounded restart phase")
		}
	}
}
