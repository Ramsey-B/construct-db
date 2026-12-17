package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestProjectionRegistry(t *testing.T) {
	for _, wire := range []string{`null`, `{}`, `[] []`, `[{"alias":"p_0002","path":["x"],"type":"string"}]`, `[{"alias":"p_0001","path":null,"type":"string"}]`, `[{"alias":"p_0001","path":["x"],"type":"float"}]`, `[{"alias":"p_0001","path":["x"],"type":"string","sql":"bad"}]`, `[{"alias":"p_0001","path":["x"],"type":"string"},{"alias":"p_0002","path":["x"],"type":"string"}]`} {
		if _, err := decodeProjections(wire); !errors.Is(err, ErrEvidence) {
			t.Fatalf("registry adapter lost evidence error for %s: %v", wire, err)
		}
	}
	layout, err := decodeProjections(`[{"alias":"p_0001","path":[],"type":"string"},{"alias":"p_0002","path":["Name","/~[]'"],"type":"integer"}]`)
	if err != nil || len(layout) != 2 {
		t.Fatal(err)
	}
	cloned := queryspec.CloneProjectionLayout(layout)
	cloned[1].Path[0] = "changed"
	if layout[1].Path[0] != "Name" {
		t.Fatal("mutable registry exposed")
	}
	for _, path := range []string{`$`, `$["Name"]["/~[]'"]`, `$["a.b"]["0"]`} {
		if _, ok := profilePath(path); !ok {
			t.Fatalf("valid path %s", path)
		}
	}
	for _, path := range []string{`$[]`, `$["x"][]`, `$x`, `$["x"`, `$[0]`, `$["` + strings.Repeat("x", 256) + `"]`} {
		if _, ok := profilePath(path); ok {
			t.Fatalf("invalid scalar path %s", path)
		}
	}
}

func TestScalarExtraction(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		path  []string
		kind  string
		state int64
		value any
	}{
		{`{"n":9007199254740993}`, []string{"n"}, "integer", 4, int64(9007199254740993)},
		{`{"n":9223372036854775808}`, []string{"n"}, "integer", 3, nil},
		{`{"n":1.0}`, []string{"n"}, "integer", 3, nil},
		{`{"n":1e0}`, []string{"n"}, "integer", 3, nil},
		{`{"n":"1"}`, []string{"n"}, "integer", 3, nil},
		{`{"n":true}`, []string{"n"}, "boolean", 4, true},
		{`{"n":null}`, []string{"n"}, "string", 2, nil},
		{`{}`, []string{"n"}, "string", 1, nil},
		{`{"p":["x"]}`, []string{"p", "0"}, "string", 1, nil},
		{`{"p":{"0":"x"}}`, []string{"p", "0"}, "string", 4, "x"},
		{`{"n":"a","\u006e":"b"}`, []string{"n"}, "string", 0, nil},
		{`{"p":{},"p":{"n":"x"}}`, []string{"p", "n"}, "string", 0, nil},
		{`{"ignore":1,"ignore":2,"n":"x"}`, []string{"n"}, "string", 4, "x"},
		{`{"n":"\ud800"}`, []string{"n"}, "string", 0, nil},
		{`"root"`, []string{}, "string", 4, "root"},
		{`-9223372036854775808`, []string{}, "integer", 4, int64(-9223372036854775808)},
	} {
		profiler, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "id", Snapshot: "1"}, jsonprofile.DefaultLimits())
		_ = profiler.Observe([]byte(tc.raw))
		state, value := projectScalar([]byte(tc.raw), scalarProjection{Path: tc.path, Type: tc.kind}, profiler.Summary())
		if state != tc.state || !reflect.DeepEqual(value, tc.value) {
			t.Fatalf("%s: state=%d value=%v", tc.raw, state, value)
		}
	}
}

func TestProjectedCompiler(t *testing.T) {
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {TableUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", SnapshotID: 1, MetadataLocation: "s3://b/table/metadata/m.metadata.json", projections: layout}}}
	p := QueryPlan{Collection: "c", Output: "left", Mode: "sum", SumField: "n", Predicates: []QueryPredicate{{Side: "left", Field: "n", Op: "eq", Value: json.RawMessage(`9007199254740993`)}}}
	q, err := compileLakeQuery(cut, queryUnitCatalog(), p, QueryLimits{10, 4096})
	if err != nil || q.strategy != "pinned_typed_scalar" || !strings.Contains(q.text, "p_0001_h IS DISTINCT FROM") || !strings.Contains(q.text, "left_raw_fallback") {
		t.Fatalf("projection compiler: %s %v", q.strategy, err)
	}
	if len(q.probes) != 1 || q.probes[0].snapshot.SnapshotID != 1 ||
		!strings.Contains(q.text, "lake_raw_valid(raw_bytes,content_hash,deleted)") ||
		!strings.Contains(q.text, "lake_query_stage(raw_bytes,content_hash,deleted,") {
		t.Fatal("projection requires pinned coverage probe and initial fallback")
	}
	cut.projectedReady = map[string]bool{"left": true}
	q, err = compileLakeQuery(cut, queryUnitCatalog(), p, QueryLimits{10, 4096})
	if err != nil || strings.Contains(q.text, "raw_bytes") || !strings.Contains(q.text, "(NOT deleted AND ((p_0001_s IS NULL OR p_0001_s=0)))") {
		t.Fatalf("ready projection must omit raw reads and recheck coverage: %v", err)
	}
	artifact := projectionArtifact{Version: projectionArtifactVersion, TableUUID: cut.tables["c"].TableUUID, SnapshotID: 1,
		Location:   "s3://b/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/1.parquet",
		LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: 3}
	snapshot := cut.tables["c"]
	snapshot.projectionArtifact = &artifact
	cut.tables["c"] = snapshot
	q, err = compileLakeQuery(cut, queryUnitCatalog(), p, QueryLimits{10, 4096})
	if err != nil || q.strategy != "pinned_typed_scalar_artifact" || !strings.Contains(q.text, "read_parquet(") || !strings.Contains(q.text, "abs(count(*)-3)") {
		t.Fatalf("exact artifact was not selected and population-guarded: strategy=%s err=%v", q.strategy, err)
	}
	foundArtifact := false
	for _, arg := range q.args {
		foundArtifact = foundArtifact || arg == artifact.Location
	}
	if !foundArtifact || strings.Contains(q.text, artifact.Location) {
		t.Fatal("artifact location was not parameterized")
	}
	artifact.LayoutHash = strings.Repeat("0", 64)
	snapshot.projectionArtifact = &artifact
	cut.tables["c"] = snapshot
	q, err = compileLakeQuery(cut, queryUnitCatalog(), p, QueryLimits{10, 4096})
	if err != nil || q.strategy != "pinned_typed_scalar" || strings.Contains(q.text, "read_parquet(") {
		t.Fatal("mismatched artifact did not preserve raw projected path")
	}
	lagging := queryUnitCatalog()
	col := lagging.Collections["c"]
	col.ValidateTypes = true
	lagging.Collections["c"] = col
	for _, ready := range []bool{false, true} {
		cut.projectedReady["left"] = ready
		q, err = compileLakeQuery(cut, lagging, p, QueryLimits{10, 4096})
		if err != nil || q.strategy != "pinned_typed_scalar" || len(q.probes) != 1 || !q.probes[0].validateTypes {
			t.Fatalf("lagging schema discarded typed evidence: %+v %v", q, err)
		}
		if strings.Contains(q.text, "raw_bytes") == ready || !strings.Contains(q.text, "WHERE NOT deleted AND (p_0001_s=3)") || !strings.Contains(q.text, "THEN -1 ELSE 0 END blocked") {
			t.Fatal("lagging schema must reuse covered rows and reject mismatches before filtering")
		}
		if !strings.Contains(q.text, "p_0001_s IS NULL OR p_0001_s=0 OR p_0001_s=1") {
			t.Fatal("legacy missing state needs raw ancestor validation")
		}
	}
	p.Predicates = append(p.Predicates, QueryPredicate{Side: "left", Field: "x", Op: "missing"})
	q, err = compileLakeQuery(cut, queryUnitCatalog(), p, QueryLimits{10, 4096})
	if err != nil || q.strategy != "pinned_raw_json" {
		t.Fatalf("unregistered field did not fall back: %s %v", q.strategy, err)
	}
	if len(q.probes) != 0 {
		t.Fatal("raw-only query must not perform projection preflight")
	}
}

func TestRESTProjectionSnapshotSchema(t *testing.T) {
	for _, projection := range []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}, subtreeLayout(t)} {
		registry, _ := json.Marshal([]scalarProjection{projection})
		for _, tc := range []struct {
			name, schema, fields string
			want                 int
			bad                  bool
		}{
			{"schema-only commit", `,"schema-id":1`, `[]`, 0, false},
			{"projected snapshot", `,"schema-id":2`, `[{"name":"p_0001","type":"long"},{"name":"p_0001_s","type":"int"},{"name":"p_0001_h","type":"string"}]`, 1, false},
			{"missing snapshot schema", ``, `[]`, 0, false},
			{"partial projection", `,"schema-id":2`, `[{"name":"p_0001","type":"long"}]`, 0, true},
			{"wrong type", `,"schema-id":2`, `[{"name":"p_0001","type":"double"},{"name":"p_0001_s","type":"int"},{"name":"p_0001_h","type":"string"}]`, 0, true},
		} {
			t.Run(projection.Type+"/"+tc.name, func(t *testing.T) {
				if projection.Type == subtreeProjectionType {
					tc.fields = strings.ReplaceAll(tc.fields, `"long"`, `"string"`)
				}
				properties, _ := json.Marshal(map[string]string{projectionProperty: string(registry)})
				client := &http.Client{Transport: queryTestTransport(func(req *http.Request) (*http.Response, error) {
					w := httptest.NewRecorder()
					fmt.Fprintf(w, `{"metadata-location":"s3://bucket/table/v2.metadata.json","metadata":{"format-version":2,"table-uuid":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","current-snapshot-id":30,"current-schema-id":2,"properties":%s,"schemas":[{"schema-id":1,"fields":[]},{"schema-id":2,"fields":%s}],"snapshots":[{"snapshot-id":30%s}]}}`, properties, tc.fields, tc.schema)
					return w.Result(), nil
				})}
				load, err := RESTSnapshotLoader(client, "http://catalog.invalid/tables")
				if err != nil {
					t.Fatal(err)
				}
				snapshot, err := load(context.Background(), "c_table")
				if tc.bad {
					if !errors.Is(err, ErrEvidence) {
						t.Fatalf("invalid projection schema accepted: %v", err)
					}
				} else if err != nil || len(snapshot.projections) != tc.want {
					t.Fatalf("snapshot registry: %+v %v", snapshot, err)
				}
			})
		}
	}
}
