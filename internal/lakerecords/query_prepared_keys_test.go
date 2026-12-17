package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestPreparedConstructedKeys(t *testing.T) { preparedConstructedKeys(t, false) }

func TestPreparedConstructedKeysTrinoInterop(t *testing.T) {
	if os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("TRINO_SUMMARY_TEST_OBJECTS") == "" {
		t.Skip("requires local capped Trino/MinIO/catalog and native registrar")
	}
	preparedConstructedKeys(t, true)
}

// Shared raw/typed semantic oracle, not an LLM or throughput benchmark. The live
// arm registers the SAME writer-produced Parquet objects read by DuckDB. Raw
// Trino tables intentionally do not exist: a fallback cannot accidentally pass.
func preparedConstructedKeys(t *testing.T, live bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	db := stageTestDB(t)
	db.SetMaxOpenConns(1)
	var client *trino.Client
	var schema string
	bucket := os.Getenv("TRINO_SUMMARY_TEST_BUCKET")
	if bucket == "" {
		bucket = "trino-summary"
	}
	var register func(string, []string, []int64)
	query := func(sql string) trino.Result {
		t.Helper()
		r, err := client.Query(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if live {
		var err error
		client, err = trino.New(os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
		if err != nil {
			t.Fatal(err)
		}
		if dir := os.Getenv("LAKE_EXTENSION_DIRECTORY"); dir != "" {
			if _, err = db.Exec("SET extension_directory=" + bulkSQLLiteral(dir)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err = db.Exec("LOAD httpfs; SET s3_region='us-east-1'; SET s3_url_style='path'; SET s3_use_ssl=false; SET s3_access_key_id='count-task-test'; SET s3_secret_access_key='count-task-local-test'; SET s3_endpoint=" + bulkSQLLiteral(strings.TrimPrefix(os.Getenv("TRINO_SUMMARY_TEST_OBJECTS"), "http://"))); err != nil {
			t.Fatal(err)
		}
		schema = fmt.Sprintf("prepared_keys_%d", time.Now().UnixNano())
		query("CREATE SCHEMA lake." + schema)
		warehouse := os.Getenv("TRINO_SUMMARY_TEST_WAREHOUSE")
		if warehouse == "" {
			warehouse = "trino-summary"
		}
		register = projectionInteropRegistrarInWarehouse(t, ctx, schema, warehouse)
		t.Log("isolated retained semantic fixture", schema)
	}
	field := func(path, typ string) QueryField { return QueryField{Path: []string{path}, Type: typ} }
	a, b, n := field("part", "string"), field("tail", "string"), field("n", "integer")
	x, active := field("x", "string"), field("active", "boolean")
	x.Array, active.Array = []string{"members"}, []string{"members"}
	key, host, label := field("key", "string"), field("host", "string"), field("label", "string")
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{
		"c":      {ValidateTypes: true, Fields: map[string]QueryField{"a": a, "b": b, "n": n, "x": x, "active": active}},
		"peer":   {ValidateTypes: true, Fields: map[string]QueryField{"key": key, "host": host}},
		"groups": {ValidateTypes: true, Fields: map[string]QueryField{"label": label}},
	}, Relations: map[string]queryspec.Relation{
		"constructed": {Left: "c", Right: "peer", Pairs: []queryspec.Pair{{LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{"a", "b"}, Separator: "/", Prefix: "literal'--:", Suffix: ":end"}, Right: "key"}}},
		"prefix":      {Left: "peer", Right: "groups", Pairs: []queryspec.Pair{{LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"host"}, Separator: "-"}, Right: "label"}}},
	}}
	type fixture struct {
		snapshot  TableSnapshot
		file, raw string
		source    trino.QuerySource
	}
	sequence := 0
	build := func(collection string, fields []QueryField, docs []string) fixture {
		t.Helper()
		sequence++
		// Typed subtree groups also include optional, unqueried array paths.
		fields = append(append([]QueryField{}, fields...), QueryField{Array: []string{"aliases"}, Path: []string{}, Type: "string"})
		p := scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: fields}
		snapshot, file, raw := typedArrayFixture(t, db, p, docs, int64(sequence), collection)
		var evidence projectionFieldEvidence
		if _, err := writeTypedArtifact(ctx, db, raw, nil, file, []scalarProjection{p}, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: collection}, Fields: &evidence}); err != nil {
			t.Fatal(err)
		}
		var err error
		snapshot.fieldContracts, err = admitProjectionFieldContracts(*snapshot.projectionArtifact, []scalarProjection{p}, &evidence)
		if err != nil {
			t.Fatal(err)
		}
		snapshot.publication, err = queryspec.NewPreparedPublication(*snapshot.projectionArtifact, []scalarProjection{p}, "t", collection)
		if err != nil {
			t.Fatal(err)
		}
		f := fixture{snapshot: snapshot, file: file, raw: raw}
		if live {
			name := fmt.Sprintf("unit_%d", sequence)
			f.file = "s3://" + bucket + "/" + schema + "/" + name + "/data.parquet"
			rows, err := writeTypedArtifact(ctx, db, raw, nil, f.file, []scalarProjection{p})
			if err != nil || rows != int64(len(docs)) {
				t.Fatal(rows, err)
			}
			ddl, err := trino.ProjectionArtifactColumns(queryspec.TypedArtifactVersion, []scalarProjection{p})
			if err != nil {
				t.Fatal(err)
			}
			query("CREATE TABLE lake." + schema + "." + name + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
			register(name, []string{f.file}, []int64{rows})
			r := query("SELECT snapshot_id FROM lake." + schema + ".\"" + name + "$history\" ORDER BY made_current_at DESC LIMIT 1")
			id, err := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			f.source = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "absent_raw_" + name}, TableUUID: snapshot.TableUUID, SnapshotID: snapshot.SnapshotID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: name}, SnapshotID: id, Artifact: *snapshot.projectionArtifact, Layout: []scalarProjection{p}, FieldContracts: snapshot.fieldContracts}}
			f.source.Prepared.Publication = snapshot.publication
		}
		return f
	}
	fixtures := map[string]fixture{
		"peer":   build("peer", []QueryField{key, host}, []string{`{"key":"literal'--:α/x:end","host":"north-node"}`, `{"key":"literal'--:α/x:end","host":"north-node"}`, `{"key":null,"host":null}`, `{}`}),
		"groups": build("groups", []QueryField{label}, []string{`{"label":"north"}`, `{"label":"north"}`}),
	}
	positive := []string{
		`{"part":"α","tail":"x","n":9007199254740993,"members":[{"x":"yes","active":true},{"x":"yes","active":true}]}`,
		`{"part":"α","tail":"x","n":7,"members":[{"x":"yes","active":false},{"x":"no","active":true}]}`,
		`{"part":null,"tail":"x","n":17,"members":[{"x":"yes","active":true}]}`, `{}`, "",
	}
	plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "sum", SumField: "n", Relations: []string{"constructed", "prefix"}, Predicates: []QueryPredicate{{Side: "c", Field: "n", Op: "gt", Value: []byte(`0`)}, {Side: "c", Field: "x", Op: "eq", Value: []byte(`"yes"`)}, {Side: "c", Field: "active", Op: "eq", Value: []byte(`true`)}}}
	limits := QueryLimits{20, 65536}
	run := func(t *testing.T, wantError bool) {
		t.Helper()
		for _, profile := range []string{"raw", "guarded", "admitted", "published"} {
			prepared := profile != "raw"
			cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{}, projectedReady: map[string]bool{}}
			for name, f := range fixtures {
				s := f.snapshot
				if profile != "admitted" && profile != "published" {
					s.fieldContracts = nil
				}
				if profile != "published" {
					s.publication = nil
				}
				if !prepared {
					s.projections, s.projectionArtifact = nil, nil
				}
				cut.tables[name] = s
			}
			for i := 0; i < 3; i++ {
				cut.projectedReady[fmt.Sprintf("n%d", i)] = prepared
			}
			q, err := compileLakeQuery(cut, cat, plan, limits)
			if err != nil {
				t.Fatal(err)
			}
			if prepared && (!q.arrayArtifactProjected || strings.Contains(q.text, "iceberg_scan") || strings.Contains(q.text, "json_extract(")) {
				t.Fatal("constructed aggregate fell back to raw", q.strategy)
			}
			if profile == "admitted" && q.transforms != wantError {
				t.Fatal("incorrect transform guard admission", q.transforms, wantError)
			}
			if profile == "published" && (q.transforms != wantError || strings.Contains(q.text, "count(DISTINCT record_id)")) {
				t.Fatal("published constructed source guards", q.transforms, wantError)
			}
			// Substitute only object transport; use production guards/execution.
			bind := func(text string, args []any, main bool) querySourceCheck {
				scan := regexp.MustCompile(`iceberg_scan\(\$([0-9]+),snapshot_from_id:=\$[0-9]+\)`)
				text = scan.ReplaceAllStringFunc(text, func(s string) string {
					index, _ := strconv.Atoi(scan.FindStringSubmatch(s)[1])
					for _, f := range fixtures {
						if args[index-1] == f.snapshot.MetadataLocation && args[index] == f.snapshot.SnapshotID {
							return f.raw
						}
					}
					t.Fatal("unresolved raw transport", s)
					return ""
				})
				for i, v := range args {
					for _, f := range fixtures {
						if v == f.snapshot.projectionArtifact.Location {
							args[i] = f.file
						}
					}
				}
				if main && q.sourceCheckArg > 0 {
					indexes := map[string]int{}
					for _, token := range queryParameter.FindAllString(text, -1) {
						if indexes[token] == 0 {
							indexes[token] = len(indexes) + 1
						}
					}
					q.sourceCheckArg = indexes[fmt.Sprintf("$%d", q.sourceCheckArg)]
					if q.sourceCheckArg == 0 {
						t.Fatal("lost source guard parameter")
					}
				}
				bound, e := bindQueryStatement(text, args)
				if e != nil {
					t.Fatal(e)
				}
				return bound
			}
			bound := bind(q.text, q.args, true)
			q.text, q.args = bound.text, bound.args
			for i := range q.checks {
				bound := bind(q.checks[i].text, q.checks[i].args, false)
				q.checks[i].text, q.checks[i].args = bound.text, bound.args
			}
			out, err := executeLakeQuery(ctx, db, q, cut, plan, limits)
			if cleanupErr := q.cleanupStages(db); cleanupErr != nil {
				t.Fatal(cleanupErr)
			}
			if wantError {
				if !errors.Is(err, ErrQueryPlan) || out.Complete {
					t.Fatalf("prepared=%t accepted invalid key: %+v %v", prepared, out, err)
				}
			} else if err != nil || !out.Complete || out.Count != 1 || out.Sum == nil || *out.Sum != "9007199254740993" {
				t.Fatalf("prepared=%t incorrect aggregate: %+v %v", prepared, out, err)
			}
		}
		if !live {
			return
		}
		in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{}}
		for name, f := range fixtures {
			in.Sources[name] = f.source
		}
		p, err := trino.CompileQuery(in, plan, queryspec.Limits{Rows: limits.Rows, Bytes: limits.Bytes})
		wantGuards := 0
		if wantError {
			wantGuards = 1
		}
		if err != nil || len(p.PreparedCollections) != 3 || len(p.Transforms) != wantGuards {
			t.Fatal("prepared selection", p.PreparedCollections, err)
		}
		if len(p.Integrity)+len(p.Coverage) != 0 {
			t.Fatal("published Trino retained audits")
		}
		invalid := false
		for phase, statements := range [][]string{p.Integrity, p.Coverage, p.Contracts, p.Transforms} {
			for _, sql := range statements {
				if strings.Contains(sql, "absent_raw_") || strings.Contains(sql, "json_extract(") {
					t.Fatal("guard uses corpus JSON")
				}
				r := query(sql)
				if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
					t.Fatal(r)
				}
				if string(r.Rows[0][0]) != "0" {
					if phase != 3 || !wantError {
						t.Fatal("unexpected guard failure", phase, r)
					}
					invalid = true
				}
			}
		}
		if invalid != wantError {
			t.Fatal("constructed-key refusal mismatch", invalid, wantError)
		}
		if invalid {
			return
		}
		summary := query(p.Summary)
		out, err := p.DecodeOutput(summary, nil)
		if err != nil || out.Count != 1 || out.Sum == nil || *out.Sum != "9007199254740993" {
			t.Fatal("Trino aggregate", out, err)
		}
	}
	fixtures["c"] = build("c", []QueryField{a, b, n, x, active}, positive)
	old := fixtures["c"]
	t.Run("positive_compound_prefix_array_multijoin", func(t *testing.T) { run(t, false) })
	for _, tc := range []struct {
		name string
		a, b any
	}{
		{"separator", "bad/part", "x"}, {"nul", "bad\x00", "x"}, {"utf8_byte_limit", strings.Repeat("é", 2049), "x"}, {"invalid_even_with_missing_peer_input", nil, "bad/part"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad, _ := json.Marshal(map[string]any{"part": tc.a, "tail": tc.b, "n": -1, "members": []any{}})
			fixtures["c"] = build("c", []QueryField{a, b, n, x, active}, append(append([]string{}, positive...), string(bad)))
			run(t, true)
		})
	}
	fixtures["c"] = old
	oldPeer := fixtures["peer"]
	t.Run("invalid_prefix_excluded_by_join", func(t *testing.T) {
		fixtures["peer"] = build("peer", []QueryField{key, host}, []string{`{"key":"literal'--:α/x:end","host":"north-node"}`, `{"key":"not-joined","host":"no_delimiter"}`})
		run(t, true)
	})
	fixtures["peer"] = oldPeer
	t.Run("historical_replay", func(t *testing.T) { run(t, false) })
}
