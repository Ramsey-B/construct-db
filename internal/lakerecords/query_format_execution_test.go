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
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestPreparedFormatExecution(t *testing.T) { preparedFormatExecution(t, false) }
func TestPreparedFormatTrinoInterop(t *testing.T) {
	if os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("TRINO_SUMMARY_TEST_OBJECTS") == "" {
		t.Skip("requires capped local Trino/MinIO/catalog")
	}
	preparedFormatExecution(t, true)
}

// The identical schema annotation is applied AFTER plain-string preparation.
// Formatting is not part of projection identity and cannot be trusted merely
// because an artifact was successfully published under an earlier annotation.
func preparedFormatExecution(t *testing.T, live bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	db := stageTestDB(t)
	db.SetMaxOpenConns(1)
	var client *trino.Client
	query := func(statement string) trino.Result {
		t.Helper()
		out, err := client.Query(ctx, statement)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	var schema, bucket string
	var register func(string, []string, []int64)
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
		warehouse := os.Getenv("TRINO_SUMMARY_TEST_WAREHOUSE")
		if warehouse == "" {
			warehouse = "trino-summary"
		}
		bucket = os.Getenv("TRINO_SUMMARY_TEST_BUCKET")
		if bucket == "" {
			bucket = "trino-summary"
		}
		schema = fmt.Sprintf("prepared_formats_%d", time.Now().UnixNano())
		query("CREATE SCHEMA lake." + schema)
		register = projectionInteropRegistrarInWarehouse(t, ctx, schema, warehouse)
		t.Log("retained isolated format fixture", schema)
		// Check the engine's regex dialect against the independent Go parser,
		// including calendar boundaries and full-string/control-character rules.
		cases := querytest.Formats()
		for _, format := range []string{"iso-date", "rfc3339-date-time"} {
			pattern, err := queryspec.FormatPattern(format)
			if err != nil {
				t.Fatal(err)
			}
			var values []string
			for i, tc := range cases {
				if tc.Format == format {
					values = append(values, fmt.Sprintf("(%d,from_utf8(X'%x'))", i, tc.Value))
				}
			}
			result := query("SELECT i,regexp_like(v," + bulkSQLLiteral(pattern) + ") FROM (VALUES " + strings.Join(values, ",") + ") input(i,v)")
			if len(result.Rows) != len(values) {
				t.Fatal("missing format cases")
			}
			for _, row := range result.Rows {
				var i int
				var valid bool
				if json.Unmarshal(row[0], &i) != nil || json.Unmarshal(row[1], &valid) != nil || valid != cases[i].Valid {
					t.Fatal("Trino grammar mismatch", row)
				}
			}
		}
	}
	sequence := 0
	for _, typed := range []bool{false, true} {
		t.Run(fmt.Sprintf("typed_%t", typed), func(t *testing.T) {
			day := QueryField{Path: []string{"day"}, Type: "string"}
			n := QueryField{Path: []string{"n"}, Type: "integer"}
			stamp := QueryField{Array: []string{"events"}, Nested: [][]string{{"children"}}, Path: []string{"time"}, Type: "string"}
			tag := stamp
			tag.Path = []string{"tag"}
			layout := []scalarProjection{{Alias: "p_0001", Path: day.Path, Type: "string"}, {Alias: "p_0002", Path: n.Path, Type: "integer"}}
			if typed {
				layout = []scalarProjection{{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{day, n, stamp, tag}}}
			}
			day.Format = "iso-date"
			stamp.Format = "rfc3339-date-time"
			cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{"day": day, "n": n, "time": stamp, "tag": tag}}}}
			plan := QueryPlan{Collection: "c", Output: "left", Mode: "sum", SumField: "n", Predicates: []QueryPredicate{{Side: "left", Field: "day", Op: "gt", Value: []byte(`"2024-01-01"`)}}}
			if typed {
				plan.Predicates = append(plan.Predicates, QueryPredicate{Side: "left", Field: "time", Op: "not_null"}, QueryPredicate{Side: "left", Field: "tag", Op: "eq", Value: []byte(`"keep"`)})
			}
			limits := QueryLimits{Rows: 10, Bytes: 65536}
			positive := []string{`{"day":"2024-02-29","n":9007199254740993,"events":[{"children":[{"time":"2024-02-29T12:34:56Z","tag":"keep"},{"time":"0000-02-29T1:02:03,123456789012-24:60","tag":"skip"}]}]}`, `{"day":null,"n":7,"events":null}`, `{"n":11}`, ""}
			if !typed {
				// v1 scalar missing state cannot distinguish a non-object ancestor;
				// it still requires raw fallback under ValidateTypes. Do not force
				// that uncovered state into a prepared-ready positive fixture.
				positive[2] = `{"day":null,"n":11}`
			}
			type fixture struct {
				snapshot     TableSnapshot
				file, source string
				trino        trino.QuerySource
				rawID        int64
			}
			build := func(docs []string) fixture {
				t.Helper()
				sequence++
				s, file, source := projectionExecutionFixture(t, db, layout, docs, int64(sequence), "c")
				f := fixture{snapshot: s, file: file, source: source}
				if live {
					name := fmt.Sprintf("unit_%d", sequence)
					f.file = "s3://" + bucket + "/" + schema + "/" + name + "/prepared.parquet"
					writer := writeScalarArtifact
					if typed {
						writer = writeTypedArtifact
					}
					rows, err := writer(ctx, db, source, nil, f.file, layout)
					if err != nil || rows != int64(len(docs)) {
						t.Fatal(rows, err)
					}
					ddl, err := trino.ProjectionArtifactColumns(s.projectionArtifact.Version, layout)
					if err != nil {
						t.Fatal(err)
					}
					query("CREATE TABLE lake." + schema + "." + name + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
					register(name, []string{f.file}, []int64{rows})
					current := func(name string) int64 {
						result := query("SELECT snapshot_id FROM lake." + schema + ".\"" + name + "$history\" ORDER BY made_current_at DESC LIMIT 1")
						id, err := strconv.ParseInt(string(result.Rows[0][0]), 10, 64)
						if err != nil {
							t.Fatal(err)
						}
						return id
					}
					preparedID := current(name)
					rawFile := "s3://" + bucket + "/" + schema + "/" + name + "/raw.parquet"
					const rawColumns = "tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete"
					if _, err = db.Exec("COPY (SELECT " + rawColumns + " FROM " + source + ") TO " + bulkSQLLiteral(rawFile) + " (FORMAT PARQUET)"); err != nil {
						t.Fatal(err)
					}
					rawName := name + "_raw"
					query("CREATE TABLE lake." + schema + "." + rawName + " (tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,raw_bytes VARBINARY,content_hash VARCHAR,profile_json VARBINARY,projection_complete BOOLEAN) WITH(format='PARQUET',format_version=2)")
					register(rawName, []string{rawFile}, []int64{rows})
					f.rawID = current(rawName)
					f.trino = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: rawName}, SnapshotID: s.SnapshotID, TableUUID: s.TableUUID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: name}, SnapshotID: preparedID, Artifact: *s.projectionArtifact, Layout: layout}}
				}
				return f
			}
			run := func(t *testing.T, f fixture, wantDrift bool) {
				t.Helper()
				for _, prepared := range []bool{false, true} {
					s := f.snapshot
					if !prepared {
						s.projections, s.projectionArtifact = nil, nil
					}
					cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": s}, projectedReady: map[string]bool{"left": prepared}}
					q, err := compileLakeQuery(cut, cat, plan, limits)
					if err != nil {
						t.Fatal(err)
					}
					if prepared && (!q.artifactProjected || strings.Contains(q.text, "iceberg_scan")) {
						t.Fatal("format forced raw fallback", q.strategy)
					}
					bind := func(sql string, args []any, main bool) querySourceCheck {
						scan := regexp.MustCompile(`iceberg_scan\(\$[0-9]+,snapshot_from_id:=\$[0-9]+\)`)
						sql = scan.ReplaceAllString(sql, f.source)
						for i, v := range args {
							if v == f.snapshot.projectionArtifact.Location {
								args[i] = f.file
							}
						}
						if main && q.sourceCheckArg > 0 {
							indexes := map[string]int{}
							for _, token := range queryParameter.FindAllString(sql, -1) {
								if indexes[token] == 0 {
									indexes[token] = len(indexes) + 1
								}
							}
							q.sourceCheckArg = indexes[fmt.Sprintf("$%d", q.sourceCheckArg)]
							if q.sourceCheckArg == 0 {
								t.Fatal("lost guard parameter")
							}
						}
						bound, err := bindQueryStatement(sql, args)
						if err != nil {
							t.Fatal(err)
						}
						return bound
					}
					b := bind(q.text, q.args, true)
					q.text, q.args = b.text, b.args
					for i := range q.checks {
						b := bind(q.checks[i].text, q.checks[i].args, false)
						q.checks[i].text, q.checks[i].args = b.text, b.args
					}
					out, err := executeLakeQuery(ctx, db, q, cut, plan, limits)
					if e := q.cleanupStages(db); e != nil {
						t.Fatal(e)
					}
					if wantDrift {
						if !errors.Is(err, ErrQuerySchemaChanged) || out.Complete {
							t.Fatalf("prepared=%t expected schema drift: %+v %v", prepared, out, err)
						}
					} else if err != nil || !out.Complete || out.Count != 1 || out.Sum == nil || *out.Sum != "9007199254740993" {
						t.Fatalf("prepared=%t bad answer: %+v %v", prepared, out, err)
					}
					if !live {
						continue
					}
					source := f.trino
					if !prepared {
						source.Prepared = nil
						source.SnapshotID = f.rawID
					}
					program, err := trino.CompileQuery(trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{"c": source}}, plan, queryspec.Limits(limits))
					if err != nil {
						t.Fatal(err)
					}
					if (len(program.PreparedCollections) == 1) != prepared {
						t.Fatal("wrong Trino path")
					}
					drift := false
					for phase, statements := range [][]string{program.Integrity, program.Coverage, program.Contracts, program.Transforms} {
						for _, sql := range statements {
							if prepared && (strings.Contains(sql, "_raw\"") || strings.Contains(sql, "json_extract(")) {
								t.Fatal("prepared format guard reads raw")
							}
							r := query(sql)
							if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
								t.Fatal(r)
							}
							if string(r.Rows[0][0]) != "0" {
								if phase != 2 || !wantDrift {
									t.Fatal("unexpected refusal", phase, r)
								}
								drift = true
							}
						}
					}
					if drift != wantDrift {
						t.Fatal("wrong Trino drift result", drift, wantDrift)
					}
					if !drift {
						summary := query(program.Summary)
						out, err := program.DecodeOutput(summary, nil)
						if err != nil || out.Count != 1 || out.Sum == nil || *out.Sum != "9007199254740993" {
							t.Fatal("Trino wrong answer", out, err)
						}
					}
				}
			}
			old := build(positive)
			t.Run("late_annotation_null_missing_deleted", func(t *testing.T) { run(t, old, false) })
			for _, bad := range []struct{ name, doc string }{
				{"filtered_out_bad_date", `{"day":"2023-02-29","n":-1,"events":[]}`},
				{"trailing_newline", `{"day":"2024-02-29\n","n":-1,"events":[]}`},
			} {
				t.Run(bad.name, func(t *testing.T) { run(t, build(append(append([]string{}, positive...), bad.doc)), true) })
			}
			if typed {
				t.Run("nonmatching_nested_member", func(t *testing.T) {
					docs := append([]string{}, positive...)
					docs[0] = `{"day":"2024-02-29","n":9007199254740993,"events":[{"children":[{"time":"2024-02-29T12:34:56Z","tag":"keep"},{"time":"2024-02-30T00:00:00Z","tag":"skip"}]}]}`
					run(t, build(docs), true)
				})
				t.Run("nonmatching_parent_branch", func(t *testing.T) {
					docs := append([]string{}, positive...)
					docs[0] = `{"day":"2024-02-29","n":9007199254740993,"events":[{"children":[{"time":"2024-02-29T12:34:56Z","tag":"keep"}]},{"children":[{"time":"2024-02-29T24:00:00Z","tag":"skip"}]}]}`
					run(t, build(docs), true)
				})
			}
			t.Run("historical_replay", func(t *testing.T) { run(t, old, false) })
		})
	}
}
