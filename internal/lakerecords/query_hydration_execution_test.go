package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestPreparedRecordHydration(t *testing.T) { preparedRecordHydration(t, false) }

func TestPreparedRecordHydrationTrinoInterop(t *testing.T) {
	if os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("TRINO_SUMMARY_TEST_OBJECTS") == "" {
		t.Skip("requires capped local Trino/MinIO/catalog")
	}
	preparedRecordHydration(t, true)
}

// Same writer-produced scalar/typed objects, same bytes and semantic oracle.
// Source rebinding below is fixture transport, not a substitute for host cut
// admission. The live arm executes real immutable Iceberg snapshots in MinIO.
func preparedRecordHydration(t *testing.T, live bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	db := stageTestDB(t)
	db.SetMaxOpenConns(1)
	var client *trino.Client
	query := func(sql string) trino.Result {
		t.Helper()
		r, err := client.Query(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		return r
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
		schema = fmt.Sprintf("prepared_records_%d", time.Now().UnixNano())
		query("CREATE SCHEMA lake." + schema)
		register = projectionInteropRegistrarInWarehouse(t, ctx, schema, warehouse)
		t.Log("retained isolated record fixture", schema)
	}
	current := func(name string) int64 {
		t.Helper()
		r := query("SELECT snapshot_id FROM lake." + schema + ".\"" + name + "$history\" ORDER BY made_current_at DESC LIMIT 1")
		id, err := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	const rawColumns = "tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete"
	registerRaw := func(name, source string) int64 {
		t.Helper()
		file := "s3://" + bucket + "/" + schema + "/" + name + "/raw.parquet"
		if _, err := db.Exec("COPY (SELECT " + rawColumns + " FROM " + source + ") TO " + bulkSQLLiteral(file) + " (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		var rows int64
		if err := db.QueryRow("SELECT count(*) FROM " + source).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		query("CREATE TABLE lake." + schema + "." + name + " (tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,raw_bytes VARBINARY,content_hash VARCHAR,profile_json VARBINARY,projection_complete BOOLEAN) WITH(format='PARQUET',format_version=2)")
		register(name, []string{file}, []int64{rows})
		return current(name)
	}
	key := QueryField{Path: []string{"key"}, Type: "string"}
	n := QueryField{Path: []string{"n"}, Type: "integer"}
	x := QueryField{Array: []string{"members"}, Path: []string{"x"}, Type: "string"}
	active := QueryField{Array: x.Array, Path: []string{"active"}, Type: "boolean"}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{
		"c":    {ValidateTypes: true, Fields: map[string]QueryField{"key": key, "n": n, "x": x, "active": active}},
		"peer": {ValidateTypes: true, Fields: map[string]QueryField{"key": key}},
	}, Relations: map[string]queryspec.Relation{"r": {Left: "c", Right: "peer", Pairs: []queryspec.Pair{{LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"key"}, Separator: "-"}, Right: "key"}}}}}
	docs := []string{}
	for i := 0; i < 4; i++ {
		docs = append(docs, fmt.Sprintf(" {\n\"n\":%d,\"key\":\"acct-device\",\"members\":[{\"x\":\"yes\",\"active\":true},{\"x\":\"yes\",\"active\":true}],\"unprojected\":\"é\\u0061\"}\n", i))
	}
	docs = append(docs, `{"n":4,"key":"acct-decoy","members":[{"x":"yes","active":false},{"x":"no","active":true}]}`, "")
	type fixture struct {
		snapshot  TableSnapshot
		file, raw string
		source    trino.QuerySource
	}
	fixtures := map[string]fixture{}
	for _, name := range []string{"c", "peer"} {
		layout := []scalarProjection{{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{key, n, x, active}}}
		raw := docs
		if name == "peer" {
			layout = []scalarProjection{{Alias: "p_0001", Path: key.Path, Type: "string"}}
			raw = []string{`{"key":"acct"}`, `{"key":"acct"}`}
		}
		s, file, source := projectionExecutionFixture(t, db, layout, raw, 1, name)
		f := fixture{snapshot: s, file: file, raw: source}
		if live {
			f.file = "s3://" + bucket + "/" + schema + "/" + name + "/prepared.parquet"
			writer := writeScalarArtifact
			if name == "c" {
				writer = writeTypedArtifact
			}
			rows, err := writer(ctx, db, source, nil, f.file, layout)
			if err != nil {
				t.Fatal(err)
			}
			ddl, err := trino.ProjectionArtifactColumns(s.projectionArtifact.Version, layout)
			if err != nil {
				t.Fatal(err)
			}
			query("CREATE TABLE lake." + schema + "." + name + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
			register(name, []string{f.file}, []int64{rows})
			rawID := registerRaw(name+"_raw", source)
			artifact := *s.projectionArtifact
			artifact.SnapshotID = rawID
			f.source = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: name + "_raw"}, SnapshotID: rawID, TableUUID: s.TableUUID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: name}, SnapshotID: current(name), Artifact: artifact, Layout: layout}}
		}
		fixtures[name] = f
	}
	plan := QueryPlan{Relation: "r", Output: "left", Mode: "records", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}, {Side: "left", Field: "active", Op: "eq", Value: []byte(`true`)}}}
	compileDuck := func(p QueryPlan, limits QueryLimits, prepared bool, page *queryspec.RecordPageRequest) (querySQL, QueryCut) {
		t.Helper()
		cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{}, projectedReady: map[string]bool{"left": prepared, "right": prepared}}
		for name, f := range fixtures {
			s := f.snapshot
			if !prepared {
				s.projections, s.projectionArtifact = nil, nil
			}
			cut.tables[name] = s
		}
		q, err := compileLakeQuery(cut, cat, p, limits)
		if err != nil {
			t.Fatal(err)
		}
		if prepared && !q.artifactProjected {
			t.Fatal("DuckDB record query bypassed prepared inputs")
		}
		if page != nil {
			if err := q.recordPageQuery(*page); err != nil {
				t.Fatal(err)
			}
		}
		// Replace only fixture transport. Keep parameter indexes unchanged: page
		// integrity, staged checks and main query each bind their used subset.
		bind := func(sql string, args []any) string {
			for _, f := range fixtures {
				for i, arg := range args {
					if arg == f.snapshot.projectionArtifact.Location {
						args[i] = f.file
					}
				}
			}
			scan := regexp.MustCompile(`iceberg_scan\(\$([0-9]+),snapshot_from_id:=\$[0-9]+\)`)
			return scan.ReplaceAllStringFunc(sql, func(s string) string {
				i, _ := strconv.Atoi(scan.FindStringSubmatch(s)[1])
				for _, f := range fixtures {
					if args[i-1] == f.snapshot.MetadataLocation {
						return f.raw
					}
				}
				t.Fatal("unbound raw fixture")
				return s
			})
		}
		// Distinct metadata locations identify the two raw sources.
		q.text = bind(q.text, q.args)
		q.recordIntegrityText = bind(q.recordIntegrityText, q.args)
		for i := range q.checks {
			sql := bind(q.checks[i].text, q.checks[i].args)
			b, err := bindQueryStatement(sql, q.checks[i].args)
			if err != nil {
				t.Fatal(err)
			}
			q.checks[i].text, q.checks[i].args = b.text, b.args
		}
		return q, cut
	}
	// Fixture metadata addresses must be unique before compilation.
	for name, f := range fixtures {
		f.snapshot.MetadataLocation = "s3://bucket/" + name + "/metadata.json"
		fixtures[name] = f
	}
	compileTrino := func(p QueryPlan, limits QueryLimits, prepared bool, page *queryspec.RecordPageRequest) trino.QueryProgram {
		t.Helper()
		in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{}}
		for name, f := range fixtures {
			s := f.source
			if !prepared {
				s.Prepared = nil
			}
			in.Sources[name] = s
		}
		var program trino.QueryProgram
		var err error
		if page == nil {
			program, err = trino.CompileQuery(in, p, queryspec.Limits(limits))
		} else {
			program, err = trino.CompileRecordPage(in, p, *page)
		}
		if err != nil {
			t.Fatal(err)
		}
		if prepared && len(program.PreparedCollections) != 2 {
			t.Fatal("Trino record query bypassed prepared inputs")
		}
		return program
	}
	guards := func(p trino.QueryProgram) bool {
		t.Helper()
		for _, phase := range [][]string{p.Integrity, p.Coverage, p.Contracts, p.Transforms} {
			for _, sql := range phase {
				r := query(sql)
				if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
					t.Fatal(r)
				}
				if string(r.Rows[0][0]) != "0" {
					return false
				}
			}
		}
		return true
	}
	want := []QueryRecord{}
	for i := 0; i < 4; i++ {
		want = append(want, QueryRecord{ID: strconv.Itoa(i), Raw: docs[i]})
	}
	right, empty := plan, plan
	right.Output = "right"
	empty.Predicates = append(append([]QueryPredicate{}, plan.Predicates...), QueryPredicate{Side: "left", Field: "n", Op: "eq", Value: []byte("-1")})
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared_%t", prepared), func(t *testing.T) {
			limits := QueryLimits{Rows: 10, Bytes: 65536}
			for _, tc := range []struct {
				plan QueryPlan
				want []QueryRecord
			}{{plan, want}, {right, []QueryRecord{{ID: "0", Raw: `{"key":"acct"}`}, {ID: "1", Raw: `{"key":"acct"}`}}}, {empty, nil}} {
				q, cut := compileDuck(tc.plan, limits, prepared, nil)
				// executeLakeQuery consumes positional parameters directly.
				indexes := map[string]int{}
				for _, token := range queryParameter.FindAllString(q.text, -1) {
					if indexes[token] == 0 {
						indexes[token] = len(indexes) + 1
					}
				}
				if q.sourceCheckArg > 0 {
					q.sourceCheckArg = indexes[fmt.Sprintf("$%d", q.sourceCheckArg)]
				}
				b, err := bindQueryStatement(q.text, q.args)
				if err != nil {
					t.Fatal(err)
				}
				q.text, q.args = b.text, b.args
				out, err := executeLakeQuery(ctx, db, q, cut, tc.plan, limits)
				if e := q.cleanupStages(db); e != nil {
					t.Fatal(e)
				}
				if err != nil || !out.Complete || out.Count != int64(len(tc.want)) || (len(tc.want) > 0 && !reflect.DeepEqual(out.Records, tc.want)) || len(out.Records) != len(tc.want) {
					t.Fatal("DuckDB records", out, err)
				}
				if live {
					p := compileTrino(tc.plan, limits, prepared, nil)
					if !guards(p) {
						t.Fatal("valid Trino record guard")
					}
					s := query(p.Summary)
					sql, err := p.PayloadSQL(s)
					if err != nil {
						t.Fatal(err)
					}
					payload := query(sql)
					out, err := p.DecodeOutput(s, &payload)
					if err != nil || out.Count != int64(len(tc.want)) || (len(tc.want) > 0 && !reflect.DeepEqual(out.Records, tc.want)) || len(out.Records) != len(tc.want) {
						t.Fatal("Trino records", out, err)
					}
				}
			}
			for _, budget := range []queryspec.Limits{{Rows: 2, Bytes: 65536}, {Rows: 10, Bytes: len(docs[0]) + 1}} {
				w := queryspec.RecordPageRequest{Limits: budget}
				got := []QueryRecord{}
				for attempt := 0; attempt < 5; attempt++ {
					q, cut := compileDuck(plan, QueryLimits(budget), prepared, &w)
					out, err := executeRecordPage(ctx, db, q, cut, w)
					if err != nil {
						t.Fatal("DuckDB page", err)
					}
					if live {
						p := compileTrino(plan, QueryLimits(budget), prepared, &w)
						if !guards(p) {
							t.Fatal("valid Trino page guard")
						}
						s := query(p.Summary)
						sql, err := p.PayloadSQL(s)
						if err != nil {
							t.Fatal(err)
						}
						payload := query(sql)
						tr, err := p.DecodeRecordPage(s, &payload)
						if err != nil || !reflect.DeepEqual(tr.Records, out.Records) || tr.RecordPageInfo != out.RecordPageInfo {
							t.Fatal("page parity", tr, out, err)
						}
					}
					got = append(got, out.Records...)
					if !out.HasMore {
						break
					}
					w.AfterID = out.NextAfterID
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatal("page gap or duplicate", got)
				}
			}
		})
	}
	if !live {
		return
	}
	// Make selected raw corruption independent of valid, protected prepared
	// evidence. These are executor fault injections, not valid publication.
	root := fixtures["c"]
	if _, err := db.Exec("CREATE TEMP TABLE hydration_damaged AS SELECT * FROM " + root.raw + " WHERE record_id<>'0'; UPDATE hydration_damaged SET raw_bytes=encode('{}') WHERE record_id='1'; INSERT INTO hydration_damaged SELECT * FROM hydration_damaged WHERE record_id='2'; UPDATE hydration_damaged SET operation_id='wrong' WHERE record_id='3'"); err != nil {
		t.Fatal(err)
	}
	id := registerRaw("damaged_raw", "hydration_damaged")
	damaged := root
	damaged.source.Table.Table = "damaged_raw"
	damaged.source.SnapshotID = id
	prepared := *root.source.Prepared
	prepared.Artifact.SnapshotID = id
	damaged.source.Prepared = &prepared
	fixtures["c"] = damaged
	for i, label := range []string{"missing", "bytes", "duplicate", "operation"} {
		t.Run("refuse_"+label, func(t *testing.T) {
			p := plan
			p.Predicates = append(append([]QueryPredicate{}, plan.Predicates...), QueryPredicate{Side: "left", Field: "n", Op: "eq", Value: []byte(strconv.Itoa(i))})
			program := compileTrino(p, QueryLimits{Rows: 10, Bytes: 65536}, true, nil)
			if guards(program) {
				t.Fatal("selected raw corruption accepted")
			}
		})
	}
	w := queryspec.RecordPageRequest{AfterID: "3", Limits: queryspec.Limits{Rows: 1, Bytes: 65536}}
	if guards(compileTrino(plan, QueryLimits(w.Limits), true, &w)) {
		t.Fatal("off-page corruption hidden by resume boundary")
	}
	fixtures["c"] = root
	// Move the raw table's current head; old prepared/raw cuts must still return
	// the byte-identical earlier result, not silently follow latest.
	query("DELETE FROM lake." + schema + ".c_raw WHERE record_id='0'")
	p := compileTrino(plan, QueryLimits{Rows: 10, Bytes: 65536}, true, nil)
	if !guards(p) {
		t.Fatal("historical guard followed latest")
	}
	s := query(p.Summary)
	sql, err := p.PayloadSQL(s)
	if err != nil {
		t.Fatal(err)
	}
	payload := query(sql)
	out, err := p.DecodeOutput(s, &payload)
	if err != nil || !reflect.DeepEqual(out.Records, want) {
		t.Fatal("historical raw bytes", out, err)
	}
	for _, page := range []bool{false, true} {
		limits := QueryLimits{Rows: 1, Bytes: 1}
		var w *queryspec.RecordPageRequest
		if page {
			w = &queryspec.RecordPageRequest{Limits: queryspec.Limits(limits)}
		}
		p := compileTrino(plan, limits, true, w)
		if !guards(p) {
			t.Fatal("budget guard")
		}
		_, err := p.PayloadSQL(query(p.Summary))
		if !errors.Is(err, trino.ErrQueryOutputBudget) {
			t.Fatal("budget not refused", err)
		}
	}
}
