package lakerecords

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestPreparedFieldContractCompilers(t *testing.T) {
	for _, typed := range []bool{false, true} {
		for _, invalid := range []bool{false, true} {
			name := "scalar"
			if typed {
				name = "array"
			}
			if invalid {
				name += "/invalid"
			} else {
				name += "/valid"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				db := stageTestDB(t)
				db.SetMaxOpenConns(1)
				f := QueryField{Path: []string{"day"}, Type: "string", Format: "iso-date"}
				layout := []scalarProjection{{Alias: "p_0001", Path: f.Path, Type: "string"}}
				docs := []string{`{"day":"2024-02-29"}`, `{}`}
				if invalid {
					docs[1] = `{"day":"2023-02-29"}`
				}
				write := writeScalarArtifact
				if typed {
					f.Array = []string{"a"}
					f.Nested = [][]string{{"b"}}
					base := f
					base.Format = ""
					layout = []scalarProjection{{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{base}}}
					docs = []string{`{"a":[{"b":[{"day":"2024-02-29"}]}]}`, `{"a":[]}`}
					if invalid {
						docs[1] = `{"a":[{"b":[{"day":"2023-02-29"}]}]}`
					}
					write = writeTypedArtifact
				}
				s, file, source := projectionExecutionFixture(t, db, layout, docs, 1, "c")
				var evidence projectionFieldEvidence
				if _, err := write(ctx, db, source, nil, filepath.Join(t.TempDir(), "summary.parquet"), layout, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Fields: &evidence}); err != nil {
					t.Fatal(err)
				}
				proof, err := admitProjectionFieldContracts(*s.projectionArtifact, layout, &evidence)
				if err != nil {
					t.Fatal(err)
				}
				if proof.Covers(*s.projectionArtifact, layout, []QueryField{f}) == invalid {
					t.Fatal("wrong compatibility")
				}
				catalog := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{"day": f}}}}
				plan := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "day", Op: "eq", Value: []byte(`"2024-02-29"`)}}}
				limits := QueryLimits{Rows: 10, Bytes: 4096}
				cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": s}, projectedReady: map[string]bool{"left": true}}
				before, err := compileLakeQuery(cut, catalog, plan, limits)
				if err != nil {
					t.Fatal(err)
				}
				s.fieldContracts = proof
				cut.tables["c"] = s
				after, err := compileLakeQuery(cut, catalog, plan, limits)
				if err != nil {
					t.Fatal(err)
				}
				if invalid && after.text != before.text {
					t.Fatal("invalid evidence changed guards")
				}
				if !invalid && strings.Count(after.text, "THEN -1") >= strings.Count(before.text, "THEN -1") {
					t.Fatal("DuckDB contract scans not removed")
				}
				if !strings.Contains(after.text, "count(DISTINCT record_id)") || !strings.Contains(after.text, "sha256") {
					t.Fatal("integrity guard lost")
				}
				for i, arg := range after.args {
					if arg == s.projectionArtifact.Location {
						after.args[i] = file
					}
				}
				out, err := executeLakeQuery(ctx, db, after, cut, plan, limits)
				if invalid {
					if !errors.Is(err, ErrQuerySchemaChanged) {
						t.Fatal("nonmatching invalid format accepted", out, err)
					}
				} else if err != nil || out.Count != 1 {
					t.Fatal(out, err)
				}
				ps := &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: "test", Table: "prepared"}, SnapshotID: 2, Artifact: *s.projectionArtifact, Layout: layout}
				in := trino.QueryInput{Catalog: catalog, Sources: map[string]trino.QuerySource{"c": {Table: trino.TableName{Catalog: "lake", Schema: "test", Table: "raw"}, SnapshotID: s.SnapshotID, TableUUID: s.TableUUID, Prepared: ps}}}
				old, err := trino.CompileQuery(in, plan, queryspec.Limits(limits))
				if err != nil {
					t.Fatal(err)
				}
				ps.FieldContracts = proof
				fresh, err := trino.CompileQuery(in, plan, queryspec.Limits(limits))
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(old.Integrity, fresh.Integrity) || !reflect.DeepEqual(old.Transforms, fresh.Transforms) {
					t.Fatal("unrelated guards changed")
				}
				if len(old.Contracts) == 0 || (!invalid && len(fresh.Contracts) != 0) || (invalid && !reflect.DeepEqual(old.Contracts, fresh.Contracts)) {
					t.Fatal("Trino contract selection", len(old.Contracts), len(fresh.Contracts))
				}
				// Whole-publication authority is separate from field evidence.
				publication, err := queryspec.NewPreparedPublication(*s.projectionArtifact, layout, "t", "c")
				if err != nil {
					t.Fatal(err)
				}
				s.publication, ps.Publication = publication, publication
				cut.tables["c"] = s
				fast, err := compileLakeQuery(cut, catalog, plan, limits)
				if err != nil {
					t.Fatal(err)
				}
				if !invalid && (strings.Contains(fast.text, "count(DISTINCT record_id)") || strings.Contains(fast.text, "sha256") || strings.Contains(fast.text, " AS MATERIALIZED (SELECT")) {
					t.Fatal("published source retained whole-source audit/fence")
				}
				if invalid && fast.text != after.text {
					t.Fatal("invalid evidence removed source guards")
				}
				for i, arg := range fast.args {
					if arg == s.projectionArtifact.Location {
						fast.args[i] = file
					}
				}
				out, err = executeLakeQuery(ctx, db, fast, cut, plan, limits)
				if invalid {
					if !errors.Is(err, ErrQuerySchemaChanged) {
						t.Fatal("published invalid format accepted", out, err)
					}
				} else if err != nil || out.Count != 1 {
					t.Fatal(out, err)
				}
				published, err := trino.CompileQuery(in, plan, queryspec.Limits(limits))
				if err != nil {
					t.Fatal(err)
				}
				if !invalid && (len(published.Integrity)+len(published.Coverage)+len(published.Contracts) != 0) {
					t.Fatal("published Trino retained source audits")
				}
				if invalid && (!reflect.DeepEqual(published.Integrity, fresh.Integrity) || !reflect.DeepEqual(published.Coverage, fresh.Coverage)) {
					t.Fatal("invalid Trino evidence removed guards")
				}
				if !invalid {
					missing := fast
					missing.args = append([]any(nil), fast.args...)
					for i, arg := range missing.args {
						if arg == file {
							missing.args[i] = file + ".absent"
						}
					}
					out, err := executeLakeQuery(ctx, db, missing, cut, plan, limits)
					if err == nil || out.Complete {
						t.Fatal("missing published file produced an answer", out, err)
					}
				}
				// A different tenant cannot reuse a source capability, even if the
				// physical descriptor and field evidence were accidentally reused.
				s.publication, _ = queryspec.NewPreparedPublication(*s.projectionArtifact, layout, "other", "c")
				cut.tables["c"] = s
				wrong, err := compileLakeQuery(cut, catalog, plan, limits)
				if err != nil || wrong.text != after.text {
					t.Fatal("wrong-scope publication admitted", err)
				}
				ps.Publication = s.publication
				wrongTrino, err := trino.CompileQuery(in, plan, queryspec.Limits(limits))
				if err != nil || !reflect.DeepEqual(wrongTrino.Integrity, fresh.Integrity) {
					t.Fatal("wrong-scope Trino publication admitted", err)
				}
				// Changing format without changing the physical field needs its own
				// witness; date validity cannot certify timestamp validity.
				stamp := f
				stamp.Format = "rfc3339-date-time"
				if proof.Covers(*s.projectionArtifact, layout, []QueryField{stamp}) {
					t.Fatal("format drift reused date proof")
				}
				other := *s.projectionArtifact
				other.SnapshotID++
				if proof.Covers(other, layout, []QueryField{f}) {
					t.Fatal("source drift accepted")
				}
			})
		}
	}
}

func TestPreparedFieldWitnessDoesNotCrossPhysicalProjections(t *testing.T) {
	field := QueryField{Path: []string{"day"}, Type: "string"}
	array := QueryField{Array: []string{"a"}, Path: []string{"day"}, Type: "string"}
	layout := []scalarProjection{{Alias: "p_0001", Path: field.Path, Type: "string"}, {Alias: "p_0002", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{field, array}}}
	a := projectionArtifact{Version: queryspec.TypedArtifactVersion, TableUUID: "t", SnapshotID: 1, Location: "s3://bucket/file.parquet", LayoutHash: queryspec.ArtifactLayoutHash(queryspec.TypedArtifactVersion, layout), RowCount: 1}
	e := projectionFieldEvidence{Version: projectionFieldVersion, Layout: a.LayoutHash, Rows: 1, Live: 1}
	for i, f := range []QueryField{field, field, array} {
		for _, format := range []string{"", "iso-date", "rfc3339-date-time"} {
			f.Format = format
			n := int64(0)
			if i > 0 {
				n = 1
			}
			e.Fields = append(e.Fields, projectionFieldCount{Field: f, Unknown: n})
		}
	}
	p, err := admitProjectionFieldContracts(a, layout, &e)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Covers(a, layout[:1], []QueryField{field}) || p.Covers(a, layout[1:], []QueryField{field}) {
		t.Fatal("scalar witness authorized uncovered compact group")
	}
	e.Fields = e.Fields[:len(e.Fields)-1]
	if _, err = admitProjectionFieldContracts(a, layout, &e); !errors.Is(err, ErrEvidence) {
		t.Fatal("partial summary admitted", err)
	}
}
