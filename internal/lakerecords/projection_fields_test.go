package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestProjectionFieldEvidenceWriters(t *testing.T) {
	for _, typed := range []bool{false, true} {
		name := "scalar"
		if typed {
			name = "array"
		}
		t.Run(name, func(t *testing.T) {
			db := stageTestDB(t)
			layout := []scalarProjection{{Alias: "p_0001", Path: []string{"o", "v"}, Type: "string"}}
			docs := []string{`{"o":{"v":"2024-02-29"}}`, `{"o":{"v":"2024-02-29T01:02:03Z"}}`, `{"o":{"v":"2023-02-29"}}`, `{"o":{"v":17}}`, `{"o":{"v":null}}`, `{}`, `{"o":null}`, `{"o":42}`, ""}
			write := writeScalarArtifact
			wantUnknown, wantInvalid, wantFormatInvalid := int64(0), int64(2), int64(4)
			if typed {
				layout = []scalarProjection{{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{{Array: []string{"a"}, Nested: [][]string{{"b"}}, Path: []string{"v"}, Type: "string"}}}}
				docs = []string{`{"a":[{"b":[{"v":"2024-02-29"},{"v":"2023-02-29"}]}]}`, `{"a":[{"b":[{"v":17}]}]}`, `{"a":[{"b":42}]}`, `{"a":[]}`, `{}`, `{"a":null}`, ""}
				write = writeTypedArtifact
				wantUnknown, wantInvalid, wantFormatInvalid = 2, 0, 1
			}
			_, _, source := projectionExecutionFixture(t, db, layout, docs, 1, "c")
			var fields projectionFieldEvidence
			n := int64(len(docs))
			binding := projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Rows: &n, Fields: &fields}
			if got, err := write(context.Background(), db, source, nil, filepath.Join(t.TempDir(), "unit.parquet"), layout, binding); err != nil || got != n {
				t.Fatal(got, err)
			}
			if fields.Rows != n || fields.Live != n-1 || len(fields.Fields) != 3 {
				t.Fatal(fields)
			}
			if f := fields.Fields[0]; f.Unknown != wantUnknown || f.Invalid != wantInvalid {
				t.Fatal("shape", f)
			}
			if f := fields.Fields[1]; f.Unknown != wantUnknown || f.Invalid != wantFormatInvalid {
				t.Fatal("format including nonmatching members", f)
			}
			if typed && fields.Fields[2].Invalid != 1 {
				t.Fatal("timestamp", fields.Fields[2])
			}
			// Every counted complete witness agrees with the shared raw oracle.
			for _, f := range fields.Fields {
				contract, err := queryspec.NewFieldContract([]QueryField{f.Field})
				if err != nil {
					t.Fatal(err)
				}
				var invalid int64
				for _, doc := range docs {
					if doc == "" {
						continue
					}
					ok, err := contract.Validate(context.Background(), []byte(doc))
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						invalid++
					}
				}
				if invalid < f.Invalid || invalid > f.Invalid+f.Unknown {
					t.Fatal("summary disagrees with raw oracle", invalid, f)
				}
			}
			if !typed {
				// No raw witness means unknown, never assumed absence. Existing
				// scalar values/proofs are unchanged and remain independently useful.
				if _,err:=write(context.Background(),db,"(SELECT * REPLACE (NULL::BLOB AS raw_bytes) FROM "+source+")",nil,filepath.Join(t.TempDir(),"unknown.parquet"),layout,binding); err!=nil {t.Fatal(err)}
				if fields.Fields[0].Unknown!=3 || fields.Fields[0].Invalid!=1 {t.Fatal("missing raw witness upgraded",fields)}
			}
			// Same source, no live rows: absence must be proven, not mistaken for
			// legacy evidence or use counts from the preceding nonempty turn.
			if _, err := write(context.Background(), db, "(SELECT * FROM "+source+" WHERE false)", nil, filepath.Join(t.TempDir(), "empty.parquet"), layout, projectionSourceBinding{Collection: binding.Collection, Fields: &fields}); err != nil {
				t.Fatal(err)
			}
			if fields.Rows != 0 || fields.Live != 0 {
				t.Fatal(fields)
			}
			for _, f := range fields.Fields {
				if f.Unknown != 0 || f.Invalid != 0 {
					t.Fatal(f)
				}
			}
		})
	}
}

func TestProjectionFieldEvidenceMergeAndBinding(t *testing.T) {
	layout := queryspec.ScalarLayoutHash([]scalarProjection{{Alias: "p_0001", Path: []string{"v"}, Type: "string"}})
	e := projectionFieldEvidence{Version: projectionFieldVersion, Layout: layout, Rows: 2, Live: 2, Fields: []projectionFieldCount{{Field: QueryField{Path: []string{"v"}, Type: "string"}, Unknown: 1}}}
	var total *projectionFieldEvidence
	for i := 0; i < 257; i++ {
		if err := mergeProjectionFields(&total, &e); err != nil {
			t.Fatal(err)
		}
	}
	if total.Rows != 514 || total.Fields[0].Unknown != 257 || e.Rows != 2 || e.Fields[0].Unknown != 1 {
		t.Fatal("merge mutated unit or lost evidence", total, e)
	}
	root := projectionArtifact{LayoutHash: layout, RowCount: total.Rows}
	wire, _ := json.Marshal(total)
	first, err := projectionFieldsDigest(wire, root)
	if err != nil || first == "" {
		t.Fatal(first, err)
	}
	// Equivalent JSONB reordering must not change the publication hash.
	var generic map[string]any
	if err = json.Unmarshal(wire, &generic); err != nil {
		t.Fatal(err)
	}
	reordered, _ := json.Marshal(generic)
	if digest, err := projectionFieldsDigest(reordered, root); err != nil || digest != first {
		t.Fatal(digest, err)
	}
	total.Fields[0].Unknown--
	changed, _ := json.Marshal(total)
	if digest, err := projectionFieldsDigest(changed, root); err != nil || digest == first {
		t.Fatal("counts not bound", digest, err)
	}
	for _, mutate := range []func(*projectionFieldEvidence){
		func(e *projectionFieldEvidence) { e.Version = "future" }, func(e *projectionFieldEvidence) { e.Layout = hashString("other") },
		func(e *projectionFieldEvidence) { e.Rows++ }, func(e *projectionFieldEvidence) { e.Live = e.Rows + 1 },
		func(e *projectionFieldEvidence) { e.Fields[0].Unknown = -1 }, func(e *projectionFieldEvidence) { e.Fields[0].Invalid = e.Live },
		func(e *projectionFieldEvidence) { e.Fields[0].Field.Format = "unknown" },
	} {
		bad := *total
		bad.Fields = append([]projectionFieldCount(nil), total.Fields...)
		mutate(&bad)
		b, _ := json.Marshal(bad)
		if _, err := decodeProjectionFields(b, layout, root.RowCount); !errors.Is(err, ErrEvidence) {
			t.Fatal("invalid counts accepted", bad, err)
		}
	}
	if got, err := decodeProjectionFields(nil, layout, root.RowCount); err != nil || got != nil {
		t.Fatal("legacy upgraded", got, err)
	}
	if _, err := decodeProjectionFields([]byte("null"), layout, root.RowCount); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	bad := e
	bad.Fields = []projectionFieldCount{{Field: QueryField{Path: []string{"another"}, Type: "string"}}}
	if err := mergeProjectionFields(&total, &bad); !errors.Is(err, ErrEvidence) {
		t.Fatal("different field merged", err)
	}
	total.Rows = math.MaxInt64
	if err := mergeProjectionFields(&total, &e); !errors.Is(err, ErrEvidence) {
		t.Fatal("overflow", err)
	}
}
