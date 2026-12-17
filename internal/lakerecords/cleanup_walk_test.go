package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestRetentionWalkCompletion(t *testing.T) {
	w := retentionWalk{Job: CleanupJob{Selection: RetentionSelection{Generation: 1}}, Scans: make([]TableSnapshot, 97), Candidates: map[string]bool{"obsolete": true, "shared": true}, Retained: map[string]bool{"shared": true, "live": true}}
	for _, n := range []int{0, 64, 96, 98, -1} {
		w.Cursor = n
		if s, e := w.selection(); !errors.Is(e, ErrEvidence) || s.Digest != "" {
			t.Fatalf("partial proof %d accepted: %+v %v", n, s, e)
		}
	}
	w.Cursor = 97
	s, e := w.selection()
	if e != nil || !reflect.DeepEqual(s.CandidateFiles, []string{"obsolete"}) || !reflect.DeepEqual(s.RetainedPaths, []string{"live", "shared"}) {
		t.Fatal(s, e)
	}
	wire, _ := json.Marshal(w)
	var resumed retentionWalk
	if e = json.Unmarshal(wire, &resumed); e != nil {
		t.Fatal(e)
	}
	again, e := resumed.selection()
	if e != nil || !reflect.DeepEqual(s, again) {
		t.Fatal("checkpoint changed proof", again, e)
	}
}

type walkConnector struct {
	claimConnector
	rows   []string
	rowErr error
	limit  int64
}

func (c *walkConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *walkConnector) QueryContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Rows, error) {
	c.limit = args[2].Value.(int64)
	return &walkRows{paths: append([]string(nil), c.rows...), err: c.rowErr}, nil
}

type walkRows struct {
	paths []string
	err   error
}

func (r *walkRows) Columns() []string { return []string{"file_path"} }
func (r *walkRows) Close() error      { return nil }
func (r *walkRows) Next(dest []driver.Value) error {
	if len(r.paths) == 0 {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	dest[0] = r.paths[0]
	r.paths = r.paths[1:]
	return nil
}

func TestRetentionWalkAtomicScan(t *testing.T) {
	base := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://bucket/table/metadata/base.metadata.json", SnapshotID: 1}
	for _, mode := range []string{"budget", "row-failure", "invalid-path", "success"} {
		t.Run(mode, func(t *testing.T) {
			c := &walkConnector{rows: []string{"s3://bucket/table/data/a.parquet", "s3://bucket/table/data/b.parquet"}}
			entries, metadata := 0, maxRetentionMetadataBytes
			if mode == "budget" {
				entries = maxRetentionEntries - 1
			}
			if mode == "row-failure" {
				c.rowErr = errors.New("manifest read failed")
			}
			if mode == "invalid-path" {
				c.rows[1] = "s3://other/table/data/b.parquet"
			}
			db := sql.OpenDB(c)
			defer db.Close()
			w := retentionWalk{Job: CleanupJob{Selection: RetentionSelection{Base: base}}, Scans: []TableSnapshot{base}, Candidates: map[string]bool{}, Retained: map[string]bool{}}
			before := entries
			err := w.advance(context.Background(), db, &entries, &metadata)
			if c.limit != int64(maxRetentionEntries-before+1) {
				t.Fatal("remaining entry budget not passed", c.limit)
			}
			if mode == "success" {
				if err != nil || w.Cursor != 1 || len(w.Retained) != 2 || entries != 2 {
					t.Fatal(w, entries, err)
				}
				return
			}
			if err == nil || w.Cursor != 0 || len(w.Retained) != 0 || entries != before {
				t.Fatal("partial scan contaminated proof", w, entries, err)
			}
			if mode == "budget" && !errors.Is(err, ErrQueryBudget) {
				t.Fatal(err)
			}
		})
	}
}

func TestRetentionCheckpointIdentity(t *testing.T) {
	a := TableSnapshot{TableUUID: "table", MetadataLocation: "metadata", SnapshotID: 1, projections: []scalarProjection{{Alias: "value", Type: "integer"}}}
	wire, _ := json.Marshal(a)
	var restored TableSnapshot
	if err := json.Unmarshal(wire, &restored); err != nil {
		t.Fatal(err)
	}
	if !sameRetentionBase(a, restored) {
		t.Fatal("derived cache changed persisted identity")
	}
	restored.MetadataLocation = "changed"
	if sameRetentionBase(a, restored) {
		t.Fatal("schema-only metadata change accepted")
	}
}
