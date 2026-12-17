package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
)

type retentionCacheProbe struct {
	size         int64
	content      int64
	heads, scans int
	missing      bool
}
type retentionCacheConnector struct{ state *retentionCacheProbe }

func (c retentionCacheConnector) Connect(context.Context) (driver.Conn, error) {
	return retentionCacheConn{c.state}, nil
}
func (c retentionCacheConnector) Driver() driver.Driver { return retentionCacheDriver{} }

type retentionCacheDriver struct{}

func (retentionCacheDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type retentionCacheConn struct{ state *retentionCacheProbe }

func (retentionCacheConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("no prepare") }
func (retentionCacheConn) Close() error                        { return nil }
func (retentionCacheConn) Begin() (driver.Tx, error)           { return nil, errors.New("no transaction") }
func (c retentionCacheConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "read_blob") {
		c.state.heads++
		if c.state.missing {
			return nil, errors.New("object missing")
		}
		return &retentionCacheRows{cols: []string{"size"}, values: []driver.Value{c.state.size}}, nil
	}
	c.state.scans++
	return &retentionCacheRows{cols: []string{"manifest_path", "manifest_length", "content"}, values: []driver.Value{"s3://bucket/table/metadata/manifest.avro", int64(64), c.state.content}}, nil
}

type retentionCacheRows struct {
	cols   []string
	values []driver.Value
	done   bool
}

func (r *retentionCacheRows) Columns() []string { return r.cols }
func (r *retentionCacheRows) Close() error      { return nil }
func (r *retentionCacheRows) Next(dst []driver.Value) error {
	if r.done {
		return io.EOF
	}
	copy(dst, r.values)
	r.done = true
	return nil
}

func TestRetentionWarmCacheStillChecksObjectsAndRejectsChangedPages(t *testing.T) {
	state := &retentionCacheProbe{size: 64}
	db := sql.OpenDB(retentionCacheConnector{state})
	defer db.Close()
	cache := &retentionListCache{}
	ctx := context.WithValue(context.Background(), retentionListCacheContextKey{}, cache)
	base := TableSnapshot{TableUUID: "10000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/table/metadata/one.metadata.json"}
	read := func(s TableSnapshot) error {
		w := retentionWalk{Version: 2, Job: CleanupJob{Selection: RetentionSelection{Base: s}}, Scans: []TableSnapshot{s, s}, Lists: []string{"s3://bucket/table/metadata/list.avro", "s3://bucket/table/metadata/list.avro"}, CandidateScans: 1}
		entries, budget := 0, maxRetentionMetadataBytes
		_, _, err := w.manifestPage(ctx, db, &entries, &budget, func(retentionManifest, bool) (bool, error) { return true, nil }, func(retentionManifest, bool) {})
		return err
	}
	for i := 0; i < 2; i++ {
		if err := read(base); err != nil {
			t.Fatal(err)
		}
	}
	if state.heads != 2 || state.scans != 1 {
		t.Fatal("fenced pass failed to recheck object or reuse validated page", *state)
	}
	state.missing = true
	if err := read(base); err == nil {
		t.Fatal("cache masked missing object")
	}
	state.missing = false
	state.size = 65
	state.content = 9
	if err := read(base); !errors.Is(err, ErrEvidence) {
		t.Fatal("changed object bypassed validation", err)
	}
	state.content = 0
	if err := read(base); err != nil || state.scans != 3 {
		t.Fatal("failed page was cached", *state, err)
	}
	other := base
	other.TableUUID = "20000000-0000-0000-0000-000000000001"
	if err := read(other); err != nil || state.scans != 4 {
		t.Fatal("cache crossed table identity", *state, err)
	}
	key := retentionListCacheKey{UUID: "large", Path: "large"}
	cache.put(key, []retentionManifest{{Path: strings.Repeat("x", maxRetentionMetadataBytes+1), Bytes: 1}})
	if _, ok := cache.get(key); ok || cache.bytes > maxRetentionMetadataBytes {
		t.Fatal("cache exceeded bounded admission")
	}
}

func TestReclaimWarmupAllowsWritesAndRechecksNewPins(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	stop := errors.New("fenced proof reached")
	turns := 0
	_, err := a.prepareFieldValueReclaim(ctx, old.Table, true, func(ctx context.Context, generation int64, protected []TableSnapshot) (CleanupJob, error) {
		turns++
		if generation == 0 {
			tokens, e := a.beginFieldValueWrites(ctx, []string{old.Table})
			if e != nil {
				t.Fatal("warmup blocked writes", e)
			}
			if e = a.finishFieldValueWrite(old.Table, tokens[0]); e != nil {
				t.Fatal(e)
			}
			_, e = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_pins(namespace,token,scope,table_name,table_uuid,snapshot,metadata_location) VALUES($1,'new-during-warm',$2,$3,$4,'19',$5)`, a.namespace, scopeKey(fieldValueScope(old.Coverage.Scope)), old.Table, old.Snapshot.TableUUID, old.Snapshot.MetadataLocation)
			if e != nil {
				t.Fatal(e)
			}
			return CleanupJob{}, ErrNotFound
		}
		found := false
		for _, s := range protected {
			found = found || s.SnapshotID == 19
		}
		if !found {
			t.Fatal("fenced proof missed pin created during warmup")
		}
		if _, e := a.beginFieldValueWrites(ctx, []string{old.Table}); !errors.Is(e, ErrBackpressure) {
			t.Fatal("fenced proof lost write exclusion", e)
		}
		return CleanupJob{}, stop
	})
	if !errors.Is(err, stop) || turns != 2 {
		t.Fatal(turns, err)
	}
	var state string
	if e := a.control.QueryRowContext(ctx, `SELECT reclaim_state FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2`, a.namespace, old.Table).Scan(&state); e != nil || state != "idle" {
		t.Fatal("failed proof stranded fence", state, e)
	}
}
