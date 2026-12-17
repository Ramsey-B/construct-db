package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeSchemaFileCapability(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, _, _, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"n":1}`), newQueueWrite(t, a, c, "b", `{"n":2}`))
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"n":3}`))
	state := batchState(t, warehouse)
	db, e := recordOpener(warehouse)(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	rows, e := db.QueryContext(ctx, `SELECT filename,record_id FROM iceberg_scan(?,snapshot_from_id:=?) ORDER BY record_id`, state.path, state.snapshot)
	if e != nil {
		t.Fatal(e)
	}
	var target string
	for rows.Next() {
		var file, id string
		if e = rows.Scan(&file, &id); e != nil {
			t.Fatal(e)
		}
		t.Log("live", file, id)
		if id == "a" {
			target = file
		}
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	rows, e = db.QueryContext(ctx, `SELECT content,status,file_path,record_count FROM iceberg_metadata(?,snapshot_from_id:=?)`, state.path, state.snapshot)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	for rows.Next() {
		var content, status, file string
		var count int64
		if e = rows.Scan(&content, &status, &file, &count); e != nil {
			t.Fatal(e)
		}
		t.Log("file", content, status, file, count)
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	meter := newSchemaBucketMeter(t)
	fresh, e := recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(meter.server.URL, "http://"))(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer fresh.Close()
	var n int
	if e = fresh.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?) WHERE filename=? AND NOT deleted`, state.path, state.snapshot, target).Scan(&n); e != nil || n != 1 {
		t.Fatal(n, e)
	}
	t.Log("filtered bucket bytes", meter.snapshot())
}

type schemaMeterBody struct {
	io.ReadCloser
	add func(int)
}

func (b *schemaMeterBody) Read(p []byte) (int, error) {
	n, e := b.ReadCloser.Read(p)
	b.add(n)
	return n, e
}

type schemaBucketMeter struct {
	server   *httptest.Server
	mu       sync.Mutex
	bytes    map[string]int64
	requests map[string]int64
}

func newSchemaBucketMeter(t *testing.T) *schemaBucketMeter {
	m := &schemaBucketMeter{bytes: map[string]int64{}, requests: map[string]int64{}}
	origin, err := url.Parse(lakeTestBucketOrigin())
	if err != nil {
		t.Fatal(err)
	}
	proxy := &httputil.ReverseProxy{Director: func(r *http.Request) { r.URL.Scheme = origin.Scheme; r.URL.Host = origin.Host }, ModifyResponse: func(r *http.Response) error {
		path := r.Request.URL.Path
		m.mu.Lock()
		m.requests[path]++
		m.mu.Unlock()
		r.Body = &schemaMeterBody{r.Body, func(n int) { m.mu.Lock(); defer m.mu.Unlock(); m.bytes[path] += int64(n) }}
		return nil
	}}
	m.server = httptest.NewServer(proxy)
	t.Cleanup(m.server.Close)
	return m
}
func (m *schemaBucketMeter) snapshot() map[string]int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := map[string]int64{}
	for k, n := range m.bytes {
		v[k] = n
	}
	return v
}

func (m *schemaBucketMeter) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bytes = map[string]int64{}
	m.requests = map[string]int64{}
}

type schemaUnitSource struct {
	schemacatalog.Source
	raw, pages int
}
type schemaUnitSnapshot struct {
	schemacatalog.UnitSnapshot
	owner *schemaUnitSource
}

func (s *schemaUnitSource) Open(ctx context.Context, c jsonprofile.Collection) (schemacatalog.Snapshot, error) {
	v, e := s.Source.Open(ctx, c)
	if e != nil {
		return nil, e
	}
	return &schemaUnitSnapshot{v.(schemacatalog.UnitSnapshot), s}, nil
}
func (s *schemaUnitSnapshot) Units(ctx context.Context) ([]schemacatalog.SourceUnit, bool, error) {
	v, ok, e := s.UnitSnapshot.Units(ctx)
	if !ok && e == nil {
		return nil, false, errors.New("native unit test unexpectedly fell back")
	}
	return v, ok, e
}
func (s *schemaUnitSnapshot) UnitPage(ctx context.Context, u schemacatalog.SourceUnit, after string, limit int) (schemacatalog.RecordPage, error) {
	v, e := s.UnitSnapshot.UnitPage(ctx, u, after, limit)
	s.owner.raw += len(v.Records)
	s.owner.pages++
	return v, e
}

type schemaUnitLoss struct {
	*schemapg.Repository
	fail bool
}

func (r *schemaUnitLoss) SaveRangeUnit(ctx context.Context, id string, rev int64, v schemacatalog.RangeUnit) error {
	err := r.Repository.SaveRangeUnit(ctx, id, rev, v)
	if err == nil && r.fail {
		r.fail = false
		return errors.New("range unit commit reply lost")
	}
	return err
}

func (r *schemaUnitLoss) SaveUnit(ctx context.Context, rev int64, v schemacatalog.UnitCheckpoint) (schemacatalog.UnitCheckpoint, error) {
	saved, e := r.Repository.SaveUnit(ctx, rev, v)
	if e == nil && r.fail {
		r.fail = false
		return schemacatalog.UnitCheckpoint{}, errors.New("unit commit reply lost")
	}
	return saved, e
}

func TestLakeSchemaNativeUnits(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	docs := map[string]string{}
	seed := func(start, end int) {
		for batch := start; batch < end; batch++ {
			var writes []lakerecords.Write
			for j := 0; j < 8; j++ {
				id := fmt.Sprintf("b%03d-r%03d", batch, j)
				raw := fmt.Sprintf(`{"n":%d,"items":[{"v":"x"}],"tag":"%s"}`, j, id)
				if id == "b000-r000" {
					raw = `{"n":0,"retired":true,"tag":"target"}`
				}
				docs[id] = raw
				writes = append(writes, newQueueWrite(t, a, c, id, raw))
			}
			publishQueue(t, a, writes...)
		}
	}
	seed(0, 3)
	meter := newSchemaBucketMeter(t)
	store, e := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(meter.server.URL, "http://")), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	admission, e := lakerecords.NewAdmission(db, store, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	repo, e := schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	if e = repo.Init(ctx); e != nil {
		t.Fatal(e)
	}
	// No reusable engine: unchanged-file zero-byte assertions must survive cold
	// readers, not merely benefit from an existing process-local Parquet cache.
	reader, e := lakerecords.NewQueryReader(admission, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true})
	if e != nil {
		t.Fatal(e)
	}
	defer reader.Close()
	base, e := lakerecords.NewSchemaSource(reader)
	if e != nil {
		t.Fatal(e)
	}
	source := &schemaUnitSource{Source: base}
	loss := &schemaUnitLoss{repo, true}
	service, e := schemacatalog.New(source, loss, jsonprofile.DefaultLimits())
	if e != nil {
		t.Fatal(e)
	}
	if _, e = service.Refresh(ctx, c); e == nil || errors.Is(e, schemacatalog.ErrPending) {
		t.Fatal("unit reply loss did not fire", e)
	}
	if source.raw != 8 {
		t.Fatal("initial unit", source.raw, e)
	}
	if _, e = repo.Header(ctx, c); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("partial units authorized", e)
	}
	repo, e = schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	service, e = schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
	if e != nil {
		t.Fatal(e)
	}
	finish := func() schemacatalog.Generation {
		t.Helper()
		for i := 0; i < 32; i++ {
			g, e := service.Refresh(ctx, c)
			if errors.Is(e, schemacatalog.ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			p, e := jsonprofile.New(g.Profile.Source, jsonprofile.DefaultLimits())
			if e != nil {
				t.Fatal(e)
			}
			for _, raw := range docs {
				if e = p.Observe([]byte(raw)); e != nil {
					t.Fatal(e)
				}
			}
			want, _ := json.Marshal(p.SummaryWithExamples())
			// Refresh returns a bounded header; explicitly load this small fixture
			// for comparison to the independent whole-profile oracle.
			g, e = repo.Load(ctx, c)
			if e != nil {
				t.Fatal(e)
			}
			got, _ := json.Marshal(g.Profile)
			if string(want) != string(got) {
				t.Fatal("native profile differs from full raw oracle", string(got), string(want))
			}
			return g
		}
		t.Fatal("native units did not finish")
		return schemacatalog.Generation{}
	}
	finish()
	if source.raw != 24 {
		t.Fatal("unit replayed after loss", source.raw)
	}
	// Establish a one-row replacement unit before both measurements, so the
	// changed workload stays equal while unrelated files grow.
	docs["b000-r000"] = `{"n":1,"tag":"changed"}`
	publishQueue(t, a, newQueueWrite(t, a, c, "b000-r000", docs["b000-r000"]))
	beforeWarmup := source.raw
	finish()
	if source.raw-beforeWarmup != 8 {
		t.Fatal("first replacement did not reprofile affected original file")
	}
	// Grow unaffected data, then replace the same one-row source unit. None of
	// the unrelated data objects may return even footer bytes during refresh.
	for _, batches := range []int{3, 9} {
		if batches == 9 {
			seed(3, 9)
			finish()
		}
		knownObjects := meter.snapshot()
		// Reconstruct the source and reader, not only the engine: reuse must
		// come from durable metadata rather than a hidden process-local map.
		if e = reader.Close(); e != nil {
			t.Fatal(e)
		}
		reader, e = lakerecords.NewQueryReader(admission, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true})
		if e != nil {
			t.Fatal(e)
		}
		freshReader := reader
		t.Cleanup(func() { freshReader.Close() })
		base, e = lakerecords.NewSchemaSource(reader)
		if e != nil {
			t.Fatal(e)
		}
		source.Source = base
		state := batchState(t, warehouse)
		engine, e := recordOpener(warehouse)(ctx)
		if e != nil {
			t.Fatal(e)
		}
		rows, e := engine.QueryContext(ctx, `SELECT DISTINCT filename FROM iceberg_scan(?,snapshot_from_id:=?) WHERE record_id LIKE 'b00%' AND record_id NOT LIKE 'b000-%'`, state.path, state.snapshot)
		if e != nil {
			t.Fatal(e)
		}
		var unrelated []string
		for rows.Next() {
			var file string
			if e = rows.Scan(&file); e != nil {
				t.Fatal(e)
			}
			unrelated = append(unrelated, strings.TrimPrefix(file, "s3:/"))
		}
		if e = rows.Err(); e != nil {
			t.Fatal(e)
		}
		rows.Close()
		engine.Close()
		docs["b000-r000"] = fmt.Sprintf(`{"n":%d,"tag":"changed"}`, batches)
		publishQueue(t, a, newQueueWrite(t, a, c, "b000-r000", docs["b000-r000"]))
		meter.reset()
		before := source.raw
		finish()
		measured := meter.snapshot()
		var reusedManifests int
		for path := range knownObjects {
			if strings.Contains(path, "/metadata/") && strings.HasSuffix(path, ".avro") {
				if measured[path] != 0 {
					t.Fatal("previous immutable metadata downloaded again", path, measured[path])
				}
				reusedManifests++
			}
		}
		if reusedManifests == 0 {
			t.Fatal("missing previously read metadata evidence")
		}
		var dataBytes, metaBytes, deleteBytes int64
		for path, n := range measured {
			if strings.Contains(path, "/metadata/") {
				metaBytes += n
			} else if strings.Contains(path, "-deletes.parquet") {
				deleteBytes += n
			} else {
				dataBytes += n
			}
		}
		for _, path := range unrelated {
			if measured[path] != 0 {
				t.Fatal("unrelated data file was read", path, measured[path])
			}
		}
		expected := 1
		if source.raw-before != expected {
			t.Fatal("unexpected changed-unit profiling", source.raw-before, expected)
		}
		t.Logf("native change batches=%d unrelated_files=%d unrelated_data_bytes=0 changed_raw=%d data_bytes=%d metadata_bytes=%d delete_bytes=%d", batches, len(unrelated), source.raw-before, dataBytes, metaBytes, deleteBytes)
	}
	del := newQueueWrite(t, a, c, "b000-r000", "")
	del.Delete = true
	publishQueue(t, a, del)
	delete(docs, "b000-r000")
	before := source.raw
	g := finish()
	if source.raw != before {
		t.Fatal("delete read unrelated raw", source.raw-before)
	}
	cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer reader.ReleaseCut(ctx, cut)
	out, e := reader.ExecuteInferred(ctx, cut, repo, lakerecords.QueryPlan{Collection: c.CollectionID, Mode: "count", Output: "left"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
	if e != nil || out.Count != 71 || !out.Complete {
		t.Fatal(out, e)
	}
	var units, legacy int
	if e = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.range_units WHERE namespace=$1`, warehouse).Scan(&units); e != nil || units == 0 {
		t.Fatal(e)
	}
	if e = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.inventories WHERE namespace=$1`, warehouse).Scan(&legacy); e != nil || legacy != 0 {
		t.Fatal("native path scanned record inventory", legacy, e)
	}
	t.Logf("native units complete: records=%d count=%d cached_units=%d generation=%d warehouse=%s", len(docs), out.Count, units, g.Revision, warehouse)
}

func TestLakeSchemaNativeBucketUnits(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	c.CollectionID = "native-buckets"
	wire, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	id := sha256.Sum256(wire)
	engine, e := recordOpener(warehouse)(ctx)
	if e != nil {
		t.Fatal(e)
	}
	_, e = engine.ExecContext(ctx, `CREATE TABLE lake.generic.c_`+hex.EncodeToString(id[:28])+` (
 tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,
 operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,
 profile_json BLOB,projection_complete BOOLEAN
 ) PARTITIONED BY (bucket(16,record_id)) WITH ('format-version'='2',
 'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`)
	engine.Close()
	if e != nil {
		t.Fatal(e)
	}
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"n":1}`), newQueueWrite(t, a, c, "b", `{"n":2}`))
	repo, e := schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	if e = repo.Init(ctx); e != nil {
		t.Fatal(e)
	}
	reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	base, e := lakerecords.NewSchemaSource(reader)
	if e != nil {
		t.Fatal(e)
	}
	source := &schemaUnitSource{Source: base}
	service, e := schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
	if e != nil {
		t.Fatal(e)
	}
	check := func(raws ...string) {
		t.Helper()
		for i := 0; i < 16; i++ {
			g, e := service.Refresh(ctx, c)
			if errors.Is(e, schemacatalog.ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			p, e := jsonprofile.New(g.Profile.Source, jsonprofile.DefaultLimits())
			if e != nil {
				t.Fatal(e)
			}
			for _, raw := range raws {
				if e = p.Observe([]byte(raw)); e != nil {
					t.Fatal(e)
				}
			}
			want, _ := json.Marshal(p.SummaryWithExamples())
			g, e = repo.Load(ctx, c) // explicit small-fixture oracle read; Refresh is header-only
			if e != nil {
				t.Fatal(e)
			}
			got, _ := json.Marshal(g.Profile)
			if string(want) != string(got) {
				t.Fatal("bucket native profile mismatch")
			}
			return
		}
		t.Fatal("bucket profile pending")
	}
	check(`{"n":1}`, `{"n":2}`)
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"changed":true}`))
	check(`{"changed":true}`, `{"n":2}`)
	del := newQueueWrite(t, a, c, "b", "")
	del.Delete = true
	publishQueue(t, a, del)
	check(`{"changed":true}`)
	t.Log("native bucket-partitioned insert/replacement/delete profiles match raw rebuilds", warehouse)
}
