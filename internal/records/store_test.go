package records

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "catalog.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}
func put(t *testing.T, s *Store, tenant, id, data string) Result {
	t.Helper()
	out, err := s.Write(context.Background(), tenant, []Input{{RecordID: id, Data: json.RawMessage(data)}}, false, "")
	if err != nil {
		t.Fatal(err)
	}
	return out.Results[0]
}
func assertCode(t *testing.T, err error, code string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) || e.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}

func TestCanonicalJSON(t *testing.T) {
	for _, tc := range []struct{ a, b string }{
		{`{"b":1.00,"a":[null,true,9007199254740993]}`, `{"a":[null,true,9007199254740993],"b":1}`},
		{`-0.000`, `0`}, {`12300e-2`, `123`}, {`1e2`, `100`},
		{`"\ud83d\ude00"`, `"😀"`},
		{`"literal \\ud800"`, `"literal \u005cud800"`},
	} {
		a, err := CanonicalJSON([]byte(tc.a))
		if err != nil {
			t.Fatal(err)
		}
		b, err := CanonicalJSON([]byte(tc.b))
		if err != nil || string(a) != string(b) {
			t.Fatalf("%s != %s (%v)", a, b, err)
		}
	}
	for _, raw := range []string{`{"a":1,"a":2}`, `{"x":{"a":1,"\u0061":2}}`, `{} {}`, `[1,]`, `1e99999999`, `"\ud800"`, `"\udc00"`, `"\ud800\u0041"`, strings.Repeat("[", 70) + strings.Repeat("]", 70), string([]byte{'"', 0xff, '"'})} {
		if _, err := CanonicalJSON([]byte(raw)); err == nil {
			t.Fatalf("accepted invalid input %q", raw)
		}
	}
	for _, tc := range []struct{ a, b string }{{`{}`, `{"a":null}`}, {`[1,2]`, `[2,1]`}, {`[1]`, `[1,1]`}, {`9007199254740992`, `9007199254740993`}, {`1`, `"1"`}} {
		a, _ := CanonicalJSON([]byte(tc.a))
		b, _ := CanonicalJSON([]byte(tc.b))
		if string(a) == string(b) {
			t.Fatalf("lost semantic distinction: %s / %s", tc.a, tc.b)
		}
	}
}

func TestLifecycleIsolationAndReplacement(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	id := "source/account:type with spaces"
	first := put(t, s, "tenant-a", id, `{"a":1,"remove":true,"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`)
	if first.Status != "created" || first.Revision != 1 {
		t.Fatal(first)
	}
	second := put(t, s, "tenant-a", id, `{"groups":[{"role":"User","name":"Finance"},{"role":"Admin","name":"Other"}],"remove":true,"a":1.0}`)
	if second.Status != "unchanged" || second.Revision != 1 || first.SnapshotID != second.SnapshotID {
		t.Fatal(second)
	}
	put(t, s, "tenant-b", id, `["independent"]`)
	replaced := put(t, s, "tenant-a", id, `{"a":9007199254740993}`)
	if replaced.Status != "replaced" || replaced.Revision != 2 {
		t.Fatal(replaced)
	}
	r, err := s.Get(ctx, "tenant-a", id)
	if err != nil || string(r.Data) != `{"a":9007199254740993}` {
		t.Fatalf("%s %v", r.Data, err)
	}
	r, err = s.Get(ctx, "tenant-b", id)
	if err != nil || string(r.Data) != `["independent"]` {
		t.Fatalf("%s %v", r.Data, err)
	}
	deleted, err := s.Write(ctx, "tenant-a", []Input{{RecordID: id}}, true, "")
	if err != nil || deleted.Results[0].Revision != 3 {
		t.Fatalf("%+v %v", deleted, err)
	}
	_, err = s.Get(ctx, "tenant-a", id)
	assertCode(t, err, "not_found")
	repeat, err := s.Write(ctx, "tenant-a", []Input{{RecordID: id}}, true, "")
	if err != nil || repeat.SnapshotID != deleted.SnapshotID || repeat.Results[0].Revision != 3 {
		t.Fatalf("%+v %v", repeat, err)
	}
	resurrected := put(t, s, "tenant-a", id, `null`)
	if resurrected.Revision != 4 || resurrected.Status != "created" {
		t.Fatal(resurrected)
	}
	if _, err = s.Get(ctx, "tenant-b", id); err != nil {
		t.Fatal(err)
	}
	status, err := s.Status(ctx)
	if err != nil || status.PendingRevisions != 5 {
		t.Fatalf("%+v %v", status, err)
	}
}

func TestAtomicConflictAndIdempotency(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	put(t, s, "t", "existing", `{}`)
	zero := int64(0)
	_, err := s.Write(ctx, "t", []Input{{RecordID: "new", Data: json.RawMessage(`true`)}, {RecordID: "existing", Data: json.RawMessage(`false`), ExpectedRevision: &zero}}, false, "")
	assertCode(t, err, "revision_conflict")
	_, err = s.Get(ctx, "t", "new")
	assertCode(t, err, "not_found")
	batch := []Input{{RecordID: "one", Data: json.RawMessage(`{"x":1}`)}, {RecordID: "two", Data: json.RawMessage(`[1,2]`)}}
	out, err := s.Write(ctx, "t", batch, false, "retry")
	if err != nil {
		t.Fatal(err)
	}
	if out.Results[0].SnapshotID != out.Results[1].SnapshotID {
		t.Fatal("batch was not atomic")
	}
	put(t, s, "t", "one", `"newer"`)
	replay, err := s.Write(ctx, "t", batch, false, "retry")
	if err != nil || replay.SnapshotID != out.SnapshotID {
		t.Fatalf("%+v %v", replay, err)
	}
	r, _ := s.Get(ctx, "t", "one")
	if string(r.Data) != `"newer"` {
		t.Fatal("retry overwrote newer record")
	}
	_, err = s.Write(ctx, "t", []Input{{RecordID: "one", Data: json.RawMessage(`3`)}}, false, "retry")
	assertCode(t, err, "idempotency_conflict")
	_, err = s.Write(ctx, "another-tenant", batch, false, "retry")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Write(ctx, "t", []Input{batch[0], batch[0]}, false, "")
	assertCode(t, err, "invalid_request")
}

func TestMetadataReplacementAndMissingData(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	_, err := s.Write(ctx, "t", []Input{{RecordID: "r"}}, false, "")
	assertCode(t, err, "invalid_request")
	input := Input{RecordID: "r", Data: json.RawMessage(`{}`), Metadata: json.RawMessage(`{"source":"a"}`)}
	one, err := s.Write(ctx, "t", []Input{input}, false, "")
	if err != nil {
		t.Fatal(err)
	}
	input.Metadata = json.RawMessage(`{"source":"b"}`)
	two, err := s.Write(ctx, "t", []Input{input}, false, "")
	if err != nil || two.Results[0].Revision != 2 || one.Results[0].PayloadHash != two.Results[0].PayloadHash {
		t.Fatalf("%+v %v", two, err)
	}
	put(t, s, "t", "r", `{}`)
	r, _ := s.Get(ctx, "t", "r")
	if string(r.Metadata) != `{}` {
		t.Fatal("omitted metadata was not replaced")
	}
}

func TestObservationRefreshDoesNotDuplicatePayload(t *testing.T) {
	s := newStore(t)
	in := Input{RecordID: "r", Data: json.RawMessage(`{"unchanged":true}`), SourceObservedAt: "2026-09-07T10:00:00Z"}
	first, err := s.Write(context.Background(), "t", []Input{in}, false, "")
	if err != nil {
		t.Fatal(err)
	}
	in.SourceObservedAt = "2026-09-07T11:00:00Z"
	second, err := s.Write(context.Background(), "t", []Input{in}, false, "")
	if err != nil || second.Results[0].Status != "unchanged" || second.Results[0].Revision != 1 || second.SnapshotID != first.SnapshotID {
		t.Fatalf("%+v %v", second, err)
	}
	r, err := s.Get(context.Background(), "t", "r")
	if err != nil || r.SourceObservedAt != in.SourceObservedAt {
		t.Fatalf("%+v %v", r, err)
	}
	status, err := s.Status(context.Background())
	if err != nil || status.PendingRevisions != 1 {
		t.Fatalf("%+v %v", status, err)
	}
}

func TestConcurrentExpectedRevision(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `0`)
	rev := int64(1)
	var wg sync.WaitGroup
	outcomes := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.Write(context.Background(), "t", []Input{{RecordID: "r", Data: json.RawMessage(fmt.Sprint(i + 1)), ExpectedRevision: &rev}}, false, "")
			outcomes <- err
		}(i)
	}
	wg.Wait()
	close(outcomes)
	successes := 0
	for err := range outcomes {
		if err == nil {
			successes++
		} else {
			assertCode(t, err, "revision_conflict")
		}
	}
	if successes != 1 {
		t.Fatalf("got %d successful concurrent replacements", successes)
	}
}

func TestCrashRecovery(t *testing.T) {
	if path := os.Getenv("JSON_STORAGE_CRASH_HELPER"); path != "" {
		s, err := Open(path)
		if err != nil {
			panic(err)
		}
		_, err = s.Write(context.Background(), "tenant", []Input{{RecordID: "r", Data: json.RawMessage(`{"durable":true}`)}}, false, "key")
		if err != nil {
			panic(err)
		}
		os.Exit(0) // Deliberately skip Close/checkpoint: recover the DuckDB WAL.
	}
	path := filepath.Join(t.TempDir(), "crash.duckdb")
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashRecovery$")
	cmd.Env = append(os.Environ(), "JSON_STORAGE_CRASH_HELPER="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("helper: %v %s", err, out)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r, err := s.Get(context.Background(), "tenant", "r")
	if err != nil || r.Revision != 1 || string(r.Data) != `{"durable":true}` {
		t.Fatalf("%+v %v", r, err)
	}
	retry, err := s.Write(context.Background(), "tenant", []Input{{RecordID: "r", Data: json.RawMessage(`{"durable":true}`)}}, false, "key")
	if err != nil || retry.Results[0].Revision != 1 {
		t.Fatalf("%+v %v", retry, err)
	}
}

func TestFlushRoundTripAndBatchLimits(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	id := "r' / ../../not-a-path"
	put(t, s, "tenant' ../../", id, `{"n":9007199254740993,"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`)
	put(t, s, "tenant' ../../", "other", `null`)
	dest := filepath.Join(t.TempDir(), "batches")
	out, err := s.Flush(ctx, ExportConfig{Destination: dest, MaxRows: 1, MaxBytes: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if out.Rows != 1 {
		t.Fatal(out)
	}
	for _, suffix := range []string{".manifest.json", ".jsonl.zst", ".parquet"} {
		if _, err = os.Stat(filepath.Join(dest, out.BatchID+suffix)); err != nil {
			t.Fatal(err)
		}
	}
	second, err := s.Flush(ctx, ExportConfig{Destination: dest, MaxRows: 10, MaxBytes: 100000})
	if err != nil || second.Rows != 1 {
		t.Fatalf("%+v %v", second, err)
	}
	var value string
	err = s.db.QueryRow("SELECT CAST(data AS VARCHAR) FROM read_parquet(?) WHERE record_id=?", filepath.Join(dest, "*.parquet"), id).Scan(&value)
	if err != nil || !strings.Contains(value, "9007199254740993") {
		t.Fatalf("%s %v", value, err)
	}
	// Same-element semantics must survive storage, even before the query API exists.
	var wrong, correct int64
	query := `SELECT count(*) FROM read_parquet(?) r WHERE record_id=? AND EXISTS (SELECT 1 FROM json_each(r.data,'$.groups') g WHERE json_extract_string(g.value,'$.name')='Finance' AND json_extract_string(g.value,'$.role')='Admin')`
	err = s.db.QueryRow(query, filepath.Join(dest, "*.parquet"), id).Scan(&correct)
	if err != nil {
		t.Fatal(err)
	}
	err = s.db.QueryRow(`SELECT count(*) FROM read_parquet(?) r WHERE record_id=? AND EXISTS (SELECT 1 FROM json_each(r.data,'$.groups') g WHERE json_extract_string(g.value,'$.name')='Finance') AND EXISTS (SELECT 1 FROM json_each(r.data,'$.groups') g WHERE json_extract_string(g.value,'$.role')='Admin')`, filepath.Join(dest, "*.parquet"), id).Scan(&wrong)
	if err != nil || correct != 0 || wrong != 1 {
		t.Fatalf("array scope: correlated=%d independent=%d %v", correct, wrong, err)
	}
	none, err := s.Flush(ctx, ExportConfig{Destination: dest, MaxRows: 10, MaxBytes: 100000})
	if err != nil || none != nil {
		t.Fatalf("%+v %v", none, err)
	}
}

func TestFlushFailureAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "r", `[true,false]`)
	blocked := filepath.Join(t.TempDir(), "parent")
	if err = os.WriteFile(blocked, []byte("block directory creation"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := ExportConfig{Destination: filepath.Join(blocked, "batches"), MaxRows: 10, MaxBytes: 100000}
	if _, err = s.Flush(context.Background(), cfg); err == nil {
		t.Fatal("expected failed flush")
	}
	s.Close()
	if err = os.Rename(blocked, blocked+".saved"); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	out, err := s.Flush(context.Background(), cfg)
	if err != nil || out.Rows != 1 {
		t.Fatalf("%+v %v", out, err)
	}
	status, err := s.Status(context.Background())
	if err != nil || status.PendingRevisions != 0 || status.PublishedBatches != 1 {
		t.Fatalf("%+v %v", status, err)
	}
}

func TestS3Flush(t *testing.T) {
	endpoint := os.Getenv("TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TEST_S3_ENDPOINT or use docker compose run --rm test")
	}
	s := newStore(t)
	ctx := context.Background()
	if err := s.ConfigureS3(ctx, endpoint, os.Getenv("TEST_S3_ACCESS_KEY"), os.Getenv("TEST_S3_SECRET_KEY"), "us-east-1"); err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "r", `{"nested":{"values":[1,null,"x"]}}`)
	out, err := s.Flush(ctx, ExportConfig{Destination: "s3://" + os.Getenv("TEST_S3_BUCKET") + "/test-batches", MaxRows: 10, MaxBytes: 100000})
	if err != nil {
		t.Fatal(err)
	}
	var count int64
	if err = s.db.QueryRow("SELECT row_count FROM read_json_auto(?)", out.Manifest).Scan(&count); err != nil || count != 1 {
		t.Fatalf("manifest count %d %v", count, err)
	}
}
