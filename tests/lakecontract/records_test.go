package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func recordOpener(warehouse string) lakerecords.OpenDB {
	return recordOpenerAt(warehouse, lakeTestCatalogEndpoint())
}

func recordOpenerAt(warehouse, endpoint string) lakerecords.OpenDB {
	return recordOpenerEndpoints(warehouse, endpoint, lakeTestBucketOrigin())
}

func recordOpenerEndpoints(warehouse, endpoint, bucketEndpoint string) lakerecords.OpenDB {
	return func(ctx context.Context) (*sql.DB, error) {
		bucketURL, err := url.Parse(bucketEndpoint)
		if err != nil {
			return nil, err
		}
		bucketHost, bucketSSL := bucketEndpoint, false
		if bucketURL.Host != "" {
			bucketHost, bucketSSL = bucketURL.Host, bucketURL.Scheme == "https"
		}
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(1)
		literal := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
		loadExtensions := "LOAD httpfs; LOAD iceberg"
		httpRetries := "0"
		storageSecret := "CREATE SECRET fixture_s3 (TYPE S3, KEY_ID " + literal(lakeTestAccessKey()) + ", SECRET " + literal(lakeTestSecretKey()) + ", REGION " + literal(lakeTestRegion()) + ", ENDPOINT " + literal(bucketHost) + ", URL_STYLE 'path', USE_SSL " + fmt.Sprint(bucketSSL) + ")"
		if lakeTestS3Flavor() == "aws" {
			loadExtensions += "; LOAD aws"
			// Real object storage can return retryable 5xx responses. Unique data
			// object names and Iceberg's compare-and-swap commit requirements make
			// a bounded transport retry safe; zero retries remains the local fault-
			// injection profile so response-loss behavior stays directly testable.
			httpRetries = "3"
			storageSecret = "CREATE SECRET fixture_s3 (TYPE S3, PROVIDER credential_chain, CHAIN 'instance', REFRESH auto, REGION " + literal(lakeTestRegion()) + ")"
		}
		for _, query := range []string{
			"SET extension_directory = " + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")),
			"SET autoinstall_known_extensions = false", "SET threads = 2", "SET memory_limit = '256MB'",
			"SET max_temp_directory_size = '512MB'", "SET preserve_insertion_order = false",
			loadExtensions,
			"SET iceberg_use_metadata_log = false",
			storageSecret,
			"SET http_retries = " + httpRetries,
			"ATTACH " + literal(warehouse) + " AS lake (TYPE iceberg, ENDPOINT " + literal(endpoint) + ", AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', REMOVE_FILES_ON_DELETE false)",
		} {
			if _, err = db.ExecContext(ctx, query); err != nil {
				db.Close()
				return nil, err
			}
		}
		return db, nil
	}
}

func TestLakeRecordAdapter(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose integration only")
	}
	ctx := context.Background()
	warehouse := bootstrapLake(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant-'one", CollectionID: "arbitrary/records"}
	if err = s.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	key := jsonprofile.RecordKey{Collection: c, RecordID: "record-'one"}
	raw := []byte(" {\n\"Name\":\"é\",\"name\":\"\\u00e9\",\"huge\":9007199254740993,\"items\":[{\"v\":1},{\"v\":2}]}\n")
	m := lakerecords.Mutation{Key: key, OperationID: "write-one", Raw: raw}
	apply := func(m lakerecords.Mutation, want int64) {
		t.Helper()
		r, e := s.Apply(ctx, m)
		if e != nil || r.Revision != want {
			t.Fatalf("apply revision %d: %+v %v", want, r, e)
		}
	}
	apply(m, 1)
	r, err := s.Get(ctx, key)
	if err != nil || !bytes.Equal(r.Raw, raw) || !r.Profile.Complete || len(r.Profile.Fields) == 0 {
		t.Fatalf("raw/profile: %+v %v", r, err)
	}
	retry, err := s.Apply(ctx, m)
	if err != nil || !retry.Replayed || retry.Revision != 1 {
		t.Fatalf("replay: %+v %v", retry, err)
	}
	changed := m
	changed.Raw = []byte(`{"changed":true}`)
	if _, err = s.Apply(ctx, changed); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatalf("operation reuse accepted: %v", err)
	}
	changed.OperationID = "replacement"
	changed.ExpectedRevision = 1
	apply(changed, 2)
	deletion := lakerecords.Mutation{Key: key, OperationID: "delete", ExpectedRevision: 2, Delete: true}
	apply(deletion, 3)
	if _, err = s.Get(ctx, key); !errors.Is(err, lakerecords.ErrNotFound) {
		t.Fatalf("delete still visible: %v", err)
	}
	if _, err = s.Apply(ctx, m); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatalf("old retry resurrected delete: %v", err)
	}
	apply(deletion, 3)
	m.OperationID = "recreate"
	m.ExpectedRevision = 3
	apply(m, 4)
	if _, err = s.Apply(ctx, deletion); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatalf("old delete affected recreation: %v", err)
	}
	other := jsonprofile.Collection{TenantID: "other", CollectionID: c.CollectionID}
	if err = s.EnsureCollection(ctx, other); err != nil {
		t.Fatal(err)
	}
	otherKey := key
	otherKey.Collection = other
	if _, err = s.Get(ctx, otherKey); !errors.Is(err, lakerecords.ErrNotFound) {
		t.Fatalf("tenant leak: %v", err)
	}
	deepKey := key
	deepKey.RecordID = "deep"
	deep := []byte(strings.Repeat("[", 40) + "1" + strings.Repeat("]", 40))
	apply(lakerecords.Mutation{Key: deepKey, OperationID: "deep", Raw: deep}, 1)
	deepRecord, e := s.Get(ctx, deepKey)
	if e != nil || !bytes.Equal(deepRecord.Raw, deep) || deepRecord.Profile.Complete {
		t.Fatalf("incomplete profile must preserve raw and coverage: %v", e)
	}
	if !t.Run("same_id_race", func(t *testing.T) {
		k := key
		k.RecordID = "race"
		start := make(chan struct{})
		out := make(chan error, 2)
		var wg sync.WaitGroup
		for _, op := range []string{"a", "b"} {
			wg.Add(1)
			go func(op string) {
				defer wg.Done()
				<-start
				_, e := s.Apply(ctx, lakerecords.Mutation{Key: k, OperationID: op, Raw: []byte(`{"race":true}`)})
				out <- e
			}(op)
		}
		close(start)
		wg.Wait()
		close(out)
		success := 0
		for e := range out {
			if e == nil {
				success++
			} else if !errors.Is(e, lakerecords.ErrConflict) && !errors.Is(e, lakerecords.ErrUnknown) {
				t.Fatalf("unexpected race result: %v", e)
			}
		}
		head, e := s.Head(ctx, k)
		if e != nil || head.Revision != 1 || success != 1 {
			t.Fatalf("same-ID exclusion: successes=%d head=%+v err=%v", success, head, e)
		}
	}) {
		return
	}
	if !t.Run("lost_response_reconciliation", func(t *testing.T) {
		endpoint, count := dropCatalogCommitResponse(t)
		faulty, e := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
		if e != nil {
			t.Fatal(e)
		}
		lost := m
		lost.OperationID = "lost-response"
		lost.ExpectedRevision = 4
		lost.Raw = []byte(`{"after":"response loss"}`)
		r, e := faulty.Apply(ctx, lost)
		if e != nil || r.Revision != 5 || count.Load() != 1 {
			t.Fatalf("automatic reconcile: %+v %v dropped=%d", r, e, count.Load())
		}
		got, e := s.Get(ctx, key)
		if e != nil || !bytes.Equal(got.Raw, lost.Raw) {
			t.Fatalf("lost-response raw: %v", e)
		}
		m = lost
	}) {
		return
	}
	// Reconstruct the adapter: retries depend on bucket state, not Go memory.
	fresh, _ := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	retry, err = fresh.Apply(ctx, m)
	if err != nil || !retry.Replayed || retry.Revision != 5 {
		t.Fatalf("fresh adapter replay: %+v %v", retry, err)
	}
	t.Logf("adapter lifecycle and race passed; retained warehouse=%s", warehouse)
}

// Force both inserts to be planned on the same empty snapshot, rather than
// relying on scheduler timing in the application-level same-ID race.
func TestLakeInsertConflict(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose integration only")
	}
	warehouse := bootstrapLake(t)
	a, b := lakeDB(t), lakeDB(t)
	attachLake(t, a, warehouse)
	attachLake(t, b, warehouse)
	lakeExec(t, a, "CREATE SCHEMA lake.fixture")
	lakeExec(t, a, `CREATE TABLE lake.fixture.insert_race (id VARCHAR) WITH ('format-version'='2')`)
	lakeExec(t, a, "BEGIN")
	lakeExec(t, b, "BEGIN")
	for _, db := range []*sql.DB{a, b} {
		var n int
		if e := db.QueryRow("SELECT count(*) FROM lake.fixture.insert_race").Scan(&n); e != nil || n != 0 {
			t.Fatalf("initial count %d: %v", n, e)
		}
	}
	lakeExec(t, a, "INSERT INTO lake.fixture.insert_race VALUES ('same')")
	lakeExec(t, b, "INSERT INTO lake.fixture.insert_race VALUES ('same')")
	lakeExec(t, a, "COMMIT")
	if _, e := b.Exec("COMMIT"); e == nil {
		t.Fatal("same-snapshot append commits both succeeded; adapter requires a stronger admission boundary")
	} else {
		t.Logf("second insert commit rejected: %v", e)
	}
	// Repeat on an already populated table: absence of the particular key must
	// be protected too, not just creation of the very first table snapshot.
	c, d := lakeDB(t), lakeDB(t)
	attachLake(t, c, warehouse)
	attachLake(t, d, warehouse)
	lakeExec(t, c, "BEGIN")
	lakeExec(t, d, "BEGIN")
	for _, db := range []*sql.DB{c, d} {
		var n int
		if e := db.QueryRow("SELECT count(*) FROM lake.fixture.insert_race WHERE id='next'").Scan(&n); e != nil || n != 0 {
			t.Fatalf("next-key count %d: %v", n, e)
		}
	}
	lakeExec(t, c, "INSERT INTO lake.fixture.insert_race VALUES ('next')")
	lakeExec(t, d, "INSERT INTO lake.fixture.insert_race VALUES ('next')")
	lakeExec(t, c, "COMMIT")
	if _, e := d.Exec("COMMIT"); e == nil {
		t.Fatal("populated-table append commits both succeeded")
	} else {
		t.Logf("populated-table insert rejected: %v", e)
	}
}

func TestLakeAdapterReadRetained(t *testing.T) {
	warehouse := os.Getenv("LAKE_ADAPTER_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained adapter warehouse only")
	}
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "tenant-'one", CollectionID: "arbitrary/records"}, RecordID: "record-'one"}
	r, err := s.Get(context.Background(), key)
	if err != nil || r.Revision != 5 || r.OperationID != "lost-response" || !bytes.Equal(r.Raw, []byte(`{"after":"response loss"}`)) {
		t.Fatalf("retained adapter record: %+v %v", r, err)
	}
}
