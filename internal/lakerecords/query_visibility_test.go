package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestRawPointVerifiesReceiptOnTheReturnedRow(t *testing.T) {
	ctx := t.Context()
	r := &QueryReader{
		admission: &Admission{store: &Store{}},
		open: func(context.Context) (*sql.DB, error) {
			db := stageTestDB(t)
			_, err := db.Exec(`CREATE MACRO iceberg_scan(location, snapshot_from_id := 0) AS TABLE
				SELECT 'tenant' tenant_id, 'items' collection_id, record_id, revision,
					'op' operation_id, deleted, encode('{}') raw_bytes,
					CASE WHEN record_id = 'corrupt' THEN '' ELSE sha256('{}') END content_hash
				FROM (VALUES ('live', 3, false), ('deleted', 3, true),
					('duplicate', 3, false), ('duplicate', 4, true), ('corrupt', 3, false))
					AS records(record_id,revision,deleted)`)
			return db, err
		},
	}
	t.Cleanup(func() {
		if err := r.closeQueryEngine(); err != nil {
			t.Error(err)
		}
	})
	snapshot := TableSnapshot{MetadataLocation: "test", SnapshotID: 7}
	for _, tc := range []struct {
		id      string
		minimum int64
		want    error
	}{
		{"live", 3, nil},
		{"live", 2, nil},
		{"live", 4, ErrQueryVisibility},
		{"deleted", 4, ErrQueryVisibility},
		{"deleted", 3, collectionapi.ErrMissing},
		{"deleted", 0, collectionapi.ErrMissing},
		{"missing", 1, ErrQueryVisibility},
		{"missing", 0, collectionapi.ErrMissing},
		{"duplicate", 3, ErrQueryVisibility},
		{"corrupt", 3, ErrEvidence},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.id, tc.minimum), func(t *testing.T) {
			key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "items"}, RecordID: tc.id}
			point, err := r.readRawPoint(ctx, snapshot, key, tc.minimum)
			if !errors.Is(err, tc.want) {
				t.Fatalf("read point error = %v, want %v", err, tc.want)
			}
			if err == nil && (point.revision != 3 || string(point.raw) != "{}") {
				t.Fatalf("unexpected raw point %+v", point)
			}
		})
	}
}

func TestDirectQueryVerifiesReadAfterOnExecutionCheckout(t *testing.T) {
	ctx := t.Context()
	for _, required := range []int64{3, 4} {
		var db *sql.DB
		opens, scans, executions := 0, 0, 0
		r := &QueryReader{open: func(context.Context) (*sql.DB, error) {
			opens++
			db = stageTestDB(t)
			_, err := db.Exec(`CREATE MACRO iceberg_scan(location, snapshot_from_id := 0) AS TABLE
SELECT 't' tenant_id,'items' collection_id,'r' record_id,3::BIGINT revision`)
			return db, err
		}}
		cut := QueryCut{reader: r, tenant: "t", until: time.Now().Add(time.Minute),
			tables:            map[string]TableSnapshot{"items": {SnapshotID: 1, MetadataLocation: "s3://bucket/one.metadata.json"}},
			visibilityMinimum: map[string]map[string]int64{"items": {"r": required}}}
		observed := WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
			if e.End && e.Phase == "visibility_bucket" {
				scans++
			}
		})
		cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"items": {}}}
		p := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "items", Output: "items", Mode: "count"}
		err := r.runCompiledQuery(observed, cut, cat, p, QueryLimits{100, 4096}, func(_ context.Context, executionDB *sql.DB, _ querySQL) error {
			if executionDB != db || scans != 1 {
				t.Fatal("execution did not use the visibility checkout")
			}
			executions++
			return nil
		})
		if opens != 1 || scans != 1 || required == 3 && (err != nil || executions != 1) ||
			required == 4 && (!errors.Is(err, ErrQueryVisibility) || executions != 0) {
			t.Fatalf("revision=%d opens=%d scans=%d executions=%d err=%v", required, opens, scans, executions, err)
		}
	}
}

func TestVisibilityProofBoundaries(t *testing.T) {
	ctx := context.Background()
	var err error
	open := func(context.Context) (*sql.DB, error) {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		for _, sql := range []string{
			`CREATE TABLE visible(tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,deleted BOOLEAN)`,
			`INSERT INTO visible VALUES ('t','items','r',3,false),('t','items','gone',4,true),('other','items','r',99,false)`,
			`CREATE MACRO iceberg_scan(location, snapshot_from_id := 0) AS TABLE SELECT * FROM visible`,
		} {
			if _, err = db.Exec(sql); err != nil {
				t.Fatal(err)
			}
		}
		return db, nil
	}
	scans := 0
	observed := WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
		if e.End && e.Phase == "visibility_bucket" {
			scans++
		}
	})
	r := &QueryReader{admission: &Admission{namespace: "n"}, protectCuts: true, publishedFieldContracts: true,
		session: &querySession{gate: make(chan struct{}, 1)}, open: open}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"items": {TableUUID: "uuid", SnapshotID: 1, MetadataLocation: "s3://b/v1.metadata.json"}}}
	check := func(want map[string]int64, expected error, expectedScans int) {
		t.Helper()
		err := r.verifyReadAfter(observed, cut, map[string]map[string]int64{"items": want})
		if !errors.Is(err, expected) || scans != expectedScans {
			t.Fatalf("err=%v scans=%d want=%v/%d", err, scans, expected, expectedScans)
		}
	}
	// Newer physical replacements and tombstones both satisfy earlier receipts.
	check(map[string]int64{"r": 2, "gone": 4}, nil, 1)
	check(map[string]int64{"gone": 4, "r": 2}, nil, 1)
	check(map[string]int64{"r": 3, "gone": 4}, nil, 2)
	cut.tenant = "other"
	check(map[string]int64{"r": 2}, nil, 3)
	cut.tenant = "t"
	check(map[string]int64{"r": 2}, nil, 4)
	s := cut.tables["items"]
	s.SnapshotID++
	cut.tables["items"] = s
	check(map[string]int64{"r": 2}, nil, 5)
	s.TableUUID = "replacement"
	cut.tables["items"] = s
	check(map[string]int64{"r": 2}, nil, 6)
	s.MetadataLocation = "s3://b/v2.metadata.json"
	cut.tables["items"] = s
	check(map[string]int64{"r": 2}, nil, 7)
	r.admission.namespace = "other"
	check(map[string]int64{"r": 2}, nil, 8)
	// Compatibility readers always verify; they have no exclusive-publication proof.
	r.publishedFieldContracts = false
	check(map[string]int64{"r": 2}, nil, 9)
	check(map[string]int64{"r": 2}, nil, 10)
	r.publishedFieldContracts = true
	r.protectCuts = false
	check(map[string]int64{"r": 2}, nil, 11)
	r.protectCuts = true
	canceled, cancel := context.WithCancel(observed)
	cancel()
	if err = r.verifyReadAfter(canceled, cut, map[string]map[string]int64{"items": {"r": 2}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// The data snapshot/manifest stays immutable across a property-only commit.
	// Verify actual native scan counts, not just equality of generated keys.
	s = cut.tables["items"]
	s.manifestList, s.manifestSnapshot = "s3://b/snapshot-data.avro", s.SnapshotID
	cut.tables["items"] = s
	check(map[string]int64{"r": 2}, nil, 12)
	s.MetadataLocation = "s3://b/property-only.metadata.json"
	cut.tables["items"] = s
	check(map[string]int64{"r": 2}, nil, 12)
	s.manifestList = "s3://b/different-data.avro"
	cut.tables["items"] = s
	check(map[string]int64{"r": 2}, nil, 13)
	// Failed validation never installs a success proof. Query the same missing
	// requirement twice using independent engines (ordinary failure cleanup).
	r.admission.namespace = "failure-checks"
	if err := r.closeQueryEngine(); err != nil {
		t.Fatal(err)
	}
	r.session = nil
	r.open = func(context.Context) (*sql.DB, error) {
		d, e := sql.Open("duckdb", "")
		if e != nil {
			return nil, e
		}
		_, e = d.Exec(`CREATE MACRO iceberg_scan(location, snapshot_from_id := 0) AS TABLE SELECT 't' tenant_id,'items' collection_id,'r' record_id,1::BIGINT revision`)
		return d, e
	}
	check(map[string]int64{"r": 2}, ErrQueryVisibility, 14)
	check(map[string]int64{"r": 2}, ErrQueryVisibility, 15)
	check(map[string]int64{"missing": 1}, ErrQueryVisibility, 16)
}

func TestVisibilityProofUsesExactNativeManifestAcrossMetadataCommits(t *testing.T) {
	s := TableSnapshot{TableUUID: "uuid", SnapshotID: 11, MetadataLocation: "s3://bucket/one.metadata.json",
		manifestList: "s3://bucket/data/snap-11.avro", manifestSnapshot: 11}
	key := func(s TableSnapshot) [32]byte {
		return visibilityProofKey("namespace", QueryCut{tenant: "tenant", tables: map[string]TableSnapshot{"collection": s}}, map[string]map[string]int64{"collection": {"record": 2}})
	}
	proof := key(s)
	s.MetadataLocation = "s3://bucket/property-only.metadata.json"
	if key(s) != proof {
		t.Fatal("same immutable data graph invalidated read-after proof")
	}
	for _, mode := range []string{"snapshot", "uuid", "manifest", "historical-rebind", "different-bucket", "missing", "query", "credentials"} {
		t.Run(mode, func(t *testing.T) {
			changed := s
			switch mode {
			case "snapshot":
				changed.SnapshotID++
			case "uuid":
				changed.TableUUID = "other"
			case "manifest":
				changed.manifestList += "-different"
			case "historical-rebind":
				changed.manifestSnapshot++
			case "different-bucket":
				changed.manifestList = "s3://other/data/snap.avro"
			case "missing":
				changed.manifestList = ""
			case "query":
				changed.manifestList += "?altered=1"
			case "credentials":
				changed.manifestList = "s3://private:secret@bucket/data/snap.avro"
			}
			if key(changed) == proof {
				t.Fatal("changed or invalid graph reused native proof")
			}
		})
	}
}

func TestVisibilityProofCapacityAndConcurrency(t *testing.T) {
	var p visibilityProofs
	key := func(i int) [32]byte { return visibilityProofKey("n", QueryCut{tenant: fmt.Sprint(i)}, nil) }
	for i := 0; i < visibilityProofLimit; i++ {
		p.add(key(i))
	}
	if !p.contains(key(0)) {
		t.Fatal("initial proof absent")
	}
	p.add(key(0))
	p.add(key(visibilityProofLimit))
	if p.contains(key(0)) || len(p.keys) != visibilityProofLimit {
		t.Fatal("FIFO bound failed")
	}
	var wg sync.WaitGroup
	for lane := 0; lane < 8; lane++ {
		wg.Add(1)
		go func(l int) {
			defer wg.Done()
			for i := 0; i < 512; i++ {
				k := key(l*512 + i)
				p.add(k)
				p.contains(k)
			}
		}(lane)
	}
	wg.Wait()
	if len(p.keys) != visibilityProofLimit {
		t.Fatal("cache grew", len(p.keys))
	}
}
