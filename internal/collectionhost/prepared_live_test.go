package collectionhost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// The full host opens real ports and starts its ordinary workers. All data
// mutations use HTTP; control reads only observe readiness. No model calls.
func TestPreparedHostHTTP(t *testing.T) {
	if os.Getenv("PREPARED_HOST_TEST") != "1" || os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("LAKE_TEST_CONTROL_DSN") == "" {
		t.Skip("isolated local bucket stack required")
	}
	for _, executor := range []string{"duckdb", "trino"} {
		t.Run(executor, func(t *testing.T) { testPreparedHostHTTP(t, executor, false) })
	}
}

func TestPreparedHostJoinHTTP(t *testing.T) {
	if os.Getenv("PREPARED_HOST_TEST") != "1" || os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("LAKE_TEST_CONTROL_DSN") == "" {
		t.Skip("isolated local bucket stack required")
	}
	for _, executor := range []string{"duckdb", "trino"} {
		t.Run(executor, func(t *testing.T) { testPreparedHostHTTP(t, executor, true) })
	}
}

func TestPreparedFieldExpansionHTTP(t *testing.T) {
	if os.Getenv("PREPARED_HOST_TEST") != "1" || os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("LAKE_TEST_CONTROL_DSN") == "" {
		t.Skip("isolated local bucket stack required")
	}
	t.Setenv("PREPARED_FIELD_EXPANSION_TEST", "1")
	testPreparedHostHTTP(t, "duckdb", true)
}

func testPreparedHostHTTP(t *testing.T, executor string, joinsOnly bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	tenant := fmt.Sprintf("prepared_host_%d", time.Now().UnixNano())
	warehouse, bucket := os.Getenv("TRINO_SUMMARY_TEST_WAREHOUSE"), os.Getenv("TRINO_SUMMARY_TEST_BUCKET")
	if warehouse == "" {
		warehouse = "prepared_host"
	}
	if bucket == "" {
		bucket = "prepared-host"
	}
	c := envConfig(t, map[string]string{
		"COLLECTION_API_TENANT": tenant, "LAKE_CONTROL_DSN": os.Getenv("LAKE_TEST_CONTROL_DSN"),
		"LAKE_CATALOG_URL": os.Getenv("TRINO_SUMMARY_TEST_CATALOG"), "LAKE_WAREHOUSE": warehouse, "LAKE_BUCKET": bucket,
		"LAKE_S3_ENDPOINT": os.Getenv("TRINO_SUMMARY_TEST_OBJECTS"), "LAKE_S3_ACCESS_KEY": "count-task-test", "LAKE_S3_SECRET_KEY": "count-task-local-test",
		"LAKE_QUERY_S3_ACCESS_KEY": "constructdb-reader-test", "LAKE_QUERY_S3_SECRET_KEY": "constructdb-reader-local-test", "COLLECTION_TRINO_QUERY_USER": "constructdb_reader",
		"LAKE_EXTENSION_DIRECTORY": os.Getenv("LAKE_EXTENSION_DIRECTORY"), "COLLECTION_QUERY_EXECUTOR": executor, "COLLECTION_TRINO_ENDPOINT": os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"),
		"COLLECTION_COUNT_SUMMARY_WORKER": "external", "COLLECTION_RELATIONSHIP_WORKERS": "0", "COLLECTION_FIELD_VALUE_WORKERS": "1",
		// This host shares the live warehouse with ordinary workers. Its physical
		// derivation layout must match that warehouse; an alternate one-shard test
		// table races the existing sixteen-shard publisher and can prevent drain.
		"COLLECTION_FIELD_VALUE_SHARDS": "16", "COLLECTION_FIELD_VALUE_BUCKETS": "16", "COLLECTION_FIELD_VALUE_TABLE": "occurrences_v2",
		"COLLECTION_SUBTREE_PROJECTIONS": "1", "COLLECTION_API_POLL": "50ms", "COLLECTION_MEMBERSHIP_TEMP_DIR": t.TempDir(),
	})
	if os.Getenv("PREPARED_CONTENT_IDENTITY_TEST") == "1" {
		c.ExternalCountSummary = false
	}
	reads := &postingReadMeter{}
	objects := s3.NewFromConfig(aws.Config{Region: c.Region, Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: c.AccessKey, SecretAccessKey: c.SecretKey}, nil
	})}, func(o *s3.Options) { o.BaseEndpoint = aws.String(c.S3Endpoint); o.UsePathStyle = true })
	if _, err := objects.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(c.Bucket)}); err != nil {
		var owned *types.BucketAlreadyOwnedByYou
		if !errors.As(err, &owned) {
			t.Fatal(err)
		}
	}
	// The Trino fixture catalog must point at the same selected warehouse.
	if err := c.InitLocal(ctx); err != nil {
		t.Fatal(err)
	}
	handler, ports, extra, closePorts, err := c.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closePorts()
	workers, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- joinWorkers(extra, func(ctx context.Context) error {
			return ports.RunWorkers(ctx, jsonprofile.DefaultLimits(), c.Poll, func(err error) { t.Log("background retry", fieldValueErrorClass(err)) })
		})(workers)
	}()
	defer func() { stop(); <-done }()
	var overlap atomic.Bool
	entered := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if overlap.Load() && strings.HasSuffix(r.URL.Path, "/queries/execute") {
			entered <- struct{}{}
		}
		requestContext := lakerecords.WithQueryPhaseObserver(r.Context(), func(event lakerecords.QueryPhaseEvent) {
			reads.observe(event)
			if os.Getenv("PREPARED_MEMBERSHIP_CATCHUP_TEST") == "1" && event.End {
				t.Logf("catchup_query_phase phase=%s elapsed_ms=%d", event.Phase, event.Elapsed.Milliseconds())
			}
		})
		if os.Getenv("PREPARED_MEMBERSHIP_CATCHUP_TEST") == "1" {
			requestContext = lakerecords.WithQueryEngineObserver(requestContext, func(event lakerecords.QueryEngineEvent) {
				t.Logf("catchup_engine phase=%s elapsed_ms=%d", event.Phase, event.Elapsed.Milliseconds())
			})
		}
		if joinsOnly && strings.HasSuffix(r.URL.Path, "/queries/execute") {
			requestContext = reads.work.context(requestContext)
		}
		handler.ServeHTTP(w, r.WithContext(requestContext))
	}))
	defer server.Close()
	call := func(method, path string, body any, op string) (int, []byte) {
		t.Helper()
		wire, _ := json.Marshal(body)
		if raw, ok := body.(string); ok {
			wire = []byte(raw)
		}
		if body == nil {
			wire = nil
		}
		req, e := http.NewRequestWithContext(ctx, method, server.URL+"/v2/collections/docs"+path, strings.NewReader(string(wire)))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("Content-Type", "application/json")
		if op != "" {
			req.Header.Set("Idempotency-Key", op)
		}
		resp, e := (&http.Client{Timeout: 30 * time.Second}).Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		wire, e = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if e != nil {
			t.Fatal(e)
		}
		return resp.StatusCode, wire
	}
	control, err := sql.Open("pgx", c.ControlDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if joinsOnly {
		testPreparedJoinHTTP(t, ctx, server.URL, control, c, reads)
		return
	}
	var native *trino.Client
	if executor == "trino" {
		native, err = trino.New(c.TrinoEndpoint)
		if err != nil {
			t.Fatal(err)
		}
	}
	previousRoot := ""
	var retained *collectionapi.QuerySnapshot
	var retainedQuery collectionapi.Query
	var concurrentQuery collectionapi.Query
	concurrentDone := make(chan error, 2)
	concurrentAnswers := 0
	for _, value := range []int{7, 11} {
		if value == 11 {
			// Two HTTP read requests overlap the ordinary replacement and
			// autonomous schema/artifact/registration workers. Either committed
			// value is valid; a partial, unavailable or wrong answer is not.
			overlap.Store(true)
			for i := 0; i < 2; i++ {
				go func() {
					wire, _ := json.Marshal(concurrentQuery)
					req, e := http.NewRequestWithContext(ctx, "POST", server.URL+"/v2/collections/docs/queries/execute", strings.NewReader(string(wire)))
					if e != nil {
						concurrentDone <- e
						return
					}
					req.Header.Set("Authorization", "Bearer "+testToken)
					req.Header.Set("Content-Type", "application/json")
					resp, e := (&http.Client{Timeout: 30 * time.Second}).Do(req)
					if e != nil {
						concurrentDone <- e
						return
					}
					defer resp.Body.Close()
					var result collectionapi.Result
					e = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result)
					if e == nil && (resp.StatusCode != 200 || !result.Complete || result.Count != 1 || result.Sum == nil || (*result.Sum != "7" && *result.Sum != "11")) {
						e = fmt.Errorf("concurrent query: HTTP %d, result %+v", resp.StatusCode, result)
					}
					concurrentDone <- e
				}()
			}
			for i := 0; i < 2; i++ {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			overlap.Store(false)
		}
		code, wire := call("POST", "/records/one/operations", nil, "")
		var op struct {
			ID string `json:"operation_id"`
		}
		if code != 201 || json.Unmarshal(wire, &op) != nil || op.ID == "" {
			t.Fatal("operation", code, string(wire))
		}
		raw := fmt.Sprintf(` {"n":%d,"host":"north-node","a":[{"x":"yes","y":false},{"x":"no","y":true}]} `, value)
		code, wire = call("PUT", "/records/one", raw, op.ID)
		if code != 202 {
			t.Fatal("write", code, string(wire))
		}
		var schema collectionapi.Schema
		ready := false
		for deadline := time.Now().Add(50 * time.Second); time.Now().Before(deadline); {
			code, wire = call("POST", "/schema", map[string]any{"after": []collectionapi.After{{RecordID: "one", OperationID: op.ID}}}, "")
			if code == 200 && json.Unmarshal(wire, &schema) == nil && schema.Complete && schema.State == "ready" {
				// Source equality is checked below by the real query admission path.
				var root string
				e := control.QueryRowContext(ctx, `SELECT o.location FROM lake_admission.projection_artifacts d JOIN lake_admission.projection_artifact_objects o USING(namespace,location) JOIN lake_admission.collections c ON c.namespace=o.namespace AND c.scope=o.scope WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection='docs' AND ($3='duckdb' OR o.native_binding->>'ready'='true')`, c.Warehouse, tenant, executor).Scan(&root)
				if e != nil && e != sql.ErrNoRows {
					t.Fatal(e)
				}
				if e == nil && root != previousRoot {
					previousRoot = root
					ready = true
					break
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		if !ready {
			t.Fatal("automatic schema/artifact/registration publication deadline", code, string(wire))
		}
		// Observe actual autonomous posting publication, never seed control rows
		// or issue a test capability. The index must cover this exact raw cut.
		for deadline := time.Now().Add(30 * time.Second); ; {
			var indexed bool
			err := control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.field_value_work w
JOIN lake_admission.collections c USING(namespace,scope)
JOIN lake_admission.projection_artifacts d USING(namespace,scope)
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection='docs'
AND w.completed=w.requested AND w.coverage_status='complete'
AND w.source_table_uuid=d.table_uuid AND w.source_snapshot=d.snapshot_id::text
AND w.posting_snapshot IS NOT NULL)`, c.Warehouse, tenant).Scan(&indexed)
			if err != nil {
				t.Fatal(err)
			}
			if indexed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("same-cut autonomous posting publication deadline")
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		// This is an observation of the ordinary publisher, not fixture-injected
		// authority. Reads below must consume the exact sealed descriptor.
		var publicationBound bool
		if err := control.QueryRowContext(ctx, `SELECT (
o.publication_binding->>'version'='validated-file-set-v1'
AND o.publication_binding->>'namespace'=d.namespace
AND o.publication_binding->>'scope'=d.scope
AND o.publication_binding->>'units'=o2.unit_validation_version
AND o.publication_binding->>'identities'=o.record_identity_validation
AND length(o.publication_binding->>'fields_hash')=64
AND o.field_evidence->>'version'='prepared-field-contract-v1'
AND o.field_evidence->>'layout'=d.layout_hash
AND (o.field_evidence->>'rows')::bigint=d.row_count
AND o2.field_evidence->>'version'='prepared-field-contract-v1'
AND EXISTS(SELECT 1 FROM jsonb_array_elements(o.field_evidence->'fields') k WHERE k->'field'->'Path'='["host"]'::jsonb AND k->'key_inputs'->>'version'='key-inputs-v1' AND (k->'key_inputs'->>'invalid')::bigint=$3)
AND EXISTS(SELECT 1 FROM jsonb_array_elements(o2.field_evidence->'fields') k WHERE k->'field'->'Path'='["host"]'::jsonb AND k->'key_inputs'->>'version'='key-inputs-v1' AND (k->'key_inputs'->>'invalid')::bigint=CASE WHEN (o2.field_evidence->>'live')::bigint=0 THEN 0 ELSE $3 END)
AND o.publication_binding->'artifact'=jsonb_build_object('version',d.version,'table_uuid',d.table_uuid,'snapshot_id',d.snapshot_id,'location',d.location,'layout_hash',d.layout_hash,'row_count',d.row_count,'file_count',d.file_count,'files_hash',d.files_hash)
) IS TRUE FROM lake_admission.projection_artifacts d
JOIN lake_admission.projection_artifact_objects o USING(namespace,location)
JOIN lake_admission.projection_artifact_files f ON f.namespace=d.namespace AND f.root_location=d.location AND f.ordinal=1
JOIN lake_admission.projection_artifact_objects o2 ON o2.namespace=f.namespace AND o2.location=f.location
WHERE d.namespace=$1 AND d.location=$2`, c.Warehouse, previousRoot, schemacatalog.KeyInputInvalidMask("north-node")).Scan(&publicationBound); err != nil || !publicationBound {
			t.Fatal("publication not exactly bound", publicationBound, err)
		}
		// Exercise the application-wired conditional publisher, not an inherited
		// direct COPY implementation. Both root and child objects must carry its
		// producer digest. No direct writes to control/catalog state are used.
		locations, err := control.QueryContext(ctx, `SELECT location FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 UNION SELECT $2`, c.Warehouse, previousRoot)
		if err != nil {
			t.Fatal(err)
		}
		var published []string
		for locations.Next() {
			var location string
			if err := locations.Scan(&location); err != nil {
				locations.Close()
				t.Fatal(err)
			}
			published = append(published, location)
		}
		if err := errors.Join(locations.Err(), locations.Close()); err != nil {
			t.Fatal(err)
		}
		for _, location := range published {
			u, err := url.Parse(location)
			if err != nil || u.Host != c.Bucket {
				t.Fatal("unexpected artifact location")
			}
			head, err := objects.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &c.Bucket, Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
			if err != nil || head == nil || len(head.Metadata["constructdb-sha256"]) != 64 || aws.ToInt64(head.ContentLength) <= 0 {
				t.Fatal("conditional publication metadata absent", err)
			}
		}
		code, wire = call("GET", "/records/one", nil, "")
		if code != 200 || string(wire) != raw {
			t.Fatal("CRUD raw GET", code, string(wire))
		}
		code, wire = call("POST", "/fields/search", collectionapi.FieldSearch{Generation: schema.Generation, Limit: 64}, "")
		var fields collectionapi.FieldPage
		if code != 200 || json.Unmarshal(wire, &fields) != nil {
			t.Fatal("fields", code, string(wire))
		}
		var id, hostID, xID, yID string
		for _, f := range fields.Fields {
			switch f.Path {
			case `$["n"]`:
				id = f.ID
			case `$["host"]`:
				hostID = f.ID
			case `$["a"][]["x"]`:
				xID = f.ID
			case `$["a"][]["y"]`:
				yID = f.ID
			}
		}
		if id == "" || hostID == "" || xID == "" || yID == "" {
			t.Fatal("missing inferred selection fields", fields)
		}
		for _, check := range []struct {
			name       string
			predicates []queryspec.Predicate
			count      int64
			admitted   int64
		}{
			// Small integer domains are not enrolled by discovery. Complete
			// population coverage must not turn absent postings into zero rows.
			{"unenrolled_integer", []queryspec.Predicate{{Side: "docs", Field: id, Op: "eq", Value: json.RawMessage(fmt.Sprint(value))}}, 1, 0},
			{"string", []queryspec.Predicate{{Side: "docs", Field: hostID, Op: "eq", Value: json.RawMessage(`"north-node"`)}}, 1, 1},
			{"absent", []queryspec.Predicate{{Side: "docs", Field: hostID, Op: "eq", Value: json.RawMessage(`"absent"`)}}, 0, 1},
			{"array", []queryspec.Predicate{{Side: "docs", Field: xID, Op: "eq", Value: json.RawMessage(`"yes"`)}}, 1, 1},
			{"different_members", []queryspec.Predicate{{Side: "docs", Field: xID, Op: "eq", Value: json.RawMessage(`"yes"`)}, {Side: "docs", Field: yID, Op: "eq", Value: json.RawMessage(`true`)}}, 0, 1},
		} {
			before := reads.snapshot()
			q := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: "docs", Generation: schema.Generation}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "docs", Output: "docs", Mode: "count", Predicates: check.predicates}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			started := time.Now()
			code, wire = call("POST", "/queries/execute", q, "")
			var result collectionapi.Result
			if code != 200 || json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != check.count {
				t.Fatal("posting-backed query", check.name, code, string(wire))
			}
			delta := reads.snapshot().minus(before)
			if delta.admitted != check.admitted || delta.lookups != 1 {
				t.Fatal("query did not use actual bucket posting selection", check.name, delta)
			}
			t.Logf("posting_http engine=%s version=%d case=%s count=%d admitted=%d elapsed_ms=%d lookup_ms=%d", executor, value, check.name, result.Count, delta.admitted, time.Since(started).Milliseconds(), delta.lookupNS/int64(time.Millisecond))
		}
		if value == 7 {
			concurrentQuery = collectionapi.Query{Generation: schema.Generation, Plan: queryspec.Plan{Collection: "docs", Output: "left", Mode: "sum", SumField: id}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			retainedQuery = collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: "docs", Generation: schema.Generation}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "docs", Output: "docs", Mode: "records"}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			retainedQuery.Plan.Predicates = []queryspec.Predicate{{Side: "docs", Field: hostID, Op: "eq", Value: json.RawMessage(`"north-node"`)}}
			code, wire = call("POST", "/queries/snapshots/start", retainedQuery, "")
			var pinned collectionapi.Result
			if code != 200 || json.Unmarshal(wire, &pinned) != nil || pinned.Snapshot == nil || pinned.Snapshot.Token == "" || !pinned.Complete || pinned.Count != 1 || len(pinned.Records) != 1 || pinned.Records[0].Raw != raw {
				t.Fatal("pin original CRUD snapshot", code, string(wire))
			}
			retained = pinned.Snapshot
		} else {
			for i := 0; i < 2; i++ {
				select {
				case e := <-concurrentDone:
					if e != nil {
						t.Fatal(e)
					}
					concurrentAnswers++
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
		}
		for _, mode := range []string{"sum", "records"} {
			plan := queryspec.Plan{Collection: "docs", Output: "left", Mode: mode}
			if mode == "sum" {
				plan.SumField = id
			} else {
				plan.Predicates = []queryspec.Predicate{{Side: "left", Field: id, Op: "not_null"}}
			}
			q := collectionapi.Query{Generation: schema.Generation, Plan: plan, After: []collectionapi.After{{RecordID: "one", OperationID: op.ID}}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			code, wire = call("POST", "/queries/execute", q, "")
			var result collectionapi.Result
			if code != 200 || json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != 1 {
				t.Fatal("query", code, string(wire))
			}
			if mode == "sum" && (result.Sum == nil || *result.Sum != fmt.Sprint(value)) || mode == "records" && (len(result.Records) != 1 || result.Records[0].Raw != raw) {
				t.Fatal("wrong exact answer", string(wire))
			}
			if mode == "records" {
				code, wire = call("POST", "/queries/pages/start", q, "")
				var page collectionapi.RecordPage
				if code != 200 || json.Unmarshal(wire, &page) != nil || !page.PageComplete || page.HasMore || page.Returned != 1 || len(page.Records) != 1 || page.Records[0].Raw != raw {
					t.Fatal("prepared HTTP page", code, string(wire))
				}
			}
		}
		if executor == "trino" {
			var table string
			if err := control.QueryRowContext(ctx, `SELECT native_binding->>'table' FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, c.Warehouse, previousRoot).Scan(&table); err != nil || !name.MatchString(table) {
				t.Fatal("prepared table identity", err)
			}
			for _, marker := range []string{"record_keys AS", "page_candidates AS"} {
				observed, err := native.Query(ctx, "SELECT count(*) FROM system.runtime.queries WHERE state='FINISHED' AND query LIKE '%"+table+"%' AND query LIKE '%FOR VERSION AS OF%' AND query LIKE '%"+marker+"%'")
				if err != nil || len(observed.Rows) != 1 || string(observed.Rows[0][0]) == "0" {
					t.Fatal("HTTP query did not execute prepared snapshot", marker, observed, err)
				}
			}
		}
	}
	// Replacement and delete must never change the older pinned view. The current
	// view must nevertheless honor the delete, including direct raw retrieval.
	replay := func() {
		before := reads.snapshot()
		code, wire := call("POST", "/queries/snapshots/execute", map[string]any{"token": retained.Token, "query": retainedQuery}, "")
		var result collectionapi.Result
		if code != 200 || json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != 1 || len(result.Records) != 1 || result.Records[0].Raw != ` {"n":7,"host":"north-node","a":[{"x":"yes","y":false},{"x":"no","y":true}]} ` {
			t.Fatal("historical raw CRUD snapshot", code, string(wire))
		}
		if delta := reads.snapshot().minus(before); delta.admitted != 0 || delta.lookups != 1 {
			t.Fatal("historical query used a newer posting cut", delta)
		}
	}
	replay()
	code, wire := call("POST", "/records/one/operations", nil, "")
	var deletion struct {
		ID string `json:"operation_id"`
	}
	if code != 201 || json.Unmarshal(wire, &deletion) != nil || deletion.ID == "" {
		t.Fatal("delete operation", code, string(wire))
	}
	code, wire = call("DELETE", "/records/one", nil, deletion.ID)
	if code != 202 {
		t.Fatal("delete admission", code, string(wire))
	}
	deleted := false
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		code, wire = call("GET", "/records/one/operations/"+deletion.ID, nil, "")
		var receipt collectionapi.Receipt
		if code == 200 && json.Unmarshal(wire, &receipt) == nil && receipt.Published {
			deleted = true
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !deleted {
		t.Fatal("delete publication deadline", code, string(wire))
	}
	code, wire = call("GET", "/records/one", nil, "")
	if code != 404 {
		t.Fatal("deleted record still current", code, string(wire))
	}
	// Deleting the only record can remove the inferred fields. The direct query
	// API is generation-bound: refresh metadata after this meaningful change,
	// rather than asking it to execute a stale generation from before replacement.
	var current collectionapi.Schema
	ready := false
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		code, wire = call("POST", "/schema", map[string]any{"after": []collectionapi.After{{RecordID: "one", OperationID: deletion.ID}}}, "")
		if code == 200 && json.Unmarshal(wire, &current) == nil && current.Complete && current.State == "ready" {
			ready = true
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !ready {
		t.Fatal("post-delete schema deadline", code, string(wire))
	}
	q := collectionapi.Query{Generation: current.Generation, Plan: queryspec.Plan{Collection: "docs", Output: "left", Mode: "count"}, After: []collectionapi.After{{RecordID: "one", OperationID: deletion.ID}}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
	code, wire = call("POST", "/queries/execute", q, "")
	var empty collectionapi.Result
	if code != 200 || json.Unmarshal(wire, &empty) != nil || !empty.Complete || empty.Count != 0 {
		t.Fatal("deleted record still counted", code, string(wire))
	}
	replay()
	code, wire = call("POST", "/queries/snapshots/close", map[string]string{"token": retained.Token}, "")
	if code != 204 {
		t.Fatal("close retained snapshot", code, string(wire))
	}
	// Foreground correctness is insufficient if delete leaves infinite derived
	// work or unreclaimable unpinned artifacts behind. Observe ordinary workers;
	// do not manually complete jobs, remove objects or rewrite queue timestamps.
	var membershipReady, projectionReady bool
	var retiredObjects int64
	for deadline := time.Now().Add(45 * time.Second); ; {
		err = control.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM lake_admission.membership_projection_work w
 JOIN lake_admission.membership_projections p USING(namespace,tenant)
 WHERE w.namespace=$1 AND w.tenant=$2 AND w.completed=w.requested AND p.rows=0),
 EXISTS(SELECT 1 FROM lake_admission.projection_artifact_work w
 JOIN lake_admission.collections c USING(namespace,scope)
 WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection='docs' AND w.completed=w.requested),
 (SELECT count(*) FROM lake_admission.projection_artifact_objects o
 JOIN lake_admission.collections c USING(namespace,scope)
 WHERE o.namespace=$1 AND c.tenant=$2 AND o.state<>'current'
 AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files f
 WHERE f.namespace=o.namespace AND f.location=o.location))`, c.Warehouse, tenant).
			Scan(&membershipReady, &projectionReady, &retiredObjects)
		if err != nil {
			t.Fatal(err)
		}
		if membershipReady && projectionReady && retiredObjects == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("background drain deadline: membership=%t projection=%t unreferenced_objects=%d tenant=%s", membershipReady, projectionReady, retiredObjects, tenant)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Log("autonomous delete drain: current empty membership, projection caught up, zero unreferenced artifact objects", tenant)
	t.Log("conditional root/child publication, API create/read/replace/delete, pinned raw replay after replacement/delete, six prepared answers, two concurrent complete answers, current count zero", concurrentAnswers, tenant)
}
