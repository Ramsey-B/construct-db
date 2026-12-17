package lakecontract

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/tests/schemafixture"
)

const replicaToken = "replica-fixture-token-not-a-secret"

// Launch the real serving binary, not a handler with alternate test wiring.
func startCollectionReplica(t *testing.T, warehouse, mode string) (*acceptanceHTTP, func()) {
	options := replicaOptions{}
	if os.Getenv("LAKE_COLLECTION_GUARDED_TEST") == "1" {
		options.guardDirectory = privateReplicaGuard(t)
		options.guardDomain = "replica_" + filepath.Base(options.guardDirectory)
	}
	return startCollectionReplicaWithOptions(t, warehouse, mode, options)
}

func privateReplicaGuard(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0700); err != nil {
		t.Fatal(err)
	}
	return directory
}

type replicaOptions struct {
	guardDirectory, guardDomain, s3Endpoint string
	catalogURL, tenant, maintenanceWorker   string
	allowCrash                              bool
	started                                 func(*exec.Cmd)
}

func startCollectionReplicaWithOptions(t *testing.T, warehouse, mode string, options replicaOptions) (*acceptanceHTTP, func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()
	cmd := exec.Command(os.Getenv("LAKE_COLLECTION_BINARY"), "serve")
	if options.guardDirectory != "" {
		cmd.Args[1] = "supervise"
	}
	cmd.Env = append(os.Environ(),
		"COLLECTION_API_TOKEN="+replicaToken, "COLLECTION_API_TENANT=replica-tenant",
		"COLLECTION_API_ADDR="+address, "COLLECTION_API_POLL=20ms",
		"COLLECTION_BACKGROUND_WORKERS="+mode, "COLLECTION_API_EXAMPLE_GRANTS=[]", "COLLECTION_API_IDENTITY_SCOPES=[]",
		"LAKE_CONTROL_DSN=postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable",
		"LAKE_CATALOG_URL=http://catalog:8181", "LAKE_WAREHOUSE="+warehouse,
		"LAKE_BUCKET=lake-preflight", "LAKE_S3_ENDPOINT=http://minio:9000", "LAKE_S3_REGION=us-east-1",
		"LAKE_S3_ACCESS_KEY=lake-local", "LAKE_S3_SECRET_KEY=lake-local-test-password",
		"LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions", "PLANNER_PROVIDER=disabled")
	cmd.Env = append(cmd.Env, "COLLECTION_GUARD_DIRECTORY="+options.guardDirectory, "COLLECTION_GUARD_DOMAIN="+options.guardDomain)
	maintenance := options.maintenanceWorker
	if maintenance == "" {
		maintenance = "disabled"
	}
	cmd.Env = append(cmd.Env, "COLLECTION_MAINTENANCE_WORKER="+maintenance)
	if options.catalogURL != "" {
		cmd.Env = append(cmd.Env, "LAKE_CATALOG_URL="+options.catalogURL)
	}
	if options.tenant != "" {
		cmd.Env = append(cmd.Env, "COLLECTION_API_TENANT="+options.tenant)
	}
	if options.s3Endpoint != "" {
		cmd.Env = append(cmd.Env, "LAKE_S3_ENDPOINT="+options.s3Endpoint)
	}
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if options.started != nil {
		options.started(cmd)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case e := <-done:
				if e != nil && !options.allowCrash {
					t.Error("replica shutdown", e)
				}
			case <-time.After(70 * time.Second):
				_ = cmd.Process.Kill()
				<-done
				t.Error("replica did not drain")
			}
		})
	}
	t.Cleanup(stop)
	client := &http.Client{Timeout: time.Second}
	endpoint := "http://" + address
	until := time.Now().Add(30 * time.Second)
	for time.Now().Before(until) {
		resp, e := client.Get(endpoint + "/readyz")
		if e == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent {
				return &acceptanceHTTP{t: t, server: &httptest.Server{URL: endpoint}}, stop
			}
		}
		select {
		case e := <-done:
			done <- e
			t.Fatal("replica startup exited", mode, e)
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("replica readiness deadline", mode)
	return nil, stop
}

// A deployment-boundary test, not independent-host capacity evidence. All three
// actual service processes run in the same isolated container/kernel.
func TestLakeCollectionReplicaRoles(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("requires isolated stack and compiled json-collections binary")
	}
	warehouse := bootstrapLake(t)
	_ = queueControl(t) // Ensure the isolated application database exists.
	t.Logf("warehouse=%s: two API-only processes, one background-enabled process", warehouse)
	first, stopFirst := startCollectionReplica(t, warehouse, "none")
	second, _ := startCollectionReplica(t, warehouse, "none")
	col := "replica-records"
	domain := schemafixture.Domains()[0]
	docs := map[string]string{}
	var mutations []acceptanceMutation
	var after []collectionapi.After
	for i, id := range []string{"one", "two", "three", "four"} {
		docs[id] = domain.Document(17, i, 0)
		h := first
		if i%2 != 0 {
			h = second
		}
		m := h.write(replicaToken, col, id, docs[id], false)
		mutations = append(mutations, m)
		after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
	}
	// No background host yet: neither API-only process may publish the queue.
	for pass := 0; pass < 5; pass++ {
		for _, m := range mutations {
			b := second.expect(replicaToken, col, "GET", "/records/"+url.PathEscape(m.id)+"/operations/"+url.PathEscape(m.op), nil, "", 200)
			var receipt collectionapi.Receipt
			if json.Unmarshal(b, &receipt) != nil || receipt.Published {
				t.Fatal("API-only host published work", string(b))
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	_, stopBackground := startCollectionReplica(t, warehouse, "all")
	// Initial bootstrap may wait for its first schema. This is not a load test
	// or a change to production query readiness behavior.
	for _, h := range []*acceptanceHTTP{first, second} {
		checkServingDomain(t, h, replicaToken, col, domain, docs, after)
	}
	g := first.ready(replicaToken, col, after)
	q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: col, Mode: "records", Output: "left"}, Limits: queryspec.Limits{Rows: 1, Bytes: 1 << 20}}
	var page collectionapi.RecordPage
	b := first.expect(replicaToken, col, "POST", "/queries/pages/start", q, "", 200)
	if json.Unmarshal(b, &page) != nil || page.NextCursor == "" {
		t.Fatal("first page", string(b))
	}
	seen := map[string]string{}
	for _, row := range page.Records {
		seen[row.ID] = row.Raw
	}
	stopFirst() // Cursor continuation must not depend on the originating process.
	for turn := 0; page.NextCursor != ""; turn++ {
		if turn >= 4 {
			t.Fatal("cursor did not finish")
		}
		b = second.expect(replicaToken, col, "POST", "/queries/pages/continue", map[string]string{"cursor": page.NextCursor}, "", 200)
		// The final response omits next_cursor. Decode into a fresh value so
		// the preceding cursor cannot survive an omitted JSON field.
		page = collectionapi.RecordPage{}
		if json.Unmarshal(b, &page) != nil || !page.PageComplete {
			t.Fatal("continuation", string(b))
		}
		for _, row := range page.Records {
			if _, ok := seen[row.ID]; ok {
				t.Fatal("duplicate cursor row")
			}
			seen[row.ID] = row.Raw
		}
	}
	if !reflect.DeepEqual(seen, docs) {
		t.Fatal("cross-process cursor mismatch", seen)
	}
	stopBackground()
	// Already-published reads remain usable without any background process.
	if got := second.expect(replicaToken, col, "GET", "/records/one", nil, "", 200); string(got) != docs["one"] {
		t.Fatal("raw read without workers")
	}
	replacement := domain.Document(17, 0, 1)
	m := second.write(replicaToken, col, "one", replacement, false)
	b = second.expect(replicaToken, col, "GET", "/records/one/operations/"+url.PathEscape(m.op), nil, "", 200)
	var receipt collectionapi.Receipt
	if json.Unmarshal(b, &receipt) != nil || receipt.Published {
		t.Fatal("replacement published without worker", string(b))
	}
	_, _ = startCollectionReplica(t, warehouse, "all")
	docs["one"] = replacement
	checkServingDomain(t, second, replicaToken, col, domain, docs, []collectionapi.After{{RecordID: "one", OperationID: m.op}})
	t.Log("PASS: 4 queued writes + replacement, 6 exact array-filtered count/record queries, cross-process cursor after origin shutdown, background restart, exact original bytes")
}
