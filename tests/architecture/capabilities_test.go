package architecture

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

type capabilityFixture struct {
	f      fixture
	roles  authority.CapabilityRoles
	db     map[string]*sql.DB
	dsn    map[string]string
	stores map[string]*authority.Store
}

func newCapabilityFixture(t *testing.T, ctx context.Context) capabilityFixture {
	t.Helper()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	if err := authority.InitializeReaderGuard(ctx, f.s, 4); err != nil {
		t.Fatal(err)
	}
	if err := authority.InitializeMaintenanceRecovery(ctx, f.s); err != nil {
		t.Fatal(err)
	}
	roles, err := authority.InitializeCapabilities(ctx, f.s, "jsrole_"+strings.TrimPrefix(f.ns, "authority_"))
	if err != nil {
		t.Fatal(err)
	}
	out := capabilityFixture{f: f, roles: roles, db: map[string]*sql.DB{}, dsn: map[string]string{}, stores: map[string]*authority.Store{}}
	for key, role := range map[string]string{"ingest": roles.Ingest, "broker": roles.Broker, "reader": roles.Reader, "publisher": roles.Publisher, "maintenance": roles.Maintenance} {
		login := role + "_login"
		if _, err = postgres(t).ExecContext(ctx, "CREATE ROLE "+login+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'local-capability-only' IN ROLE "+role); err != nil {
			t.Fatal(err)
		}
		dsn := "host=postgres port=5432 dbname=architecture user=" + login + " password=local-capability-only"
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		s, err := authority.Open(ctx, db, f.ns, f.binding, authority.DefaultLimits())
		if err != nil {
			t.Fatal(key, err)
		}
		out.db[key], out.dsn[key], out.stores[key] = db, dsn, s
	}
	return out
}

func deniedSQL(t *testing.T, ctx context.Context, db *sql.DB, stmt string) {
	t.Helper()
	_, err := db.ExecContext(ctx, stmt)
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "42501" {
		t.Fatalf("expected privilege rejection for %q: %v", stmt, err)
	}
}

func capabilityPublisher(t *testing.T, ctx context.Context, c capabilityFixture) *authority.Publisher {
	t.Helper()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, stmt := range []string{
		"LOAD ducklake", "LOAD postgres", "LOAD httpfs",
		"CREATE SECRET (TYPE s3, KEY_ID 'architecture-publisher', SECRET 'local-publisher-only', ENDPOINT 'minio:9000', REGION 'us-east-1', URL_STYLE 'path', USE_SSL false)",
		"ATTACH " + quote("ducklake:postgres:"+c.dsn["publisher"]) + " AS lake (CREATE_IF_NOT_EXISTS false, DATA_INLINING_ROW_LIMIT 0, METADATA_SCHEMA " + quote(c.f.binding) + ", META_SCHEMA " + quote(c.f.binding) + ", DATA_PATH " + quote("s3://architecture-probe/"+c.f.binding+"/") + ")",
	} {
		if _, err = db.ExecContext(ctx, stmt); err != nil {
			t.Fatal("publisher attach failed", err)
		}
	}
	p := &authority.Publisher{Store: c.stores["publisher"], Lake: db}
	p.Recovery, err = authority.OpenMaintenanceRecovery(ctx, p.Store)
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestAuthorityCapabilities(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	c := newCapabilityFixture(t, ctx)
	checkPublisherObjectPolicy(t, ctx, c.f.binding)
	ns, lake := c.f.ns, c.f.binding
	for _, role := range []string{"ingest", "broker"} {
		deniedSQL(t, ctx, c.db[role], "SELECT * FROM "+lake+".ducklake_snapshot LIMIT 0")
		deniedSQL(t, ctx, c.db[role], "UPDATE "+ns+".control SET epoch=epoch WHERE false")
		deniedSQL(t, ctx, c.db[role], "UPDATE "+ns+".reader_gate SET drain_token='' WHERE false")
	}
	deniedSQL(t, ctx, c.db["ingest"], "DELETE FROM "+ns+".reader_registrations WHERE false")
	deniedSQL(t, ctx, c.db["ingest"], "UPDATE "+ns+".tenants SET published=published WHERE false")
	deniedSQL(t, ctx, c.db["ingest"], "DELETE FROM "+ns+".outbox WHERE false")
	deniedSQL(t, ctx, c.db["broker"], "SELECT * FROM "+ns+".heads LIMIT 0")
	deniedSQL(t, ctx, c.db["reader"], "DELETE FROM "+ns+".reader_registrations WHERE false")
	deniedSQL(t, ctx, c.db["reader"], "UPDATE "+lake+".ducklake_snapshot SET snapshot_id=snapshot_id WHERE false")
	deniedSQL(t, ctx, c.db["publisher"], "UPDATE "+ns+".heads SET hash=hash WHERE false")
	deniedSQL(t, ctx, c.db["publisher"], "DELETE FROM "+ns+".reader_registrations WHERE false")
	deniedSQL(t, ctx, c.db["maintenance"], "DELETE FROM "+ns+".reader_registrations WHERE false")
	deniedSQL(t, ctx, c.db["maintenance"], "UPDATE "+ns+".control SET maintenance_token='' WHERE false")
	for role, db := range c.db {
		deniedSQL(t, ctx, db, "CREATE TABLE "+ns+".forbidden_"+role+"(id int)")
		if role != "publisher" {
			deniedSQL(t, ctx, db, "SET ROLE "+c.roles.Publisher)
		}
	}
	// Repeat provisioning cannot adopt/overwrite roles, and rolls back completely.
	if _, err := authority.InitializeCapabilities(ctx, c.f.s, "jsrole_"+strings.TrimPrefix(ns, "authority_")); err == nil {
		t.Fatal("duplicate capability initialization accepted")
	}
	p := capabilityPublisher(t, ctx, c)
	mustWrite(t, ctx, c.stores["ingest"], "a", []records.Input{put("seed", `{"n":9007199254740993}`)}, false, "seed")
	drain(t, ctx, p, "a")
	assertRead(t, ctx, c.f, "a", "seed", `{"n":9007199254740993}`, 1)
	for i := 0; i < 4; i++ {
		mustWrite(t, ctx, c.stores["ingest"], "a", []records.Input{put(fmt.Sprintf("merge-%d", i), `{"n":1}`)}, false, fmt.Sprintf("merge-%d", i))
		drain(t, ctx, p, "a")
	}
	cfg := authority.DefaultCompactionConfig()
	cfg.MinFiles = 2
	merged, err := p.Compact(ctx, "applied_batches", cfg)
	if err != nil || merged.FilesProcessed < 2 {
		t.Fatal("restricted publisher compaction", merged, err)
	}
	g, err := authority.OpenReaderGuard(ctx, c.stores["maintenance"], authority.DefaultReaderGuardConfig())
	if err != nil {
		t.Fatal(err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.stores["maintenance"].PreviewCleanup(ctx, authority.DefaultCleanupPreviewConfig()); err != nil {
		t.Fatal(err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	t.Log("CAPABILITY_RESULT separate_roles=true ingestion_and_publication=true drain_preview_only=true")
}

func TestAuthorityCapabilityAPIProcess(t *testing.T) {
	if os.Getenv("CAPABILITY_API_PROCESS") != "1" {
		t.Skip("restricted API subprocess only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, key := range []string{"PROBE_PG_DSN", "PROBE_S3_SECRET", "READER_PG_DSN", "READER_S3_SECRET", "BROKER_PG_DSN"} {
		if os.Getenv(key) != "" {
			t.Fatal("unexpected API credential", key)
		}
	}
	db, err := sql.Open("pgx", os.Getenv("API_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := authority.Open(ctx, db, os.Getenv("API_NAMESPACE"), os.Getenv("API_BINDING"), authority.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	deniedSQL(t, ctx, db, "SELECT * FROM "+os.Getenv("API_BINDING")+".ducklake_snapshot LIMIT 0")
	anonymous, err := http.Get("http://minio:9000/architecture-probe?list-type=2")
	if err != nil {
		t.Fatal(err)
	}
	anonymous.Body.Close()
	if anonymous.StatusCode != http.StatusForbidden {
		t.Fatal("anonymous bucket access allowed", anonymous.StatusCode)
	}
	reader, err := authority.NewRemoteReader(s, os.Getenv("API_BROKER_URL"), os.Getenv("API_BROKER_TOKEN"), 2, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	h, err := authority.Read(ctx, s, reader, "a", "seed")
	if err != nil || h.DataResident || h.Hash != records.Hash([]byte(h.Data)) {
		t.Fatal("remote point read", err)
	}
	other, err := authority.Read(ctx, s, reader, "b", "seed")
	if err != nil || h.Hash == other.Hash {
		t.Fatal("tenant crossing", err)
	}
	q := authority.ReaderQuery{Scopes: []authority.ReaderQueryScope{{Alias: "one", IDs: []string{"seed"}}}, Operations: []authority.ReaderQueryOperation{{Kind: "numeric_matches", Scope: "one", FieldPath: `$["n"]`, Operator: "eq", Number: "9007199254740993"}}}
	result, err := reader.Query(ctx, "a", q)
	if err != nil || len(result.Operations) != 1 || len(result.Operations[0].Matches) != 1 {
		t.Fatal("remote numeric evidence", err)
	}
	mustWrite(t, ctx, s, "a", []records.Input{put("pending", `{"x":true}`)}, false, "pending")
	if h, err = authority.Read(ctx, s, reader, "a", "pending"); err != nil || !h.DataResident {
		t.Fatal("ingest/resident read", err)
	}
	t.Log("CAPABILITY_API_RESULT no_lake_credentials=true typed_queries=true writes=true")
}

func TestAuthorityCapabilitiesRejectExistingGrants(t *testing.T) {
	for _, mode := range []string{"schema", "table", "column", "default"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			f := authorityFixture(t, ctx, authority.DefaultLimits())
			if err := authority.InitializeReaderGuard(ctx, f.s, 4); err != nil {
				t.Fatal(err)
			}
			if err := authority.InitializeMaintenanceRecovery(ctx, f.s); err != nil {
				t.Fatal(err)
			}
			prefix := "jsrole_" + strings.TrimPrefix(f.ns, "authority_")
			other := prefix + "_existing"
			admin := postgres(t)
			if _, err := admin.ExecContext(ctx, "CREATE ROLE "+other+" NOLOGIN"); err != nil {
				t.Fatal(err)
			}
			stmt := ""
			switch mode {
			case "schema":
				stmt = "GRANT USAGE ON SCHEMA " + f.binding + " TO " + other
			case "table":
				stmt = "GRANT SELECT ON " + f.ns + ".heads TO " + other
			case "column":
				stmt = "GRANT SELECT(data) ON " + f.ns + ".heads TO " + other
			case "default":
				stmt = "ALTER DEFAULT PRIVILEGES IN SCHEMA " + f.binding + " GRANT SELECT ON TABLES TO " + other
			}
			if _, err := admin.ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
			if _, err := authority.InitializeCapabilities(ctx, f.s, prefix); !errors.Is(err, authority.ErrInvariant) {
				t.Fatal("adopted foreign grants", err)
			}
			var exists bool
			if err := admin.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=$1)", prefix+"_ingest").Scan(&exists); err != nil || exists {
				t.Fatal("partial capability installation", exists, err)
			}
		})
	}
}

func TestAuthorityReaderGuardBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	c := newCapabilityFixture(t, ctx)
	p := capabilityPublisher(t, ctx, c)
	for _, tenant := range []string{"a", "b"} {
		raw := `{"n":9007199254740993}`
		if tenant == "b" {
			raw = `{"n":9007199254740994}`
		}
		mustWrite(t, ctx, c.stores["ingest"], tenant, []records.Input{put("seed", raw)}, false, "seed")
		drain(t, ctx, p, tenant)
	}
	token := strings.Repeat("b", 48)
	broker := exec.CommandContext(ctx, "/usr/local/bin/json-reader-broker")
	broker.Env = []string{"PATH=/usr/local/bin:/usr/bin:/bin", "GOMAXPROCS=4", "GORACE=halt_on_error=1", "BROKER_LISTEN=127.0.0.1:0", "BROKER_REPORT_LISTEN=true", "BROKER_ALLOW_LOCAL_HTTP=true", "BROKER_TOKEN=" + token, "BROKER_PG_DSN=" + c.dsn["broker"], "READER_PG_DSN=" + c.dsn["reader"], "READER_NAMESPACE=" + c.f.ns, "READER_BINDING=" + c.f.binding, "READER_DATA_PATH=s3://architecture-probe/" + c.f.binding + "/", "READER_S3_ENDPOINT=minio:9000", "READER_S3_TLS=false", "READER_S3_KEY=architecture-reader", "READER_S3_SECRET=local-reader-only", "READER_EXTENSION_DIRECTORY=/opt/duckdb/extensions"}
	stdout, err := broker.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	broker.Stderr = os.Stderr // Executable emits generic errors only.
	if err = broker.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if broker.ProcessState == nil {
			_ = broker.Process.Kill()
			_ = broker.Wait()
		}
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "BROKER_LISTEN=127.0.0.1:") {
		t.Fatal("broker startup", err)
	}
	endpoint := "http://" + strings.TrimSpace(strings.TrimPrefix(line, "BROKER_LISTEN="))
	response, err := http.Get(endpoint + "/query")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatal("unauthenticated broker access")
	}
	api := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthorityCapabilityAPIProcess$", "-test.v")
	api.Env = []string{"PATH=/usr/local/bin:/usr/bin:/bin", "GOMAXPROCS=4", "GORACE=halt_on_error=1", "CAPABILITY_API_PROCESS=1", "API_PG_DSN=" + c.dsn["ingest"], "API_NAMESPACE=" + c.f.ns, "API_BINDING=" + c.f.binding, "API_BROKER_URL=" + endpoint, "API_BROKER_TOKEN=" + token}
	output, err := api.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "CAPABILITY_API_RESULT") {
		t.Fatalf("restricted API failed: %v %s", err, output)
	}
	g, err := authority.OpenReaderGuard(ctx, c.stores["maintenance"], authority.DefaultReaderGuardConfig())
	if err != nil {
		t.Fatal(err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote, err := authority.NewRemoteReader(c.stores["ingest"], endpoint, token, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	if _, err = authority.Read(ctx, c.stores["ingest"], remote, "a", "seed"); !errors.Is(err, authority.ErrReaderAdmissionClosed) {
		t.Fatal("HTTP reader bypassed drain", err)
	}
	if err = broker.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err = broker.Wait(); err != nil {
		t.Fatal("broker did not close workers cleanly", err)
	}
	status, err := g.DrainStatus(ctx, d)
	if err != nil || !status.Quiescent || status.Registered != 0 {
		t.Fatal(status, err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	t.Log(fmt.Sprintf("BROKER_RESULT separate_api_process=true authenticated_typed_protocol=true clean_shutdown=true registered=%d", status.Registered))
	t.Logf("BROKER_FIXTURE namespace=%s binding=%s", c.f.ns, c.f.binding)
}

// Test-only SigV4 client: positive PUT verifies these credentials/signature, then
// DELETE of that exact disposable object must return AccessDenied, not a signing
// error or a missing-object result. The object is deliberately retained as evidence.
func checkPublisherObjectPolicy(t *testing.T, ctx context.Context, binding string) {
	t.Helper()
	sum := func(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
	mac := func(key []byte, value string) []byte {
		h := hmac.New(sha256.New, key)
		_, _ = h.Write([]byte(value))
		return h.Sum(nil)
	}
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		body := ""
		if method == http.MethodPut {
			body = `{"capability_probe":true}`
		}
		now := time.Now().UTC()
		date, stamp := now.Format("20060102"), now.Format("20060102T150405Z")
		req, err := http.NewRequestWithContext(ctx, method, "http://minio:9000/architecture-probe/"+binding+"/capability-policy-probe.json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		hash := sum([]byte(body))
		req.Header.Set("X-Amz-Date", stamp)
		req.Header.Set("X-Amz-Content-Sha256", hash)
		headers := "host:" + req.URL.Host + "\nx-amz-content-sha256:" + hash + "\nx-amz-date:" + stamp + "\n"
		signed := "host;x-amz-content-sha256;x-amz-date"
		canonical := method + "\n" + req.URL.EscapedPath() + "\n\n" + headers + "\n" + signed + "\n" + hash
		scope := date + "/us-east-1/s3/aws4_request"
		key := mac(mac(mac(mac([]byte("AWS4local-publisher-only"), date), "us-east-1"), "s3"), "aws4_request")
		signature := hex.EncodeToString(mac(key, "AWS4-HMAC-SHA256\n"+stamp+"\n"+scope+"\n"+sum([]byte(canonical))))
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=architecture-publisher/"+scope+", SignedHeaders="+signed+", Signature="+signature)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if method == http.MethodPut {
			if resp.StatusCode != http.StatusOK {
				t.Fatal("publisher object PUT denied", resp.StatusCode)
			}
		} else {
			var result struct {
				Code string `xml:"Code"`
			}
			if xml.Unmarshal(data, &result) != nil || resp.StatusCode != http.StatusForbidden || result.Code != "AccessDenied" {
				t.Fatal("publisher delete boundary", resp.StatusCode, result.Code)
			}
		}
	}
}
