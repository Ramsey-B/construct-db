package lakerecords

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Requires the established disposable Trino 483/MinIO warehouse. This exercises
// the production capture, durable remote-use and decode paths, not HTTP/model
// planning or the application's foreground profile selector.
func TestTrinoQueryProtectedIceberg(t *testing.T) {
	endpoint, catalogURL := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), os.Getenv("TRINO_SUMMARY_TEST_CATALOG")
	if endpoint == "" || catalogURL == "" {
		t.Skip("requires capped Trino/MinIO stack")
	}
	_, reader, _ := trinoReadFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	plain, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	client, err := trino.NewQueuedClient(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(statement string) trino.Result {
		t.Helper()
		r, e := plain.Query(ctx, statement)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	schema := fmt.Sprintf("protected_read_%d", time.Now().UnixNano())
	reader.admission.store.prefix = "lake." + schema
	query("CREATE SCHEMA lake." + schema)
	table, _ := tableName(jsonprofile.Collection{TenantID: "tenant", CollectionID: "docs"})
	name := "lake." + schema + "." + table
	query("CREATE TABLE " + name + " (tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,raw_bytes VARBINARY,content_hash VARCHAR,profile_json VARBINARY,projection_complete BOOLEAN) WITH (format='PARQUET',format_version=2)")
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("retained failed native fixture", schema)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if _, e := plain.Query(ctx, "DROP TABLE "+name); e != nil {
			t.Error(e)
		}
		if _, e := plain.Query(ctx, "DROP SCHEMA lake."+schema); e != nil {
			t.Error(e)
		}
	})
	literal := func(s string) string { return "from_utf8(from_hex('" + hex.EncodeToString([]byte(s)) + "'))" }
	raw := ` {"cost":9007199254740993,"label":"alpha"} `
	profile := `{"version":"json-record-evidence-v1","source":{"tenant_id":"tenant","collection_id":"docs","slice":"r1","snapshot":"1"},"coverage_complete":true}`
	query("INSERT INTO " + name + " VALUES ('tenant','docs','r1',1,'op1',false,to_utf8(" + literal(raw) + "),lower(to_hex(sha256(to_utf8(" + literal(raw) + ")))),to_utf8(" + literal(profile) + "),false)")
	request, err := http.NewRequestWithContext(ctx, "GET", catalogURL+"/catalog/v1/config?warehouse=trino-summary", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	response.Body.Close()
	if err != nil || response.StatusCode != 200 {
		t.Fatal("catalog config", err, response.StatusCode)
	}
	var config struct {
		Defaults map[string]string `json:"defaults"`
	}
	if json.Unmarshal(body, &config) != nil || config.Defaults["prefix"] == "" {
		t.Fatal("missing catalog prefix")
	}
	reader.load, err = RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, catalogURL+"/catalog/v1/"+url.PathEscape(config.Defaults["prefix"])+"/namespaces/"+schema+"/tables")
	if err != nil {
		t.Fatal(err)
	}
	// Capture's optional sidecar lookup uses the existing shared metadata tables.
	if _, err = reader.admission.control.ExecContext(ctx, admissionDDL+projectionArtifactDDL); err != nil {
		t.Fatal(err)
	}
	cut, err := reader.Capture(ctx, "tenant", []string{"docs"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	remote, err := NewTrinoQueryReader(reader, client)
	if err != nil {
		t.Fatal(err)
	}
	catalog := QueryCatalog{Tenant: "tenant", Collections: map[string]QueryCollection{"docs": {ValidateTypes: true, Fields: map[string]QueryField{"cost": {Path: []string{"cost"}, Type: "integer"}}}}}
	query("DELETE FROM " + name + " WHERE record_id='r1'")
	loadCurrent := reader.load
	replacedDuringRead := false
	reader.load = func(ctx context.Context, table string) (TableSnapshot, error) {
		if !replacedDuringRead {
			replacedDuringRead = true
			if n := trinoReadUses(t, reader); n != 1 {
				t.Fatal("replacement must run during a protected remote read", n)
			}
			replacement := `{"cost":17,"label":"replacement"}`
			query("INSERT INTO " + name + " VALUES ('tenant','docs','r1',1,'op2',false,to_utf8(" + literal(replacement) + "),lower(to_hex(sha256(to_utf8(" + literal(replacement) + ")))),to_utf8(" + literal(profile) + "),false)")
		}
		return loadCurrent(ctx, table)
	}
	for _, mode := range []string{"count", "sum", "records"} {
		t.Run(mode, func(t *testing.T) {
			p := QueryPlan{Collection: "docs", Output: "left", Mode: mode}
			if mode == "sum" {
				p.SumField = "cost"
			}
			out, e := remote.Execute(ctx, cut, catalog, p, QueryLimits{Rows: 10, Bytes: 1000})
			if e != nil || !out.Complete || out.Count != 1 {
				t.Fatal(out, e)
			}
			if mode == "sum" && (out.Sum == nil || *out.Sum != "9007199254740993") {
				t.Fatal(out)
			}
			if mode == "records" && (len(out.Records) != 1 || out.Records[0].Raw != raw) {
				t.Fatal(out)
			}
		})
	}
	// Type changes preserve the existing retry classification, while failed
	// output budgets cannot become schema-replan requests.
	badCatalog := QueryCatalog{Tenant: "tenant", Collections: map[string]QueryCollection{"docs": {ValidateTypes: true, Fields: map[string]QueryField{"cost": {Path: []string{"cost"}, Type: "string"}}}}}
	_, err = remote.Execute(ctx, cut, badCatalog, QueryPlan{Collection: "docs", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "cost", Op: "not_null"}}}, QueryLimits{Rows: 10, Bytes: 1000})
	if !errors.Is(err, ErrQuerySchemaChanged) {
		t.Fatal("schema retry classification", err)
	}
	_, err = remote.Execute(ctx, cut, catalog, QueryPlan{Collection: "docs", Output: "left", Mode: "records"}, QueryLimits{Rows: 10, Bytes: 1})
	if !errors.Is(err, ErrQueryBudget) {
		t.Fatal("budget classification", err)
	}
	// A changed table identity, unlike an ordinary new head, must fail closed.
	load := reader.load
	reader.load = func(ctx context.Context, table string) (TableSnapshot, error) {
		s, e := load(ctx, table)
		s.TableUUID = "00000000-0000-0000-0000-000000000099"
		return s, e
	}
	_, err = remote.Execute(ctx, cut, catalog, QueryPlan{Collection: "docs", Output: "left", Mode: "count"}, QueryLimits{Rows: 10, Bytes: 1000})
	if !errors.Is(err, ErrQueryCut) {
		t.Fatal("changed identity accepted", err)
	}
	reader.load = load
	t.Run("signed-pages-replacement-restart", func(t *testing.T) {
		if _, e := reader.admission.control.ExecContext(ctx, recordCursorDDL); e != nil {
			t.Fatal(e)
		}
		for _, id := range []string{"r2", "é"} {
			proof := strings.ReplaceAll(profile, `"slice":"r1"`, `"slice":"`+id+`"`)
			query("INSERT INTO " + name + " VALUES ('tenant','docs'," + literal(id) + ",1,'page-op',false,to_utf8('{}'),lower(to_hex(sha256(to_utf8('{}')))),to_utf8(" + literal(proof) + "),false)")
		}
		pageCut, e := reader.Capture(ctx, "tenant", []string{"docs"}, nil)
		if e != nil {
			t.Fatal(e)
		}
		plan := QueryPlan{Collection: "docs", Output: "left", Mode: "records"}
		w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 2, Bytes: 100}}
		first, e := remote.ExecuteRecordPage(ctx, pageCut, catalog, plan, w)
		if e != nil || !first.PageComplete || !first.HasMore || first.NextAfterID != "r2" || first.Returned != 2 {
			t.Fatal(first, e)
		}
		api := &CollectionAPI{admission: reader.admission, reader: reader, executor: remote}
		scope := jsonprofile.Collection{TenantID: "tenant", CollectionID: "docs"}
		state, e := api.saveRecordCursor(ctx, scope, collectionapi.Query{Plan: plan, Limits: w.Limits}, catalog, collectionapi.Result{}, pageCut)
		if e != nil {
			t.Fatal(e)
		}
		token := state.token(first.NextAfterID)
		// Persisted cursor state, not an in-memory cut, reconstructs the old
		// snapshot after a new reader/API instance and replacement/deletion.
		query("DELETE FROM " + name + " WHERE record_id IN ('r2'," + literal("é") + ")")
		restarted, e := NewQueryReader(reader.admission, loadCurrent, QueryReaderOptions{ProtectCuts: true})
		if e != nil {
			t.Fatal(e)
		}
		defer restarted.Close()
		nextRemote, e := NewTrinoQueryReader(restarted, client)
		if e != nil {
			t.Fatal(e)
		}
		api = &CollectionAPI{admission: reader.admission, reader: restarted, executor: nextRemote}
		last, e := api.ContinueRecordPage(ctx, scope, token)
		if e != nil || last.HasMore || last.Returned != 1 || last.Records[0].ID != "é" || last.Records[0].Raw != "{}" {
			t.Fatal(last, e)
		}
		replay, e := api.ContinueRecordPage(ctx, scope, token)
		if e != nil || !reflect.DeepEqual(last, replay) {
			t.Fatal("replay", replay, e)
		}
		parts := strings.Split(token, ".")
		parts[2] = strings.Repeat("A", len(parts[2]))
		if _, e = api.ContinueRecordPage(ctx, scope, strings.Join(parts, ".")); !errors.Is(e, collectionapi.ErrInvalid) {
			t.Fatal("tampered token", e)
		}
		foreign := scope
		foreign.TenantID = "other"
		if _, e = api.ContinueRecordPage(ctx, foreign, token); !errors.Is(e, collectionapi.ErrCursorExpired) {
			t.Fatal("foreign tenant", e)
		}
		// A byte-limited page is a contiguous prefix, not an opportunity to
		// skip a large first record and return later small ones.
		w.Limits.Rows, w.Limits.Bytes = 10, len(first.Records[0].Raw)
		prefix, e := remote.ExecuteRecordPage(ctx, pageCut, catalog, plan, w)
		if e != nil || prefix.Returned != 1 || prefix.NextAfterID != "r1" {
			t.Fatal(prefix, e)
		}
		w.Limits.Bytes = 1
		if out, e := remote.ExecuteRecordPage(ctx, pageCut, catalog, plan, w); !errors.Is(e, ErrQueryBudget) || out.PageComplete {
			t.Fatal(out, e)
		}
		w.AfterID, w.Limits.Bytes = "é", 100
		if out, e := remote.ExecuteRecordPage(ctx, pageCut, catalog, plan, w); e != nil || !out.PageComplete || out.HasMore || out.Returned != 0 {
			t.Fatal(out, e)
		}
		if e = api.CloseRecordPage(ctx, scope, token); e != nil {
			t.Fatal(e)
		}
		if _, e = api.ContinueRecordPage(ctx, scope, token); !errors.Is(e, collectionapi.ErrCursorExpired) {
			t.Fatal("closed token", e)
		}
	})
	t.Run("registered-query-process-kill", func(t *testing.T) {
		use, e := reader.beginTrinoQuery(ctx, cut, remote.origin, hashString("native-crash"))
		if e != nil {
			t.Fatal(e)
		}
		statement := fmt.Sprintf("SELECT count(*) FROM %s FOR VERSION AS OF %d", name, cut.tables["docs"].SnapshotID)
		if e = use.begin(ctx, statement); e != nil {
			t.Fatal(e)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestTrinoQueryCrashChild$")
		cmd.Env = append(os.Environ(), "TRINO_QUERY_CRASH_CHILD=1", "TRINO_QUERY_CRASH_NAMESPACE="+reader.admission.namespace, "TRINO_QUERY_CRASH_ID="+use.id, "TRINO_QUERY_CRASH_PIN="+use.pin, "TRINO_QUERY_CRASH_BINDING="+use.binding, "TRINO_QUERY_CRASH_STATEMENT="+statement)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, e := cmd.StdoutPipe()
		if e != nil {
			t.Fatal(e)
		}
		if e = cmd.Start(); e != nil {
			t.Fatal(e)
		}
		waited := false
		defer func() {
			if !waited {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		}()
		ready := make(chan string, 1)
		go func() { line, _ := bufio.NewReader(stdout).ReadString('\n'); ready <- line }()
		select {
		case line := <-ready:
			if line != "registered\n" {
				t.Fatal("child did not register", line)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("child registration timeout")
		}
		if e = cmd.Process.Kill(); e != nil {
			t.Fatal(e)
		}
		_ = cmd.Wait()
		waited = true
		if n := trinoReadUses(t, reader); n != 1 {
			t.Fatal("process exit released remote hold", n)
		}
		// Replacement controller fences the registered-but-undispatched query.
		// Native cancellation needs a later final-query-info response.
		deadline := time.Now().Add(10 * time.Second)
		for {
			e = reader.admission.retireTrinoQuery(ctx, remote.origin, use.id, client.RetireRegistered)
			if e == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("native crash recovery", e)
			}
			time.Sleep(50 * time.Millisecond)
		}
		if n := trinoReadUses(t, reader); n != 0 {
			t.Fatal("recovery retained final query", n)
		}
	})
	if _, err = remote.Recover(ctx, 16); err != nil {
		t.Fatal(err)
	}
	if n := trinoReadUses(t, reader); n != 0 {
		t.Fatal("completed queries retained uses", n)
	}
	if err = reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if err = reader.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoQueryCrashChild(t *testing.T) {
	if os.Getenv("TRINO_QUERY_CRASH_CHILD") != "1" {
		t.Skip("private process-kill helper")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", os.Getenv("TRINO_SUMMARY_TEST_CONTROL"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := trino.NewQueuedClient(ctx, os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
	if err != nil {
		t.Fatal(err)
	}
	origin, _ := c.QueuedRegistrationOrigin()
	use := &trinoQueryUse{a: &Admission{control: db, namespace: os.Getenv("TRINO_QUERY_CRASH_NAMESPACE")}, id: os.Getenv("TRINO_QUERY_CRASH_ID"), pin: os.Getenv("TRINO_QUERY_CRASH_PIN"), binding: os.Getenv("TRINO_QUERY_CRASH_BINDING"), origin: origin}
	_, err = c.QueryRegistered(ctx, os.Getenv("TRINO_QUERY_CRASH_STATEMENT"), func(registration trino.QueryRegistration) error {
		if e := use.observe(ctx, registration); e != nil {
			return e
		}
		fmt.Println("registered")
		<-ctx.Done() // Parent SIGKILL occurs here, without deferred cancellation.
		return ctx.Err()
	})
	t.Fatal("child unexpectedly returned", err)
}
