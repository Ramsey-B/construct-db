package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/ingest"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/sourcesim"
)

func TestIngestSubmitCeilingMatchesAdmission(t *testing.T) {
	if ingest.MaxSubmitRecords != MaxBatchRecords || ingest.MaxSubmitBytes != MaxBatchInputBytes {
		t.Fatalf("ingest ceiling %d/%d, admission %d/%d", ingest.MaxSubmitRecords, ingest.MaxSubmitBytes, MaxBatchRecords, MaxBatchInputBytes)
	}
}

func TestIngestAdmissionAcceptsSimulatorPage(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable admission control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("ingest%d", time.Now().UnixNano())
	store := &Store{limits: jsonprofile.DefaultLimits()}
	admission, err := NewAdmission(db, store, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_admission.receipts WHERE namespace=$1`,
			`DELETE FROM lake_admission.heads WHERE namespace=$1`,
			`DELETE FROM lake_admission.collections WHERE namespace=$1`,
			`DELETE FROM lake_admission.policy WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})

	world, err := sourcesim.New(sourcesim.Scenario{Seed: 3, People: 12, Devices: 16, Token: "sim"})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(world.Handler())
	t.Cleanup(server.Close)
	oracle := map[string]struct{}{}
	target := world.Counts()["managedDevices"]
	for i := int64(0); int64(len(oracle)) < target; i++ {
		item, ok := world.Record("managedDevices", i)
		if !ok {
			if i > world.Scenario.Devices*2+64 {
				t.Fatalf("oracle scan found %d of %d", len(oracle), target)
			}
			continue
		}
		raw, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &doc) != nil || doc.ID == "" {
			t.Fatalf("record %d has no id", i)
		}
		oracle[doc.ID] = struct{}{}
	}
	cfg, _ := json.Marshal(map[string]any{
		"base_url": server.URL, "path": "/v1.0/deviceManagement/managedDevices", "page_size": 2,
	})
	spec := ingest.Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "managedDevices", IDField: "id"}
	issued := &countingRecords{Records: IngestRecords(admission)}
	tokens := &mapTokens{}
	checkpoints := &stopOnce{}
	first, err := ingest.Apply(ctx, ingest.OData{}, ingest.ReadRequest{
		Config: cfg, Handle: ingest.Handle{Authorization: "Bearer sim"}, Partition: "managedDevices",
	}, spec, issued, tokens, checkpoints, nil)
	if err == nil || first.FullListing || checkpoints.saved {
		t.Fatalf("first page should stop before its checkpoint: %+v %v", first, err)
	}
	partial := receiptIDs(t, ctx, db, namespace)
	if len(partial) != 2 {
		t.Fatalf("durable page has %d receipts", len(partial))
	}

	done, err := ingest.Apply(ctx, ingest.OData{}, ingest.ReadRequest{
		Config: cfg, Handle: ingest.Handle{Authorization: "Bearer sim"}, Partition: "managedDevices",
	}, spec, issued, tokens, checkpoints, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !done.FullListing || done.SourceTotal == nil || *done.SourceTotal != int64(len(oracle)) {
		t.Fatalf("complete %+v oracle %d", done, len(oracle))
	}
	if issued.issues != len(oracle) {
		t.Fatalf("issued %d tokens for %d records", issued.issues, len(oracle))
	}
	got := receiptIDs(t, ctx, db, namespace)
	if len(got) != len(oracle) {
		t.Fatalf("receipts %d oracle %d", len(got), len(oracle))
	}
	for id := range partial {
		if _, ok := got[id]; !ok {
			t.Fatalf("retry replaced receipt %s", id)
		}
	}
	for id := range got {
		if _, ok := oracle[id]; !ok {
			t.Fatalf("unexpected receipt %s", id)
		}
	}
	replay, err := ingest.Apply(ctx, ingest.OData{}, ingest.ReadRequest{
		Config: cfg, Handle: ingest.Handle{Authorization: "Bearer sim"}, Partition: "managedDevices", State: `{"next":""}`,
	}, spec, issued, tokens, nil, nil)
	if err != nil || !replay.FullListing || issued.issues != len(oracle) {
		t.Fatalf("replay %+v issues %d err %v", replay, issued.issues, err)
	}
	if again := receiptIDs(t, ctx, db, namespace); len(again) != len(oracle) {
		t.Fatalf("replay receipts %d", len(again))
	}

	key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: spec.TenantID, CollectionID: spec.CollectionID}, RecordID: "not-issued"}
	_, err = admission.Submit(ctx, []Write{{Key: key, OperationID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Raw: []byte(`{"id":"not-issued"}`)}})
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("unsigned operation: %v", err)
	}
}

func TestIngestRestartReusesDurableTokens(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable admission control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("ingestp%d", time.Now().UnixNano())
	spec := ingest.Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "manageddevices"}
	store := &Store{limits: jsonprofile.DefaultLimits()}
	admission, err := NewAdmission(db, store, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	progress, err := ingest.NewProgress(db, namespace, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = progress.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_ingest.tokens WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_admission.receipts WHERE namespace=$1`,
			`DELETE FROM lake_admission.heads WHERE namespace=$1`,
			`DELETE FROM lake_admission.collections WHERE namespace=$1`,
			`DELETE FROM lake_admission.policy WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})

	world, err := sourcesim.New(sourcesim.Scenario{Seed: 3, People: 12, Devices: 16, Token: "sim"})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(world.Handler())
	t.Cleanup(server.Close)
	oracle := managedOracle(t, world)
	cfg, _ := json.Marshal(map[string]any{
		"base_url": server.URL, "path": "/v1.0/deviceManagement/managedDevices", "page_size": 2,
	})
	request := ingest.ReadRequest{Config: cfg, Handle: ingest.Handle{Authorization: "Bearer sim"}, Partition: "managedDevices"}
	gate := &submitGate{Records: IngestRecords(admission)}
	if _, err = ingest.Apply(ctx, ingest.OData{}, request, spec, gate, progress.Operations(), progress.Cursor(), nil); err == nil {
		t.Fatal("submit failure was ignored")
	}
	if n := rowCount(t, ctx, db, `SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1`, namespace); n != 0 {
		t.Fatalf("failed submit left %d receipts", n)
	}
	if n := rowCount(t, ctx, db, `SELECT count(*) FROM lake_ingest.tokens WHERE namespace=$1`, namespace); n != 2 {
		t.Fatalf("tokens stored before submit: %d", n)
	}
	if n := rowCount(t, ctx, db, `SELECT count(*) FROM lake_ingest.checkpoints WHERE namespace=$1`, namespace); n != 0 {
		t.Fatalf("checkpoint stored before acceptance: %d", n)
	}

	resumed := reopenIngest(t, ctx, dsn, namespace, spec)
	page, err := ingest.Apply(ctx, ingest.OData{}, ingest.ReadRequest{
		Config: cfg, Handle: request.Handle, Partition: request.Partition, MaxPages: 1,
	}, spec, resumed.issued, resumed.progress.Operations(), resumed.progress.Cursor(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if page.FullListing || resumed.issued.issues != 0 || len(receiptIDs(t, ctx, resumed.db, namespace)) != 2 {
		t.Fatalf("resumed page %+v issued %d", page, resumed.issued.issues)
	}
	if !sameOperations(t, ctx, resumed.db, namespace) {
		t.Fatal("receipt token does not match the stored token")
	}

	finished := reopenIngest(t, ctx, dsn, namespace, spec)
	done, err := ingest.Apply(ctx, ingest.OData{}, request, spec, finished.issued, finished.progress.Operations(), finished.progress.Cursor(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !done.FullListing || finished.issued.issues != len(oracle)-2 || len(receiptIDs(t, ctx, finished.db, namespace)) != len(oracle) {
		t.Fatalf("finish %+v issued %d oracle %d", done, finished.issued.issues, len(oracle))
	}
	var cursor string
	if err = finished.db.QueryRowContext(ctx, `SELECT state FROM lake_ingest.checkpoints WHERE namespace=$1`, namespace).Scan(&cursor); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(cursor, "Bearer") || strings.Contains(cursor, "sim") {
		t.Fatalf("checkpoint kept a credential: %s", cursor)
	}

	replayed := reopenIngest(t, ctx, dsn, namespace, spec)
	replay, err := ingest.Apply(ctx, ingest.OData{}, request, spec, replayed.issued, replayed.progress.Operations(), replayed.progress.Cursor(), nil)
	if err != nil || !replay.FullListing || replayed.issued.issues != 0 {
		t.Fatalf("replay %+v issued %d err %v", replay, replayed.issued.issues, err)
	}
	if len(receiptIDs(t, ctx, replayed.db, namespace)) != len(oracle) || !sameOperations(t, ctx, replayed.db, namespace) {
		t.Fatal("replay changed the admitted operations")
	}
}

type reopened struct {
	db       *sql.DB
	progress *ingest.Progress
	issued   *countingRecords
}

func reopenIngest(t *testing.T, ctx context.Context, dsn, namespace string, spec ingest.Spec) reopened {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	store := &Store{limits: jsonprofile.DefaultLimits()}
	admission, err := NewAdmission(db, store, namespace)
	if err != nil {
		t.Fatal(err)
	}
	progress, err := ingest.NewProgress(db, namespace, spec)
	if err != nil {
		t.Fatal(err)
	}
	return reopened{db: db, progress: progress, issued: &countingRecords{Records: IngestRecords(admission)}}
}

type submitGate struct {
	ingest.Records
	failed bool
}

func (g *submitGate) Submit(ctx context.Context, batch []ingest.RecordWrite) error {
	if !g.failed {
		g.failed = true
		return errors.New("submit failed before acknowledgement")
	}
	return g.Records.Submit(ctx, batch)
}

func managedOracle(t *testing.T, world *sourcesim.World) map[string]struct{} {
	t.Helper()
	target := world.Counts()["managedDevices"]
	out := map[string]struct{}{}
	for i := int64(0); int64(len(out)) < target; i++ {
		item, ok := world.Record("managedDevices", i)
		if !ok {
			if i > world.Scenario.Devices*2+64 {
				t.Fatalf("oracle scan found %d of %d", len(out), target)
			}
			continue
		}
		raw, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &doc) != nil || doc.ID == "" {
			t.Fatalf("record %d has no id", i)
		}
		out[doc.ID] = struct{}{}
	}
	return out
}

func rowCount(t *testing.T, ctx context.Context, db *sql.DB, query, namespace string) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, query, namespace).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func sameOperations(t *testing.T, ctx context.Context, db *sql.DB, namespace string) bool {
	t.Helper()
	tokens := operationMap(t, ctx, db, `SELECT record_id, operation_id FROM lake_ingest.tokens WHERE namespace=$1`, namespace)
	receipts := operationMap(t, ctx, db, `SELECT h.record_id, r.operation_id FROM lake_admission.receipts r
JOIN lake_admission.heads h USING (namespace, scope, record_hash) WHERE r.namespace=$1`, namespace)
	if len(tokens) != len(receipts) {
		return false
	}
	for id, op := range receipts {
		if tokens[id] != op {
			return false
		}
	}
	return true
}

func operationMap(t *testing.T, ctx context.Context, db *sql.DB, query, namespace string) map[string]string {
	t.Helper()
	rows, err := db.QueryContext(ctx, query, namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, op string
		if err = rows.Scan(&id, &op); err != nil {
			t.Fatal(err)
		}
		out[id] = op
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func receiptIDs(t *testing.T, ctx context.Context, db *sql.DB, namespace string) map[string]struct{} {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT record_id, operation_id FROM lake_admission.receipts r
JOIN lake_admission.heads h USING (namespace, scope, record_hash)
WHERE r.namespace=$1`, namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]struct{}{}
	for rows.Next() {
		var id, op string
		if err = rows.Scan(&id, &op); err != nil {
			t.Fatal(err)
		}
		if len(op) < 4 || op[:4] != "lq1." {
			t.Fatalf("receipt %s operation %q", id, op)
		}
		out[id] = struct{}{}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

type countingRecords struct {
	ingest.Records
	issues int
}

func (c *countingRecords) Issue(ctx context.Context, key jsonprofile.RecordKey) (string, error) {
	c.issues++
	return c.Records.Issue(ctx, key)
}

type mapTokens struct {
	m map[ingest.TokenKey]string
}

func (m *mapTokens) Get(_ context.Context, key ingest.TokenKey) (string, bool, error) {
	op, ok := m.m[key]
	return op, ok, nil
}

func (m *mapTokens) Put(_ context.Context, key ingest.TokenKey, operationID string) error {
	if m.m == nil {
		m.m = map[ingest.TokenKey]string{}
	}
	if previous, ok := m.m[key]; ok && previous != operationID {
		return errors.New("token changed")
	}
	m.m[key] = operationID
	return nil
}

type stopOnce struct {
	state  string
	saved  bool
	failed bool
}

func (s *stopOnce) Get(context.Context, string) (string, bool, error) {
	return s.state, s.saved, nil
}

func (s *stopOnce) Put(_ context.Context, _, state string) error {
	if !s.failed {
		s.failed = true
		return errors.New("checkpoint store unavailable")
	}
	s.state = state
	s.saved = true
	return nil
}

func TestRunConnectionDecryptsOnlyForTheRead(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable admission control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("ingestk%d", time.Now().UnixNano())
	secret := []byte("simulator-secret-value")
	master := bytes.Repeat([]byte{9}, 32)
	store := &Store{limits: jsonprofile.DefaultLimits()}
	admission, err := NewAdmission(db, store, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	directory, err := ingest.NewDirectory(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = directory.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_ingest.tokens WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_ingest.secrets WHERE namespace=$1`,
			`DELETE FROM lake_ingest.tenant_keys WHERE namespace=$1`,
			`DELETE FROM lake_ingest.connections WHERE namespace=$1`,
			`DELETE FROM lake_admission.receipts WHERE namespace=$1`,
			`DELETE FROM lake_admission.heads WHERE namespace=$1`,
			`DELETE FROM lake_admission.collections WHERE namespace=$1`,
			`DELETE FROM lake_admission.policy WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})

	world, err := sourcesim.New(sourcesim.Scenario{Seed: 3, People: 12, Devices: 16, Token: string(secret)})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(world.Handler())
	t.Cleanup(server.Close)
	oracle := managedOracle(t, world)
	conn := ingest.Connection{
		ID: "intune", TenantID: "contoso", IntegrationID: "intune", CollectionID: "managedDevices",
		BaseURL: server.URL, Path: "/v1.0/deviceManagement/managedDevices", PageSize: 2, IDField: "id", AllowPrivate: true,
	}
	if err = directory.PutConnection(ctx, conn); err != nil {
		t.Fatal(err)
	}
	if err = directory.PutSecret(ctx, conn.TenantID, conn.ID, master, secret); err != nil {
		t.Fatal(err)
	}
	var nonce, boxed []byte
	if err = db.QueryRowContext(ctx, `SELECT nonce, ciphertext FROM lake_ingest.secrets WHERE namespace=$1`, namespace).Scan(&nonce, &boxed); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(nonce, secret) || bytes.Contains(boxed, secret) {
		t.Fatal("stored secret contains the plaintext")
	}
	info, err := directory.SecretInfo(ctx, conn.TenantID, conn.ID)
	if err != nil || info.Last4 != "alue" {
		t.Fatalf("secret info %+v %v", info, err)
	}
	if _, err = directory.OpenSecret(ctx, conn.TenantID, conn.ID, bytes.Repeat([]byte{3}, 32)); err == nil {
		t.Fatal("opened with the wrong master key")
	}

	done, err := RunConnection(ctx, db, admission, master, namespace, conn.TenantID, conn.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !done.FullListing || done.SourceTotal == nil || *done.SourceTotal != int64(len(oracle)) || len(receiptIDs(t, ctx, db, namespace)) != len(oracle) {
		t.Fatalf("run %+v oracle %d", done, len(oracle))
	}
	var cursor string
	if err = db.QueryRowContext(ctx, `SELECT state FROM lake_ingest.checkpoints WHERE namespace=$1`, namespace).Scan(&cursor); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(cursor, string(secret)) || strings.Contains(cursor, "Bearer") {
		t.Fatal("checkpoint kept the secret")
	}
	replay, err := RunConnection(ctx, db, admission, master, namespace, conn.TenantID, conn.ID, nil)
	if err != nil || !replay.FullListing || len(receiptIDs(t, ctx, db, namespace)) != len(oracle) {
		t.Fatalf("replay %+v err %v", replay, err)
	}
}

func TestRunNextWaitsAfterTheRun(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable admission control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("queuek%d", time.Now().UnixNano())
	secret := []byte("simulator-secret-value")
	master := bytes.Repeat([]byte{9}, 32)
	store := &Store{limits: jsonprofile.DefaultLimits()}
	admission, err := NewAdmission(db, store, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	directory, err := ingest.NewDirectory(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = directory.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_ingest.learned WHERE namespace=$1`,
			`DELETE FROM lake_ingest.budgets WHERE namespace=$1`,
			`DELETE FROM lake_ingest.pauses WHERE namespace=$1`,
			`DELETE FROM lake_ingest.queue WHERE namespace=$1`,
			`DELETE FROM lake_ingest.tokens WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_ingest.listings WHERE namespace=$1`,
			`DELETE FROM lake_ingest.seen WHERE namespace=$1`,
			`DELETE FROM lake_ingest.owned WHERE namespace=$1`,
			`DELETE FROM lake_ingest.incidents WHERE namespace=$1`,
			`DELETE FROM lake_ingest.secrets WHERE namespace=$1`,
			`DELETE FROM lake_ingest.tenant_keys WHERE namespace=$1`,
			`DELETE FROM lake_ingest.connections WHERE namespace=$1`,
			`DELETE FROM lake_admission.receipts WHERE namespace=$1`,
			`DELETE FROM lake_admission.heads WHERE namespace=$1`,
			`DELETE FROM lake_admission.collections WHERE namespace=$1`,
			`DELETE FROM lake_admission.policy WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})
	world, err := sourcesim.New(sourcesim.Scenario{Seed: 3, People: 6, Devices: 8, Token: string(secret)})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(world.Handler())
	t.Cleanup(server.Close)
	conn := ingest.Connection{
		ID: "intune", TenantID: "contoso", IntegrationID: "intune", CollectionID: "managedDevices",
		BaseURL: server.URL, Path: "/v1.0/deviceManagement/managedDevices", PageSize: 4, IDField: "id", AllowPrivate: true,
	}
	if err = directory.PutConnection(ctx, conn); err != nil {
		t.Fatal(err)
	}
	if err = directory.PutSecret(ctx, conn.TenantID, conn.ID, master, secret); err != nil {
		t.Fatal(err)
	}
	queue, err := ingest.NewQueue(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = queue.Put(ctx, ingest.Job{Tenant: conn.TenantID, ConnectionID: conn.ID, Wait: time.Hour, Lease: time.Minute}); err != nil {
		t.Fatal(err)
	}
	done, ran, err := RunNext(ctx, db, admission, master, namespace, nil)
	if err != nil || !ran || !done.FullListing || len(receiptIDs(t, ctx, db, namespace)) != len(managedOracle(t, world)) {
		t.Fatalf("ran %v result %+v err %v", ran, done, err)
	}
	if _, ran, err = RunNext(ctx, db, admission, master, namespace, nil); err != nil || ran {
		t.Fatalf("second run %v %v", ran, err)
	}
}
