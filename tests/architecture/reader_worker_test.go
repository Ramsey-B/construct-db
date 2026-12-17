package architecture

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func dedicatedWorker(t *testing.T, ctx context.Context, f fixture) (authority.ReaderProcess, *sql.DB) {
	t.Helper()
	role := "reader_" + f.ns // Only server-generated lowercase identifiers.
	admin := postgres(t)
	for _, stmt := range []string{
		"CREATE ROLE " + role + " LOGIN PASSWORD 'local-reader-only' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION",
		"GRANT USAGE ON SCHEMA " + f.ns + "," + f.binding + " TO " + role,
		"GRANT SELECT ON " + f.ns + ".control," + f.ns + ".reader_gate," + f.ns + ".reader_registrations TO " + role,
		"GRANT SELECT ON ALL TABLES IN SCHEMA " + f.binding + " TO " + role,
		"ALTER DEFAULT PRIVILEGES IN SCHEMA " + f.binding + " GRANT SELECT ON TABLES TO " + role,
	} {
		if _, err := admin.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	dsn := "host=postgres port=5432 dbname=architecture user=" + role + " password=local-reader-only"
	reader, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close() })
	spec := authority.ReaderProcess{Path: "/usr/local/bin/json-reader", Env: []string{
		"PATH=/usr/local/bin:/usr/bin:/bin", "GOMAXPROCS=4",
		"GORACE=halt_on_error=1",
		"READER_EXTENSION_DIRECTORY=/root/.duckdb/extensions",
		// The guard must replace this stale/caller value at every launch.
		"JSON_STORAGE_READER_TOKEN=caller-must-not-control-this",
		"READER_PG_DSN=" + dsn, "READER_NAMESPACE=" + f.ns, "READER_BINDING=" + f.binding,
		"READER_DATA_PATH=s3://architecture-probe/" + f.binding + "/",
		"READER_S3_ENDPOINT=minio:9000", "READER_S3_TLS=false",
		"READER_S3_KEY=architecture-reader", "READER_S3_SECRET=local-reader-only",
	}}
	return spec, reader
}

func TestAuthorityReaderGuardDedicatedWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	if err := authority.InitializeReaderGuard(ctx, f.s, 4); err != nil {
		t.Fatal(err)
	}
	spec, readPG := dedicatedWorker(t, ctx, f)
	ids := []string{}
	for _, tenant := range []string{"a", "b"} {
		inputs := []records.Input{put("r", rawValue)}
		for i := 0; i < 32; i++ {
			id := fmt.Sprintf("item-%02d", i)
			if tenant == "a" {
				ids = append(ids, id)
			}
			n := exactValue
			if tenant == "b" {
				n = "0.123456789123456782"
			}
			inputs = append(inputs, put(id, `{"values":[null,{"n":`+n+`}]}`))
		}
		mustWrite(t, ctx, f.s, tenant, inputs, false, "seed")
		drain(t, ctx, p, tenant)
	}
	g1, err := authority.OpenReaderGuard(ctx, f.s, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	// A second independent Store/guard shares the persisted domain capacity.
	s2, err := authority.Open(ctx, postgres(t), f.ns, f.binding, authority.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	g2, err := authority.OpenReaderGuard(ctx, s2, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	c1, err := authority.NewReaderClient(g1, spec, 4)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := authority.NewReaderClient(g2, spec, 4)
	if err != nil {
		t.Fatal(err)
	}
	query := authority.ReaderQuery{Scopes: []authority.ReaderQueryScope{{Alias: "items", IDs: ids}}, Operations: []authority.ReaderQueryOperation{{Kind: "numeric_matches", Scope: "items", FieldPath: `$["values"][*]["n"]`, Operator: "eq", Number: exactValue}}}
	want := []authority.NumericMatch{}
	for _, id := range ids {
		want = append(want, authority.NumericMatch{ID: id, Revision: 1, Ordinals: []int{1}})
	}
	checkResult := func(tenant string, r authority.ReaderQueryResult, err error) error {
		if err != nil {
			return err
		}
		if len(r.Scopes) != 1 || !r.Scopes[0].Complete || len(r.Scopes[0].MissingIDs) != 0 || len(r.Operations) != 1 {
			return errors.New("missing scope evidence")
		}
		if tenant == "a" && !reflect.DeepEqual(r.Operations[0].Matches, want) {
			return errors.New("exact numeric/array result changed")
		}
		if tenant == "b" && len(r.Operations[0].Matches) != 0 {
			return errors.New("cross-tenant result")
		}
		return nil
	}
	// Positive read first: subsequent permission failures cannot be attributed to
	// invalid credentials or missing read access.
	result, err := c1.Query(ctx, "a", query)
	if err = checkResult("a", result, err); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"UPDATE " + f.ns + ".reader_registrations SET tenant=tenant WHERE false",
		"UPDATE " + f.binding + ".ducklake_snapshot SET snapshot_id=snapshot_id WHERE false",
		"SELECT * FROM " + f.ns + ".heads LIMIT 1",
	} {
		if _, err = readPG.ExecContext(ctx, stmt); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Fatal("reader PostgreSQL privilege boundary failed", err)
		}
	}
	// Object policy must reject writes, independently of DuckLake READ_ONLY.
	objectDB, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer objectDB.Close()
	runSQL(t, ctx, objectDB, "LOAD httpfs")
	runSQL(t, ctx, objectDB, "CREATE SECRET (TYPE s3, KEY_ID 'architecture-reader', SECRET 'local-reader-only', ENDPOINT 'minio:9000', REGION 'us-east-1', URL_STYLE 'path', USE_SSL false)")
	_, err = objectDB.ExecContext(ctx, "COPY (SELECT 1 AS n) TO "+quote("s3://architecture-probe/"+f.binding+"/forbidden.parquet")+" (FORMAT PARQUET)")
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatal("reader object write was not denied", err)
	}
	// Even with valid credentials and a valid request, direct launch without a
	// committed registration cannot open/query the lake.
	body, _ := json.Marshal(map[string]any{"version": 1, "tenant": "a", "binding": f.binding, "query": query})
	for _, token := range []string{"", strings.Repeat("0", 64)} {
		cmd := exec.CommandContext(ctx, spec.Path)
		cmd.Env = append(append([]string{}, spec.Env...), "JSON_STORAGE_READER_TOKEN="+token)
		cmd.Stdin = bytes.NewReader(body)
		var stdout bytes.Buffer
		cmd.Stdout = &stdout
		if err = cmd.Run(); err == nil || stdout.Len() != 0 {
			t.Fatal("unguarded dedicated worker answered", err)
		}
	}
	// Hold all four durable registrations with real readers. A separate client
	// must reject immediately, not launch a fifth worker or fall back in-process.
	stops := []context.CancelFunc{}
	done := make(chan error, 4)
	for i := 0; i < 4; i++ {
		work, stop := context.WithCancel(ctx)
		stops = append(stops, stop)
		defer stop()
		ready := filepath.Join(t.TempDir(), "ready")
		hold := guardSpec(t, f.binding, ready, "reader", f.ns)
		go func() { done <- g1.RunProcess(work, "a", hold) }()
		guardReady(t, ctx, ready)
	}
	if r, err := c2.Query(ctx, "b", query); !errors.Is(err, authority.ErrCapacity) || !reflect.DeepEqual(r, authority.ReaderQueryResult{}) {
		t.Fatal("cross-coordinator capacity bypass", r, err)
	}
	for _, stop := range stops {
		stop()
	}
	for range stops {
		if err = <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	admin := postgres(t)
	type waveResult struct {
		Workers                     int     `json:"workers"`
		PeakRegistered              int     `json:"peak_registered"`
		Queries                     int     `json:"queries"`
		PublicationsWhileRegistered int     `json:"publications_while_registered"`
		ElapsedMS                   int64   `json:"elapsed_ms"`
		RequestMS                   []int64 `json:"request_ms"`
	}
	measurements := []waveResult{}
	for _, width := range []int{1, 2, 4} {
		start := time.Now()
		m := waveResult{Workers: width, Queries: width}
		type answer struct {
			tenant string
			r      authority.ReaderQueryResult
			err    error
			ms     int64
		}
		answers := make(chan answer, width)
		barrier := make(chan struct{})
		for i := 0; i < width; i++ {
			i := i
			go func() {
				<-barrier
				client, tenant := c1, "a"
				if i%2 == 1 {
					client, tenant = c2, "b"
				}
				began := time.Now()
				r, err := client.Query(ctx, tenant, query)
				answers <- answer{tenant, r, err, time.Since(began).Milliseconds()}
			}()
		}
		close(barrier)
		ticker := time.NewTicker(10 * time.Millisecond)
		for completed := 0; completed < width; {
			select {
			case a := <-answers:
				if err = checkResult(a.tenant, a.r, a.err); err != nil {
					ticker.Stop()
					t.Fatal(err)
				}
				m.RequestMS = append(m.RequestMS, a.ms)
				completed++
			case <-ticker.C:
				var count int
				if err = admin.QueryRowContext(ctx, "SELECT count(*) FROM "+f.ns+".reader_registrations").Scan(&count); err != nil {
					ticker.Stop()
					t.Fatal(err)
				}
				m.PeakRegistered = max(m.PeakRegistered, count)
				if count > 4 {
					ticker.Stop()
					t.Fatal("durable capacity exceeded", count)
				}
				if count > 0 && m.PublicationsWhileRegistered == 0 {
					mustWrite(t, ctx, f.s, "a", []records.Input{put("unselected", fmt.Sprint(width))}, false, fmt.Sprintf("wave-%d", width))
					drain(t, ctx, p, "a")
					m.PublicationsWhileRegistered++
				}
			case <-ctx.Done():
				ticker.Stop()
				t.Fatal(ctx.Err())
			}
		}
		ticker.Stop()
		m.ElapsedMS = time.Since(start).Milliseconds()
		sort.Slice(m.RequestMS, func(i, j int) bool { return m.RequestMS[i] < m.RequestMS[j] })
		if m.PeakRegistered < width || m.PublicationsWhileRegistered != 1 {
			t.Fatal("wave did not exercise requested overlap", m)
		}
		measurements = append(measurements, m)
	}
	d, err := g2.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	status, err := g2.DrainStatus(ctx, d)
	if err != nil || !status.Quiescent {
		t.Fatal("registrations leaked", status, err)
	}
	if _, err = c1.Query(ctx, "a", query); !errors.Is(err, authority.ErrReaderAdmissionClosed) {
		t.Fatal("client bypassed drain", err)
	}
	if err = g2.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(measurements)
	t.Logf("DEDICATED_READER_RESULT registered_startup=true readonly_postgres=true readonly_objects=true cross_coordinator_capacity=true waves=%s; tiny local fixture, not fleet capacity", encoded)
}
