package lakecontract

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Only this connection's returned clock values change. Database/VM time, SQL
// expiry predicates, other connections and all durable rows remain real.
type snapshotClock struct {
	mu                sync.Mutex
	historyOffsets    []time.Duration
	publicationOffset time.Duration
	observations      []time.Time
}
type snapshotClockConnector struct {
	driver.Connector
	clock *snapshotClock
}
type snapshotClockConn struct {
	driver.Conn
	clock *snapshotClock
}
type snapshotClockRows struct {
	driver.Rows
	clock       *snapshotClock
	publication bool
}

func (c snapshotClockConnector) Connect(ctx context.Context) (driver.Conn, error) {
	x, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return snapshotClockConn{x, c.clock}, nil
}
func (c snapshotClockConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
}
func (c snapshotClockConn) CheckNamedValue(v *driver.NamedValue) error {
	if x, ok := c.Conn.(driver.NamedValueChecker); ok {
		return x.CheckNamedValue(v)
	}
	return driver.ErrSkip
}
func (c snapshotClockConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}
func (c snapshotClockConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	r, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
	if err != nil {
		return nil, err
	}
	if q == "SELECT clock_timestamp()" || q == "SELECT clock_timestamp()+$1*interval '1 second'" {
		return &snapshotClockRows{r, c.clock, q != "SELECT clock_timestamp()"}, nil
	}
	return r, nil
}
func (r *snapshotClockRows) Next(dst []driver.Value) error {
	if err := r.Rows.Next(dst); err != nil {
		return err
	}
	r.clock.mu.Lock()
	defer r.clock.mu.Unlock()
	stamp, ok := dst[0].(time.Time)
	if !ok {
		return errors.New("unexpected store clock type")
	}
	offset := r.clock.publicationOffset
	if !r.publication {
		offset = 0
		if len(r.clock.historyOffsets) > 0 {
			offset = r.clock.historyOffsets[0]
			r.clock.historyOffsets = r.clock.historyOffsets[1:]
		}
	}
	stamp = stamp.Add(offset)
	dst[0] = stamp
	if r.publication {
		stamp = stamp.Add(-5 * time.Minute)
	}
	r.clock.observations = append(r.clock.observations, stamp)
	return nil
}

func TestLakeSnapshotDeadlineClockSteps(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, store, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	q := f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"})
	q.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	oracle := treeAnswer(t, h, q, 2, "", "a1", "a3")
	q.Limits.Rows = 1
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "assets"}
	newPorts := func(clock *snapshotClock) *lakerecords.CollectionAPI {
		t.Helper()
		cfg, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		faultDB := sql.OpenDB(snapshotClockConnector{stdlib.GetConnector(*cfg), clock})
		t.Cleanup(func() { faultDB.Close() })
		faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		repo, err := schemapg.New(faultDB, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := lakerecords.NewQueryReader(faultA, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reader.Close() })
		ports, err := lakerecords.NewCollectionAPI(faultA, reader, repo)
		if err != nil {
			t.Fatal(err)
		}
		return ports
	}
	clock := &snapshotClock{historyOffsets: []time.Duration{0, -30 * time.Second, 0, 0}, publicationOffset: -time.Minute}
	ports := newPorts(clock)
	out, err := ports.StartQuerySnapshot(ctx, c, q)
	if err != nil {
		t.Fatal("fresh snapshot rejected after backward clock step", err)
	}
	if out.Page == nil || out.Page.Snapshot == nil || !out.Page.HasMore || !reflect.DeepEqual(out.Page.Records, oracle.Records[:1]) {
		t.Fatal("first page changed", out)
	}
	ref := out.Page.Snapshot
	if len(clock.observations) != 5 {
		t.Fatal("missing clock observations", clock.observations)
	}
	for _, now := range clock.observations {
		if !ref.ExpiresAt.After(now) || ref.ExpiresAt.After(now.Add(5*time.Minute)) {
			t.Fatal("retention window exceeded", now, ref.ExpiresAt)
		}
	}
	// Parent, child and source protection all use the shortest deadline. Earlier
	// archived schemas may live longer, never shorter than the advertised session.
	var states, pins, schemas int
	err = db.QueryRowContext(ctx, `SELECT
	 (SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1 AND until_at=$2),
	 (SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1 AND until_at=$2),
	 (SELECT count(*) FROM json_schema.history WHERE namespace=$1 AND until_at >= $2)`, warehouse, ref.ExpiresAt).Scan(&states, &pins, &schemas)
	if err != nil || states != 2 || pins != 4 || schemas != 4 {
		t.Fatal("deadline ownership", states, pins, schemas, err)
	}
	meta, err := ports.ReadQuerySnapshot(ctx, c, ref.Token)
	if err != nil || !meta.Reference.ExpiresAt.Equal(ref.ExpiresAt) {
		t.Fatal("read renewed expiry", meta, err)
	}
	last, err := ports.ContinueRecordPage(ctx, c, out.Page.NextCursor)
	if err != nil || last.HasMore || !reflect.DeepEqual(last.Records, oracle.Records[1:]) || !last.ExpiresAt.Equal(ref.ExpiresAt) {
		t.Fatal("continuation after clock recovery", last, err)
	}
	// A real elapsed deadline still refuses. Forward time must not publish an
	// already-expired session, nor leave cursor state or extended source pins.
	forward := newPorts(&snapshotClock{publicationOffset: 10 * time.Minute})
	if result, e := forward.StartQuerySnapshot(ctx, c, q); !errors.Is(e, collectionapi.ErrCursorExpired) || result.Page != nil || result.Snapshot != nil {
		t.Fatal("elapsed publication deadline accepted", result, e)
	}
	var after int
	if e := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(&after); e != nil || after != 2 {
		t.Fatal("failed publication left cursor state", after, e)
	}
	repo, _ := schemapg.New(db, warehouse)
	if _, _, e := repo.RetainGeneration(ctx, c, q.Collections[0].Generation, time.Now().Add(-time.Minute)); !errors.Is(e, schemacatalog.ErrHistoryExpired) {
		t.Fatal("elapsed schema deadline accepted", e)
	}
	t.Log("backwards schema/publication clocks shorten retention; original bytes, shared pins, fixed continuation deadline and elapsed-deadline refusal pass")
}
