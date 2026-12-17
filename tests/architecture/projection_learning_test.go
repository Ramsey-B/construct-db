package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func learningFixture(t *testing.T, ctx context.Context) (fixture, *authority.ProjectionLearning, authority.LearningConfig) {
	t.Helper()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	if err := authority.InitializeProjectionLearning(ctx, f.s); err != nil {
		t.Fatal(err)
	}
	if err := authority.InitializeLakeProjections(ctx, f.lake, f.binding); err != nil {
		t.Fatal(err)
	}
	c := authority.DefaultLearningConfig()
	c.MinAge = 20 * time.Millisecond
	c.Cooldown = 100 * time.Millisecond
	c.IdleTTL = 30 * time.Second
	c.TelemetryTimeout = time.Second
	l, err := authority.OpenProjectionLearning(ctx, f.s, c)
	if err != nil {
		t.Fatal(err)
	}
	return f, l, c
}

func learningWorker(t *testing.T, ctx context.Context, f fixture, l *authority.ProjectionLearning, hook func(string)) *authority.Supervisor {
	t.Helper()
	p := &authority.Publisher{Store: f.s, Lake: openLake(t, ctx, f.binding, false), Observe: hook}
	c := authority.DefaultSupervisorConfig()
	c.PollInterval = 10 * time.Millisecond
	c.PageSize = 1
	w, err := authority.NewLearningSupervisor(ctx, p, c, l)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func promotionData(t *testing.T) ([]records.Input, []string, []authority.NumericMatch) {
	t.Helper()
	in := []records.Input{}
	ids := []string{}
	want := []authority.NumericMatch{}
	for i := 0; i < 8; i++ {
		id := fmt.Sprint(i)
		ids = append(ids, id)
		in = append(in, put(id, fmt.Sprintf(`{"measurements":[null,{"value":0.123456789123456781},{"value":0.123456789123456782}],"pad":%q}`, strings.Repeat("x", 1024))))
		want = append(want, authority.NumericMatch{ID: id, Revision: 1, Ordinals: []int{1}})
	}
	return in, ids, want
}

func learningQuery(t *testing.T, ctx context.Context, db *sql.DB, l *authority.ProjectionLearning, tenant string, ids []string, want []authority.NumericMatch) authority.QueryUsage {
	t.Helper()
	q, err := authority.OpenLearningQuerySession(ctx, db, tenant, authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	e, err := q.Inspect(ids)
	if err != nil {
		t.Fatal(err)
	}
	field := evidenceField(t, e, `$["measurements"][*]["value"]`)
	for i := 0; i < 2; i++ {
		got, err := q.NumericMatches(e.ID, field, "eq", "0.123456789123456781")
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("numeric oracle: got=%v want=%v err=%v", got, want, err)
		}
	}
	if q.Usage().TelemetryFailures != 0 {
		t.Fatal("lost test telemetry", q.Usage())
	}
	return q.Usage()
}

func awaitLearning(t *testing.T, ctx context.Context, check func() (bool, error)) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		ok, err := check()
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("learning condition timeout", ctx.Err())
		case <-ticker.C:
		}
	}
}

func manifestCount(ctx context.Context, db *sql.DB, tenant string) (int, error) {
	var n int
	err := db.QueryRowContext(ctx, "SELECT count(*) FROM lake.projection_manifests WHERE tenant=?", tenant).Scan(&n)
	return n, err
}

func TestAuthorityDurableProjectionLearning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f, l, c := learningFixture(t, ctx)
	p := publisher(t, ctx, f)
	in, ids, want := promotionData(t)
	for _, tenant := range []string{"a", "b"} {
		mustWrite(t, ctx, f.s, tenant, in, false, "seed")
		drain(t, ctx, p, tenant)
	}
	reader := openLake(t, ctx, f.binding, false)
	var cold authority.QueryUsage
	for i := 0; i < c.MinUses; i++ {
		cold = learningQuery(t, ctx, reader, l, "a", ids, want)
		if cold.DurableProjectionHits != 0 {
			t.Fatal("promotion ran before worker")
		}
	}
	pg := postgres(t)
	var uses int
	var descriptor []byte
	if err := pg.QueryRowContext(ctx, "SELECT uses,descriptor FROM "+f.ns+".projection_workload WHERE tenant='a'").Scan(&uses, &descriptor); err != nil || uses != c.MinUses {
		t.Fatal("repeated filters counted as independent queries", uses, err)
	}
	if strings.Contains(string(descriptor), "0.123456789") {
		t.Fatal("query literal retained in demand")
	}
	// Reopen both authority and learning configuration: demand is durable.
	var err error
	f.s, err = authority.Open(ctx, pg, f.ns, f.binding, authority.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	l, err = authority.OpenProjectionLearning(ctx, f.s, c)
	if err != nil {
		t.Fatal(err)
	}
	w := learningWorker(t, ctx, f, l, nil)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, w)
	awaitLearning(t, ctx, func() (bool, error) { n, e := manifestCount(ctx, f.lake, "a"); return n == 1, e })
	hot := learningQuery(t, ctx, reader, l, "a", ids, want)
	if hot.DurableProjectionHits != 1 || hot.WorkBytes >= cold.WorkBytes {
		t.Fatal("durable route did not avoid raw projection work", cold, hot)
	}
	other := learningQuery(t, ctx, reader, l, "b", ids, want)
	if other.DurableProjectionHits != 0 {
		t.Fatal("cross-tenant cache hit")
	}
	// Pin a transaction BEFORE replacement, then use its durable projection AFTER.
	pinned, err := authority.OpenLearningQuerySession(ctx, openLake(t, ctx, f.binding, false), "a", authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	old, err := pinned.Inspect(ids)
	if err != nil {
		t.Fatal(err)
	}
	replacement := in[0]
	replacement.Data = json.RawMessage(fmt.Sprintf(`{"measurements":[{"value":7}],"pad":%q}`, strings.Repeat("y", 1024)))
	r := mustWrite(t, ctx, f.s, "a", []records.Input{replacement}, false, "replace")
	if _, err = f.s.WaitPublished(ctx, "a", r.Token); err != nil {
		t.Fatal(err)
	}
	currentWant := want[1:]
	stale := learningQuery(t, ctx, reader, l, "a", ids, currentWant)
	if stale.DurableProjectionHits != 0 {
		t.Fatal("stale revision consumed cached values")
	}
	got, err := pinned.NumericMatches(old.ID, evidenceField(t, old, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want) || pinned.Usage().DurableProjectionHits != 1 {
		t.Fatal("pinned cache changed", got, err)
	}
	pinned.Close()
	var observedSequence int64
	if err := pg.QueryRowContext(ctx, "SELECT observed_sequence FROM "+f.ns+".projection_workload WHERE tenant='a'").Scan(&observedSequence); err != nil || observedSequence != r.Token {
		t.Fatal("old snapshot overwrote current demand", observedSequence, err)
	}
	for i := 1; i < c.MinUses; i++ {
		learningQuery(t, ctx, reader, l, "a", ids, currentWant)
	}
	awaitLearning(t, ctx, func() (bool, error) {
		var revision int64
		e := f.lake.QueryRowContext(ctx, "SELECT coalesce(max(revision),0) FROM lake.projection_records WHERE record_id='0'").Scan(&revision)
		return revision == 2, e
	})
	if got := learningQuery(t, ctx, reader, l, "a", ids, currentWant); got.DurableProjectionHits != 1 {
		t.Fatal("replacement not automatically promoted", got)
	}
	r = mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "1"}}, true, "delete")
	if _, err = f.s.WaitPublished(ctx, "a", r.Token); err != nil {
		t.Fatal(err)
	}
	q, err := authority.OpenLearningQuerySession(ctx, reader, "a", authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	e, err := q.Inspect(ids)
	if err != nil || !reflect.DeepEqual(e.MissingIDs, []string{"1"}) {
		t.Fatal(e, err)
	}
	if matches, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781"); err == nil || matches != nil {
		t.Fatal("deleted record revived by cache", matches, err)
	}
	q.Close()
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A new worker and private reader still reuse the replacement artifact.
	w2 := learningWorker(t, ctx, f, l, nil)
	worker2, stop2 := context.WithCancel(ctx)
	defer stop2()
	done2 := startSupervisor(worker2, w2)
	awaitSupervisor(t, ctx, w2, "idle")
	stop2()
	if err := <-done2; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Logf("DURABLE_PROJECTION_RESULT automatic_build=true cross_session_reuse=true stable_demand_reopen=true replacement_rebuild=true stale_fallback=true delete_and_tenant_guards=true cold_work_bytes=%d hot_work_bytes=%d; not physical I/O or latency savings", cold.WorkBytes, hot.WorkBytes)
}

func TestAuthorityProjectionCommitRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f, l, c := learningFixture(t, ctx)
	p := publisher(t, ctx, f)
	in, ids, want := promotionData(t)
	mustWrite(t, ctx, f.s, "a", in, false, "seed")
	drain(t, ctx, p, "a")
	reader := openLake(t, ctx, f.binding, false)
	for i := 0; i < c.MinUses; i++ {
		learningQuery(t, ctx, reader, l, "a", ids, want)
	}
	worker, stop := context.WithCancel(ctx)
	defer stop()
	w := learningWorker(t, ctx, f, l, func(stage string) {
		if stage == "after_projection_commit" {
			stop()
		}
	})
	done := startSupervisor(worker, w)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var before int64
	pg := postgres(t)
	if err := pg.QueryRowContext(ctx, "SELECT count(*) FROM "+f.binding+".ducklake_data_file f JOIN "+f.binding+".ducklake_table t ON t.table_id=f.table_id WHERE t.table_name='projection_values'").Scan(&before); err != nil {
		t.Fatal(err)
	}
	w2 := learningWorker(t, ctx, f, l, nil)
	worker2, stop2 := context.WithCancel(ctx)
	defer stop2()
	done2 := startSupervisor(worker2, w2)
	awaitLearning(t, ctx, func() (bool, error) {
		var n int
		e := pg.QueryRowContext(ctx, "SELECT count(*) FROM "+f.ns+".projection_workload WHERE built_fingerprint=fingerprint AND uses=0").Scan(&n)
		return n == 1, e
	})
	stop2()
	if err := <-done2; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var after int64
	if err := pg.QueryRowContext(ctx, "SELECT count(*) FROM "+f.binding+".ducklake_data_file f JOIN "+f.binding+".ducklake_table t ON t.table_id=f.table_id WHERE t.table_name='projection_values'").Scan(&after); err != nil || before != after || before > 2 || before < 1 {
		t.Fatal("recovery rewrote projection or per-record file amplification", before, after, err)
	}
	if u := learningQuery(t, ctx, reader, l, "a", ids, want); u.DurableProjectionHits != 1 {
		t.Fatal(u)
	}
	// Materially incomplete coverage must fail, not produce a partial count.
	if _, err := f.lake.ExecContext(ctx, "DELETE FROM lake.projection_values WHERE record_id='0'"); err != nil {
		t.Fatal(err)
	}
	q, err := authority.OpenLearningQuerySession(ctx, reader, "a", authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	e, err := q.Inspect(ids)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781"); got != nil || !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("damaged cache silently answered", got, err)
	}
}

func TestAuthorityProjectionRetirement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, l, c := learningFixture(t, ctx)
	c.IdleTTL = 2 * time.Second
	var err error
	l, err = authority.OpenProjectionLearning(ctx, f.s, c)
	if err != nil {
		t.Fatal(err)
	}
	p := publisher(t, ctx, f)
	in, ids, want := promotionData(t)
	mustWrite(t, ctx, f.s, "a", in, false, "seed")
	drain(t, ctx, p, "a")
	reader := openLake(t, ctx, f.binding, false)
	for i := 0; i < c.MinUses; i++ {
		learningQuery(t, ctx, reader, l, "a", ids, want)
	}
	w := learningWorker(t, ctx, f, l, nil)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, w)
	awaitLearning(t, ctx, func() (bool, error) { n, e := manifestCount(ctx, f.lake, "a"); return n == 1, e })
	q, err := authority.OpenLearningQuerySession(ctx, reader, "a", authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	e, err := q.Inspect(ids)
	if err != nil {
		t.Fatal(err)
	}
	awaitLearning(t, ctx, func() (bool, error) { n, e := manifestCount(ctx, f.lake, "a"); return n == 0, e })
	got, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want) || q.Usage().DurableProjectionHits != 1 {
		t.Fatal("retirement broke pinned reader", got, err)
	}
	q.Close()
	if u := learningQuery(t, ctx, reader, l, "a", ids, want); u.DurableProjectionHits != 0 {
		t.Fatal("retired projection visible to fresh reader")
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAuthorityProjectionAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, _, c := learningFixture(t, ctx)
	c.MaxEntries = 1
	c.MaxTenantEntries = 1
	c.MaxActiveBytes = 1
	l, err := authority.OpenProjectionLearning(ctx, f.s, c)
	if err != nil {
		t.Fatal(err)
	}
	p := publisher(t, ctx, f)
	in, ids, want := promotionData(t)
	mustWrite(t, ctx, f.s, "a", in, false, "seed")
	drain(t, ctx, p, "a")
	reader := openLake(t, ctx, f.binding, false)
	for i := 0; i < c.MinUses; i++ {
		learningQuery(t, ctx, reader, l, "a", ids, want)
	}
	// A new scope cannot grow a full tracker, but its exact query still succeeds.
	q, err := authority.OpenLearningQuerySession(ctx, reader, "a", authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	e, err := q.Inspect(ids[1:])
	if err != nil {
		t.Fatal(err)
	}
	got, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want[1:]) || q.Usage().TelemetryFailures != 1 {
		t.Fatal("telemetry capacity affected correctness", got, err, q.Usage())
	}
	q.Close()
	w := learningWorker(t, ctx, f, l, nil)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, w)
	pg := postgres(t)
	awaitLearning(t, ctx, func() (bool, error) {
		var n int
		e := pg.QueryRowContext(ctx, "SELECT count(*) FROM "+f.ns+".projection_workload WHERE last_error='projection_build_deferred' AND uses=0 AND due_at>last_used").Scan(&n)
		return n == 1, e
	})
	if n, err := manifestCount(ctx, f.lake, "a"); err != nil || n != 0 {
		t.Fatal("active cache byte limit ignored", n, err)
	}
	// Storage pressure does not stop automatic raw publication.
	r := mustWrite(t, ctx, f.s, "b", []records.Input{put("other", `{"n":3}`)}, false, "while-cache-full")
	if _, err := f.s.WaitPublished(ctx, "b", r.Token); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
