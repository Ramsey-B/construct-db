package architecture

// Qualification only: skew, bounded native merges, and open-loop mixed load.
// A completed diagnostic is NOT a passed capacity gate; overload is reported.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

type skewItem struct {
	Label string `json:"label"`
	State string `json:"state"`
}
type skewDocument struct {
	Account string     `json:"account"`
	Owner   string     `json:"owner"`
	Payload string     `json:"payload"`
	Items   []skewItem `json:"items"`
}

func skewBase(i int) *skewDocument {
	d := &skewDocument{Account: fmt.Sprintf("a%d", i%4), Owner: fmt.Sprintf("u%d", (i/4)%25000), Payload: "skew"}
	switch {
	case i%10 < 8:
		d.Items = []skewItem{{"active", "ready"}, {fmt.Sprintf("rare-%d", i%10000), "ready"}}
		if i%3 == 0 {
			d.Items = append(d.Items, skewItem{"active", "ready"})
		}
	case i%10 == 8:
		d.Items = []skewItem{{"active", "other"}, {"decoy", "ready"}}
	case i%20 == 19:
		d.Items = []skewItem{}
	}
	return d
}

// Independent Go membership/oracle, never derived from a query result.
func skewMembership(d *skewDocument) [5]bool {
	var m [5]bool
	if d == nil {
		return m
	}
	active, decoy := false, false
	for _, e := range d.Items {
		m[0] = m[0] || e.Label == "rare-42" && e.State == "ready"
		m[1] = m[1] || e.Label == "active" && e.State == "ready"
		active = active || e.Label == "active"
		decoy = decoy || e.Label == "decoy" && e.State == "ready"
	}
	m[2] = m[1]
	m[3] = m[1] && d.Account == "a0"
	m[4] = active && decoy
	return m
}

type skewOracle struct {
	counts  [5]int64
	related map[string]int
}

func (o *skewOracle) apply(d *skewDocument, sign int) {
	if d == nil {
		return
	}
	m := skewMembership(d)
	for v, match := range m {
		if match && v != 2 {
			o.counts[v] += int64(sign)
		}
	}
	if m[2] {
		key := d.Account + "/" + d.Owner
		old := o.related[key]
		o.related[key] += sign
		if old == 0 && sign == 1 {
			o.counts[2]++
		}
		if old == 1 && sign == -1 {
			o.counts[2]--
		}
	}
}

func skewPlan(v int) scalePlan {
	p := selectivePlan(0)
	p.Any[0].Where[0].Equals = "active"
	switch v {
	case 0:
		p.Any[0].Where[0].Equals = "rare-42"
	case 2:
		p.Operation = "related_count"
		p.Relationship = "owns"
	case 3:
		p.Where = []scaleCondition{{scalePath("account"), "a0"}}
	case 4:
		p.Any = []scaleAny{{Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "label"), "active"}}}, {Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "label"), "decoy"}, {scalePath("items", "*", "state"), "ready"}}}}
	}
	return p
}

func TestSkewOracle(t *testing.T) {
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 100000; i++ {
		o.apply(skewBase(i), 1)
	}
	if o.counts != [5]int64{10, 80000, 80000, 20000, 10000} {
		t.Fatal(o.counts)
	}
	if skewMembership(skewBase(8))[1] || !skewMembership(skewBase(8))[4] {
		t.Fatal("same-element correlation lost")
	}
	o.apply(skewBase(0), -1)
	o.apply(skewBase(0), 1)
	if o.counts != [5]int64{10, 80000, 80000, 20000, 10000} {
		t.Fatal("oracle reversal", o.counts)
	}
}

func TestPhysicalIndexIdentity(t *testing.T) {
	c, x := selectiveCatalog(t)
	x.PhysicalIdentity = true
	if x.validate(c) == nil {
		t.Fatal("identity without placement admitted")
	}
	x.Placement = true
	for _, v := range []int{0, 4} {
		q, _, e := x.compileSelective(c, skewPlan(v), "a")
		if e != nil || !strings.Contains(q, "count(DISTINCT r.parent_location)") || strings.Contains(q, "r.parent_id") {
			t.Fatal(q, e)
		}
	}
	if e := x.maintainBatch(context.Background(), nil, c, "a", []string{"id"}); e == nil {
		t.Fatal("unverified legacy maintenance admitted")
	}
	legacy := x
	legacy.PhysicalIdentity = false
	if legacy.fingerprint(c) == x.fingerprint(c) {
		t.Fatal("changed identity did not invalidate coverage")
	}
}

func TestSkewIntegrityMultiplicity(t *testing.T) {
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var body string
	var key, copies int64
	err = db.QueryRow("SELECT data,location,count(*) OVER () FROM (VALUES ('{}',1),('{}',1)) t(data,location)").Scan(&body, &key, &copies)
	if err != nil || body != "{}" || key != 1 || copies != 2 {
		t.Fatal("duplicate point-read detection", err, body, key, copies)
	}
}

func TestScaleIndexSkew(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_INDEX_SKEW") != "1" {
		t.Skip("explicit native skew qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	fresh := os.Getenv("ARCHITECTURE_INDEX_FRESH") == "1"
	binding := fmt.Sprintf("index_skew_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	pg := postgres(t)
	c, x := selectiveCatalog(t)
	x.Placement = true
	x.PhysicalIdentity = true
	for _, q := range []string{
		"CREATE TABLE lake.source_epochs(source VARCHAR,tenant VARCHAR,revision BIGINT)",
		"INSERT INTO lake.source_epochs VALUES ('events','a',1)",
		"CREATE TABLE lake.index_coverage(index_id VARCHAR,tenant VARCHAR,revision BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"CREATE TABLE lake.raw_events(tenant VARCHAR,id VARCHAR,data VARCHAR,location BIGINT)",
		"CREATE TABLE lake.join_events(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_owner VARCHAR,p_payload VARCHAR,p_items STRUCT(label VARCHAR,state VARCHAR)[],location BIGINT)",
		"CREATE TABLE lake.join_people AS SELECT 'a' AS tenant,'t'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(100000) t(i)",
		"CREATE TABLE lake.location_head AS SELECT 1000001::BIGINT AS next_key",
		"CREATE TABLE lake.locator_pending(body VARCHAR)",
	} {
		runSQL(t, ctx, db, q)
	}
	for start := 0; start < 1000000; start += 20000 {
		runSQL(t, ctx, db, fmt.Sprintf(`CREATE OR REPLACE TEMP TABLE ingest AS SELECT 'a' AS tenant,'s'||i::VARCHAR AS id,'a'||(i%%4)::VARCHAR AS p_account,'u'||((i//4)%%25000)::VARCHAR AS p_owner,'skew' AS p_payload,CASE WHEN i%%10<8 THEN list_concat([{'label':'active','state':'ready'},{'label':'rare-'||(i%%10000)::VARCHAR,'state':'ready'}],CASE WHEN i%%3=0 THEN [{'label':'active','state':'ready'}] ELSE [] END) WHEN i%%10=8 THEN [{'label':'active','state':'other'},{'label':'decoy','state':'ready'}] WHEN i%%20=19 THEN [] ELSE NULL END AS p_items,i+1 AS location FROM range(%d,%d) t(i)`, start, start+20000))
		runSQL(t, ctx, db, "INSERT INTO lake.join_events SELECT * FROM ingest")
		runSQL(t, ctx, db, "INSERT INTO lake.raw_events SELECT tenant,id,json_object('account',p_account,'owner',p_owner,'payload',p_payload,'items',p_items)::VARCHAR,location FROM ingest")
	}
	runSQL(t, ctx, db, "DROP TABLE ingest")
	if err := x.create(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	runSQL(t, ctx, db, "CALL lake.set_option('parquet_row_group_size','2048',table_name=>'event_elements')")
	if err := rangeStripedRebuild(ctx, db, c, x); err != nil {
		t.Fatal(err)
	}
	ns := fmt.Sprintf("locator_skew_%d", time.Now().UnixNano())
	l, err := authority.CreateLocator(ctx, pg, ns, binding+"/raw_events+join_events")
	if err != nil {
		t.Fatal(err)
	}
	err = l.Build(ctx, "events", "a", 1, 1000000, func(emit func([]authority.RecordLocation) error) error {
		rows, e := db.QueryContext(ctx, "SELECT id,location FROM lake.raw_events")
		if e != nil {
			return e
		}
		defer rows.Close()
		page := make([]authority.RecordLocation, 0, 1024)
		for rows.Next() {
			var r authority.RecordLocation
			if e = rows.Scan(&r.ID, &r.Key); e != nil {
				return e
			}
			page = append(page, r)
			if len(page) == 1024 {
				if e = emit(page); e != nil {
					return e
				}
				page = page[:0]
			}
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if len(page) > 0 {
			return emit(page)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Precompute every revision before starting readers; no racing oracle updates.
	if os.Getenv("ARCHITECTURE_APPEND_OVERLAY") == "1" {
		testAppendOverlay(t, ctx, db, pg, binding, ns, c, x, l)
		return
	}
	if os.Getenv("ARCHITECTURE_BATCH_CURVE") == "1" {
		skewBatchCurve(t, ctx, locatedPublisher{db: db, locator: l, c: c, x: x, fusedProof: true}, binding, ns)
		return
	}
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 1000000; i++ {
		o.apply(skewBase(i), 1)
	}
	wants := [][5]int64{{}, o.counts}
	changed := map[int]*skewDocument{}
	batches := make([][]selectiveDelta, 120)
	for b := 0; b < len(batches); b++ {
		for j := 0; j < 64; j++ {
			i := (j*15427 + (b%8)*101) % 1000000
			if fresh {
				i = skewFreshID(b, j)
			}
			old, ok := changed[i]
			if !ok {
				old = skewBase(i)
			}
			o.apply(old, -1)
			var d *skewDocument
			switch (b/4 + j) % 4 {
			case 0:
				d = &skewDocument{"a0", "u7", "replacement", []skewItem{{"active", "ready"}, {"rare-42", "ready"}, {"active", "ready"}}}
			case 1:
				d = &skewDocument{"a0", "u7", "empty", []skewItem{}}
			case 3:
				d = &skewDocument{"a1", "u8", "split", []skewItem{{"active", "other"}, {"decoy", "ready"}}}
			}
			changed[i] = d
			o.apply(d, 1)
			data := []byte("{}")
			if d != nil {
				data, _ = json.Marshal(d)
			}
			batches[b] = append(batches[b], selectiveDelta{ID: fmt.Sprintf("s%d", i), Data: data, Deleted: d == nil})
		}
		wants = append(wants, o.counts)
	}
	scaleLog(t, "INDEX_SKEW_FIXTURE", map[string]any{"binding": binding, "locator": ns, "parents": 1000000, "targets": 100000, "initial_counts": wants[1], "query_names": []string{"rare", "common", "common_compound", "common_scoped", "independent_arrays"}, "production_api": false, "fresh_ids": fresh, "distinct_changed_ids": len(changed)})
	p := locatedPublisher{db: db, locator: l, c: c, x: x, fusedProof: fresh}
	if fresh {
		skewDeleteComparison(t, ctx, p, batches[0])
	}
	oldDB := openLake(t, ctx, binding, false)
	old, err := oldDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Rollback()
	if err = skewRead(ctx, old, c, x, 1, wants); err != nil {
		t.Fatal(err)
	}
	skewProfiles(t, ctx, db, c, x, wants, "initial")
	skewIdentityComparison(t, ctx, db, c, x, wants)
	for _, key := range []string{"1", "0", "NULL"} {
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		_, e = tx.ExecContext(ctx, "INSERT INTO lake.join_events SELECT tenant,'invalid-placement',p_account,p_owner,p_payload,p_items,"+key+" FROM lake.join_events LIMIT 1")
		if e != nil {
			t.Fatal(e)
		}
		if e = x.validatePlacementIdentity(ctx, tx, c, "a"); e == nil {
			t.Fatal("invalid placement identity accepted", key)
		}
		tx.Rollback()
	}
	readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
	// Record cold-ish profiles above; offered-load phases are explicitly warm.
	for _, r := range readers {
		tx, e := r.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		for v := 0; v < 5; v++ {
			if e = skewRead(ctx, tx, c, x, v, wants); e != nil {
				t.Fatal(e)
			}
		}
		tx.Rollback()
	}
	capacityOK := true
	for phase, rate := range []int{10, 10, 25, 25} {
		if phase == 3 {
			r := openLake(t, ctx, binding, false)
			readers = append(readers, r)
			tx, e := r.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			for v := 0; v < 5; v++ {
				if e = skewRead(ctx, tx, c, x, v, wants); e != nil {
					t.Fatal(e)
				}
			}
			tx.Rollback()
		}
		if phase == 1 {
			skewProfiles(t, ctx, db, c, x, wants, "churn_before_merge")
			if err = skewMerge(t, ctx, db, pg, binding, 4); err != nil {
				t.Fatal(err)
			}
			if err = skewRead(ctx, old, c, x, 1, wants); err != nil {
				t.Fatal("old snapshot after merge", err)
			}
			skewProfiles(t, ctx, db, c, x, wants, "after_merge")
		}
		if !skewLoad(t, ctx, p, pg, binding, readers, wants, batches[phase*30:(phase+1)*30], phase, rate) {
			capacityOK = false
		}
	}
	for _, r := range readers {
		r.Close()
	}
	if err = skewRead(ctx, old, c, x, 1, wants); err != nil {
		t.Fatal("old snapshot after load", err)
	}
	old.Rollback()
	oldDB.Close()
	skewProfiles(t, ctx, db, c, x, wants, "final")
	if fresh {
		skewBatchIntegrity(t, ctx, db, l, changed, int64(len(wants)-1))
	} else {
		skewIntegrity(t, ctx, db, l, changed, int64(len(wants)-1))
	}
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "INDEX_SKEW_COMPLETE", map[string]any{"capacity_gate_passed": capacityOK, "production_api": false, "paid_model_calls": 0, "changes": len(batches) * 64, "peak_cgroup_bytes": string(peak), "snapshot_exact": true})
	if !capacityOK {
		t.Error("skew capacity gate failed; diagnostic and exactness checks completed")
	}
}

func skewRead(ctx context.Context, tx *sql.Tx, c scaleCatalog, x elementIndex, v int, wants [][5]int64) error {
	r, err := x.routeSnapshot(ctx, tx, c, skewPlan(v), "a", false)
	if err != nil {
		return err
	}
	if r.Name != "element_index" || r.Revision < 1 || r.Revision >= int64(len(wants)) {
		return fmt.Errorf("unexpected route/revision %s/%d", r.Name, r.Revision)
	}
	var got int64
	if err = tx.QueryRowContext(ctx, r.SQL, r.Args...).Scan(&got); err != nil {
		return err
	}
	if got != wants[r.Revision][v] {
		return fmt.Errorf("WRONG ANSWER variant=%d revision=%d got=%d want=%d", v, r.Revision, got, wants[r.Revision][v])
	}
	return nil
}

func skewIdentityComparison(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex, wants [][5]int64) {
	for pass, physical := range []bool{false, true, true, false} {
		for _, v := range []int{1, 3, 4} {
			tx, e := db.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			r, e := x.routeSnapshot(ctx, tx, c, skewPlan(v), "a", false)
			if e != nil || r.Name != "element_index" {
				t.Fatal(e, r.Name)
			}
			control := x
			control.PhysicalIdentity = physical
			q, args, e := control.compileSelective(c, skewPlan(v), "a")
			if e != nil {
				t.Fatal(e)
			}
			// Compare physical SQL on the SAME validated generation/snapshot;
			// never use the control definition to claim independent coverage.
			m := rangeProfile(t, ctx, tx, func() error {
				var got int64
				e := tx.QueryRowContext(ctx, q, args...).Scan(&got)
				if e == nil && got != wants[r.Revision][v] {
					return fmt.Errorf("identity comparison wrong answer")
				}
				return e
			})
			tx.Rollback()
			m["physical_identity"], m["variant"], m["pass"] = physical, v, pass
			scaleLog(t, "INDEX_IDENTITY_ABBA", m)
		}
	}
}

func skewProfiles(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex, wants [][5]int64, stage string) {
	for v := 0; v < 5; v++ {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		m := rangeProfile(t, ctx, tx, func() error { return skewRead(ctx, tx, c, x, v, wants) })
		tx.Rollback()
		m["stage"], m["variant"] = stage, v
		scaleLog(t, "INDEX_SKEW_PROFILE", m)
	}
	for _, i := range []int{0, 42} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		var id string
		var key int64
		if err = tx.QueryRowContext(ctx, "SELECT id,location FROM lake.join_events WHERE id=?", fmt.Sprintf("s%d", i)).Scan(&id, &key); err == sql.ErrNoRows {
			tx.Rollback()
			continue
		} else if err != nil {
			t.Fatal(err)
		}
		before := map[string]int64{id: key}
		r, err := x.prepareDeleteRoute(ctx, tx, c, "a", before, nil)
		if err != nil {
			t.Fatal(err)
		}
		m := rangeProfile(t, ctx, tx, func() error { return x.deleteLocated(ctx, tx, c, "a", r.revision, before, r, nil) })
		tx.Rollback()
		m["stage"], m["id"] = stage, id
		scaleLog(t, "INDEX_SKEW_DELETE", m)
	}
}

// Single writer owns this fixture; no publication races the metadata preflight.
// max_compacted_files limits output groups, NOT inputs: preflight all eligible
// input bytes/files too. No snapshot expiration or object deletion is allowed.
func skewMerge(t *testing.T, ctx context.Context, db, pg *sql.DB, binding string, turns int) error {
	if _, err := db.ExecContext(ctx, "CALL lake.set_option('target_file_size','4MB',table_name=>'event_elements')"); err != nil {
		return err
	}
	for turn := 0; turn < turns; turn++ {
		var files, bytes int64
		if err := pg.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(file_size_bytes),0) FROM (SELECT f.file_size_bytes FROM `+binding+`.ducklake_data_file f JOIN `+binding+`.ducklake_table t ON t.table_id=f.table_id WHERE t.table_name='event_elements' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL AND f.file_size_bytes<1000000 LIMIT 513) q`).Scan(&files, &bytes); err != nil {
			return err
		}
		if files > 512 || bytes > 32<<20 {
			return fmt.Errorf("compaction input budget exceeded: files=%d bytes=%d", files, bytes)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		var schema, table string
		var processed, created int64
		start := time.Now()
		err = tx.QueryRowContext(ctx, "CALL ducklake_merge_adjacent_files('lake','event_elements',max_compacted_files=>1,max_file_size=>1000000)").Scan(&schema, &table, &processed, &created)
		if err == sql.ErrNoRows {
			tx.Rollback()
			break
		}
		if err != nil || schema != "main" || table != "event_elements" || processed < 2 || processed > files || created != 1 {
			tx.Rollback()
			return fmt.Errorf("bounded merge: %v processed=%d created=%d", err, processed, created)
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		scaleLog(t, "INDEX_SKEW_COMPACTION", map[string]any{"turn": turn, "eligible_files": files, "eligible_bytes": bytes, "processed": processed, "created": created, "elapsed_ms": time.Since(start).Milliseconds()})
	}
	return nil
}

type skewHooks struct {
	publish     func(context.Context, []selectiveDelta) error
	read        func(context.Context, *sql.Tx, int) error
	maintenance func() error
	begin       func(context.Context, *sql.DB) (*sql.Tx, func(), error)
}

func skewLoad(t *testing.T, ctx context.Context, p locatedPublisher, pg *sql.DB, binding string, readers []*sql.DB, wants [][5]int64, batches [][]selectiveDelta, phase, rate int, overrides ...skewHooks) bool {
	read := func(ctx context.Context, tx *sql.Tx, v int) error { return skewRead(ctx, tx, p.c, p.x, v, wants) }
	if len(overrides) > 0 {
		read = overrides[0].read
	}
	skewSockets(t, phase, "before")
	type request struct {
		at time.Time
		v  int
	}
	type result struct {
		latency               time.Duration
		queue, begin, service time.Duration
		v                     int
		err                   error
	}
	queue := make(chan request, 8)
	results := make(chan result, rate*30)
	var wg sync.WaitGroup
	for _, db := range readers {
		wg.Add(1)
		go func(db *sql.DB) {
			defer wg.Done()
			for q := range queue {
				serviceAt := time.Now()
				queued := serviceAt.Sub(q.at)
				qctx, cancel := context.WithDeadline(ctx, q.at.Add(2*time.Second))
				var tx *sql.Tx
				var err error
				var done func()
				if len(overrides) > 0 && overrides[0].begin != nil {
					tx, done, err = overrides[0].begin(qctx, db)
				} else {
					tx, err = db.BeginTx(qctx, nil)
					if err == nil {
						done = func() { tx.Rollback() }
					}
				}
				began := time.Since(serviceAt)
				if err == nil {
					err = read(qctx, tx, q.v)
					done()
				}
				cancel()
				results <- result{latency: time.Since(q.at), queue: queued, begin: began, service: time.Since(serviceAt), v: q.v, err: err}
			}
		}(db)
	}
	start := time.Now()
	cpuStart := capacityCPU()
	writeDone := make(chan error, 1)
	var writeLatencies []time.Duration
	lateWrites := 0
	go func() {
		for i, b := range batches {
			p.trace = nil
			if phase == 0 && i < 8 {
				p.trace = func(stage string, _ *sql.Tx, work func() error) error {
					start := time.Now()
					e := work()
					scaleLog(t, "INDEX_SKEW_WRITE_STAGE", map[string]any{"batch": i, "stage": stage, "elapsed_us": time.Since(start).Microseconds()})
					return e
				}
			}
			at := start.Add(time.Duration(i+1) * time.Second)
			if delay := time.Until(at); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					writeDone <- ctx.Err()
					return
				}
			}
			writeStart := time.Now()
			publish := func() error { return p.publish(ctx, b, false) }
			if len(overrides) > 0 {
				publish = func() error { return overrides[0].publish(ctx, b) }
			}
			if err := publish(); err != nil {
				skewSockets(t, phase, "write_error")
				writeDone <- err
				return
			}
			latency := time.Since(at)
			if phase == 0 && i < 8 {
				scaleLog(t, "INDEX_SKEW_WRITE", map[string]any{"batch": i, "service_us": time.Since(writeStart).Microseconds(), "scheduled_latency_us": latency.Microseconds()})
			}
			writeLatencies = append(writeLatencies, latency)
			if latency > time.Second {
				lateWrites++
			}
			if (i+1)%10 == 0 {
				skewSockets(t, phase, fmt.Sprintf("write_%d", i+1))
			}
			// Automatic owner-loop maintenance while independent readers continue.
			// Its cost delays the next scheduled publication, never vanishes from
			// the workload through a rescheduled timer or extra writer goroutine.
			if (i+1)%10 == 0 && (phase >= 2 || len(overrides) > 0) {
				maintenance := func() error { return skewMerge(t, ctx, p.db, pg, binding, 1) }
				if len(overrides) > 0 {
					maintenance = overrides[0].maintenance
				}
				if maintenance != nil {
					if err := maintenance(); err != nil {
						writeDone <- err
						return
					}
				}
			}
		}
		writeDone <- nil
	}()
	rejected := 0
	offered := rate * 30
	maxLateness := time.Duration(0)
	for i := 0; i < offered; i++ {
		at := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		if delay := time.Until(at); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
		}
		maxLateness = max(maxLateness, time.Since(at))
		select {
		case queue <- request{at, i % 5}:
		default:
			rejected++
		}
	}
	close(queue)
	wg.Wait()
	close(results)
	if err := <-writeDone; err != nil {
		t.Fatal("scheduled writer", err)
	}
	latencies := []time.Duration{}
	var queueTimes, beginTimes, serviceTimes []time.Duration
	errors := 0
	byVariant := [5]int{}
	exact := 0
	for r := range results {
		if r.err != nil {
			errors++
			t.Logf("SKEW_QUERY_ERROR variant=%d error=%v", r.v, r.err)
			if strings.Contains(r.err.Error(), "WRONG ANSWER") {
				t.Error(r.err)
			}
		} else {
			exact++
			byVariant[r.v]++
		}
		latencies = append(latencies, r.latency)
		queueTimes = append(queueTimes, r.queue)
		beginTimes = append(beginTimes, r.begin)
		serviceTimes = append(serviceTimes, r.service)
	}
	cpuDelta := capacityCPU()
	for key := range cpuDelta {
		cpuDelta[key] -= cpuStart[key]
	}
	scaleLog(t, "INDEX_SKEW_SERVICE", map[string]any{"phase": phase, "accepted": len(latencies), "queue_p95_us": capacityPercentile(queueTimes, 95), "begin_p95_us": capacityPercentile(beginTimes, 95), "service_p50_us": capacityPercentile(serviceTimes, 50), "service_p95_us": capacityPercentile(serviceTimes, 95), "cpu_delta": cpuDelta, "sample_elapsed_ms": time.Since(start).Milliseconds()})
	// Recheck all current answers without deadlines, so resource errors cannot
	// conceal semantic errors in the offered-load results.
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for v := 0; v < 5; v++ {
		if err = read(ctx, tx, v); err != nil {
			t.Fatal(err)
		}
	}
	tx.Rollback()
	passed := rejected == 0 && errors == 0 && lateWrites == 0 && capacityPercentile(latencies, 95) <= 1000000 && maxLateness <= 100*time.Millisecond
	scaleLog(t, "INDEX_SKEW_LOAD", map[string]any{"phase": phase, "qps": rate, "offered_seconds": 30, "offered": offered, "rejected": rejected, "errors": errors, "exact": exact, "exact_by_variant": byVariant, "query_p95_us": capacityPercentile(latencies, 95), "writer_p95_us": capacityPercentile(writeLatencies, 95), "writes": len(writeLatencies), "late_writes": lateWrites, "scheduler_max_lateness_us": maxLateness.Microseconds(), "elapsed_ms": time.Since(start).Milliseconds(), "capacity_gate_passed": passed, "reader_engines": len(readers), "queue_capacity": 8})
	return passed
}

func skewSockets(t *testing.T, phase int, stage string) {
	stats, _ := os.ReadFile("/proc/net/sockstat")
	ports, _ := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
	scaleLog(t, "INDEX_SKEW_SOCKETS", map[string]any{"phase": phase, "stage": stage, "sockstat": string(stats), "ephemeral_port_range": strings.TrimSpace(string(ports))})
}

func skewIntegrity(t *testing.T, ctx context.Context, db *sql.DB, l *authority.Locator, changed map[int]*skewDocument, revision int64) {
	checked, elements := 0, 0
	for i, want := range changed {
		id := fmt.Sprintf("s%d", i)
		locations, err := l.Resolve(ctx, "events", "a", revision, []string{id})
		if err != nil {
			t.Fatal(err)
		}
		for _, table := range []string{"raw_events", "join_events"} {
			projection := "data"
			if table == "join_events" {
				projection = "json_object('account',p_account,'owner',p_owner,'payload',p_payload,'items',p_items)::VARCHAR"
			}
			var body string
			var key, copies int64
			err = db.QueryRowContext(ctx, "SELECT "+projection+",location,count(*) OVER () FROM lake."+table+" WHERE tenant='a' AND id=?", id).Scan(&body, &key, &copies)
			if want == nil {
				if err != sql.ErrNoRows || len(locations) != 0 {
					t.Fatal("deleted record resurrected", id, err)
				}
				continue
			}
			if err != nil || locations[id] != key || copies != 1 {
				t.Fatal("location/payload missing", id, err)
			}
			var got skewDocument
			if err = json.Unmarshal([]byte(body), &got); err != nil || !reflect.DeepEqual(&got, want) {
				t.Fatal("payload mismatch", id, table, err)
			}
		}
		rows, err := db.QueryContext(ctx, "SELECT element_ordinal,e0,e1,r0,r1,parent_location FROM lake.event_elements WHERE tenant='a' AND parent_id=? ORDER BY element_ordinal", id)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			var ordinal, key int64
			var label, state, account, owner string
			if err = rows.Scan(&ordinal, &label, &state, &account, &owner, &key); err != nil {
				t.Fatal(err)
			}
			if want == nil || n >= len(want.Items) || ordinal != int64(n+1) || label != want.Items[n].Label || state != want.Items[n].State || account != want.Account || owner != want.Owner || key != locations[id] {
				t.Fatal("element set mismatch", id)
			}
			n++
		}
		if err = rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if want != nil && n != len(want.Items) {
			t.Fatal("missing elements", id)
		}
		checked++
		elements += n
	}
	scaleLog(t, "INDEX_SKEW_INTEGRITY", map[string]any{"changed_ids": checked, "elements": elements, "payloads_exact": true, "element_sets_exact": true})
}
