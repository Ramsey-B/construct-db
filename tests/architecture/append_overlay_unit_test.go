package architecture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"jsonstorage/internal/authority"
)

// Unit-only complete frozen directory, built from the actual fixture rows.
type appendTestKeys map[string]int64

func (keys appendTestKeys) Resolve(_ context.Context, source, tenant string, revision int64, ids []string) (map[string]int64, error) {
	if source != "events" || tenant != "a" || revision != 1 {
		return nil, authority.ErrLocatorUnavailable
	}
	out := map[string]int64{}
	for _, id := range ids {
		if key, ok := keys[id]; ok {
			out[id] = key
		}
	}
	return out, nil
}

func TestAppendOverlayTransactions(t *testing.T) {
	const newID = "opaque.[\"device\"] / 雪"
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	c, x := selectiveCatalog(t)
	x.Placement = true
	x.PhysicalIdentity = true
	for _, q := range []string{
		"ATTACH ':memory:' AS lake",
		"CREATE TABLE lake.source_epochs(source VARCHAR,tenant VARCHAR,revision BIGINT)",
		"INSERT INTO lake.source_epochs VALUES ('events','a',1)",
		"CREATE TABLE lake.index_coverage(index_id VARCHAR,tenant VARCHAR,revision BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"CREATE TABLE lake.raw_events(tenant VARCHAR,id VARCHAR,data VARCHAR,location BIGINT)",
		"CREATE TABLE lake.location_head AS SELECT 101::BIGINT AS next_key",
		"CREATE TABLE lake.join_people AS SELECT 'a' AS tenant,'t'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(100) t(i)",
	} {
		runSQL(t, ctx, db, q)
	}
	o := skewOracle{related: map[string]int{}}
	keys := appendTestKeys{}
	for i := 0; i < 100; i++ {
		d := skewBase(i)
		o.apply(d, 1)
		body, _ := json.Marshal(d)
		keys[fmt.Sprintf("s%d", i)] = int64(i + 1)
		if _, err = db.ExecContext(ctx, "INSERT INTO lake.raw_events VALUES ('a',?,?,?)", fmt.Sprintf("s%d", i), string(body), i+1); err != nil {
			t.Fatal(err)
		}
	}
	runSQL(t, ctx, db, `CREATE TABLE lake.join_events AS SELECT tenant,id,doc.account AS p_account,doc.owner AS p_owner,doc.payload AS p_payload,doc.items AS p_items,location FROM (SELECT tenant,id,location,json_transform(data,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}') AS doc FROM lake.raw_events)`)
	q, err := x.selectElements(c, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "CREATE TABLE lake.event_elements AS "+q, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "INSERT INTO lake.index_coverage VALUES (?,?,?,?,true)", x.ID, "a", 1, x.fingerprint(c)); err != nil {
		t.Fatal(err)
	}
	p := appendPublisher{db, c, x, "unit-generation", keys}
	if err = p.create(ctx); err != nil {
		t.Fatal(err)
	}
	wants := [][5]int64{{}, o.counts}
	old, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Rollback()
	if err = p.read(ctx, old, 1, wants, false); err != nil {
		t.Fatal(err)
	}
	empty := &skewDocument{"a0", "u7", "empty", []skewItem{}}
	added := &skewDocument{"a0", "u7", "new", []skewItem{{"active", "ready"}, {"rare-42", "ready"}, {"active", "ready"}}}
	encode := func(id string, d *skewDocument) selectiveDelta {
		body := []byte("{}")
		if d != nil {
			body, _ = json.Marshal(d)
		}
		return selectiveDelta{ID: id, Data: body, Deleted: d == nil}
	}
	first := []selectiveDelta{encode("s0", empty), encode("s8", nil), encode(newID, added)}
	if _, err = p.publish(ctx, "one", first, "before_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	check := func() {
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback()
		for v := 0; v < 5; v++ {
			for _, typed := range []bool{false, true} {
				if e = p.read(ctx, tx, v, wants, typed); e != nil {
					t.Fatal(e)
				}
			}
			if _, e = p.readMeasured(ctx, tx, v, wants, false, true); e != nil {
				t.Fatal("string shadow control", e)
			}
		}
		if e = p.checkMembership(ctx, tx); e != nil {
			t.Fatal(e)
		}
	}
	check()
	var n int
	for _, table := range []string{"append_raw", "append_typed", "append_elements", "append_memberships", "append_batches"} {
		if err = db.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table).Scan(&n); err != nil || n != 0 {
			t.Fatal("partial publication leaked", table, n, err)
		}
	}
	o.apply(skewBase(0), -1)
	o.apply(skewBase(8), -1)
	o.apply(empty, 1)
	o.apply(added, 1)
	wants = append(wants, o.counts)
	if _, err = p.publish(ctx, "one", first, "after_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	// New publisher object sees the committed receipt and never appends twice.
	p = appendPublisher{db, c, x, "unit-generation", keys}
	if rev, e := p.publish(ctx, "one", first, ""); e != nil || rev != 2 {
		t.Fatal("lost-ack recovery", rev, e)
	}
	check()
	if err = p.read(ctx, old, 1, wants, false); err != nil {
		t.Fatal("pinned old snapshot", err)
	}
	if _, err = p.publish(ctx, "one", []selectiveDelta{encode("s0", nil)}, ""); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("retry collision admitted", err)
	}
	resurrected := &skewDocument{"a0", "u2", "resurrected", []skewItem{{"active", "ready"}}}
	o.apply(added, -1)
	o.apply(resurrected, 1)
	wants = append(wants, o.counts)
	if _, err = p.publish(ctx, "two", []selectiveDelta{encode(newID, nil), encode("s8", resurrected)}, ""); err != nil {
		t.Fatal(err)
	}
	check()
	old.Rollback()
	appendIntegrity(t, ctx, p, map[string]*skewDocument{"s0": empty, "s8": resurrected, newID: nil})
	withoutKeys := p
	withoutKeys.baseKeys = nil
	if _, e := withoutKeys.publish(ctx, "missing-directory", first, ""); !errors.Is(e, authority.ErrLocatorUnavailable) {
		t.Fatal("directory failure treated as absent base records", e)
	}
	if revision, e := withoutKeys.publish(ctx, "one", first, ""); e != nil || revision != 2 {
		t.Fatal("committed retry unnecessarily needs directory", revision, e)
	}
	for _, bad := range []appendTestKeys{{"s0": -1}, {"s0": 101}, {"s0": 1, "s8": 1}} {
		broken := p
		broken.baseKeys = bad
		if _, e := broken.publish(ctx, "invalid-directory", first, ""); !errors.Is(e, authority.ErrInvariant) {
			t.Fatal("invalid base mapping admitted", bad, e)
		}
	}
	for _, q := range []string{
		"UPDATE lake.append_manifest SET complete=false",
		"UPDATE lake.append_manifest SET fingerprint='wrong'",
		"UPDATE lake.append_manifest SET next_key=next_key-1",
		"INSERT INTO lake.append_manifest SELECT * FROM lake.append_manifest",
		"UPDATE lake.index_coverage SET complete=false",
		"INSERT INTO lake.index_coverage SELECT * FROM lake.index_coverage",
		"DELETE FROM lake.index_coverage",
		"UPDATE lake.index_coverage SET revision=2",
		"UPDATE lake.index_coverage SET fingerprint='wrong'",
		"INSERT INTO lake.source_epochs SELECT * FROM lake.source_epochs",
		"DELETE FROM lake.source_epochs",
		"UPDATE lake.source_epochs SET revision=2",
	} {
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = tx.ExecContext(ctx, q); e != nil {
			t.Fatal(e)
		}
		if e = p.read(ctx, tx, 1, wants, false); e == nil {
			t.Fatal("incomplete coverage admitted", q)
		}
		tx.Rollback()
	}
	if _, err = db.ExecContext(ctx, "UPDATE lake.append_manifest SET versions=?,next_key=first_key+?", appendVersionLimit, appendVersionLimit); err != nil {
		t.Fatal(err)
	}
	if _, err = p.publish(ctx, "over-limit", first, ""); !errors.Is(err, authority.ErrInvalid) {
		t.Fatal("version budget bypass", err)
	}
	if rev, e := p.publish(ctx, "one", first, ""); e != nil || rev != 2 {
		t.Fatal("valid replay refused at capacity", rev, e)
	}
	// Independent admission budgets must refuse new data without appending a
	// receipt or partial rows. Synthetic full counters isolate each guard.
	for _, q := range []string{
		fmt.Sprintf("UPDATE lake.append_manifest SET versions=5,next_key=first_key+5,bytes=%d,elements=4", appendByteLimit),
		fmt.Sprintf("UPDATE lake.append_manifest SET versions=5,next_key=first_key+5,bytes=0,elements=%d", appendElementLimit),
	} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
		if _, err = p.publish(ctx, "over-limit", first, ""); !errors.Is(err, authority.ErrInvalid) {
			t.Fatal("admission budget bypass", err)
		}
		if err = db.QueryRowContext(ctx, "SELECT count(*) FROM lake.append_raw").Scan(&n); err != nil || n != 5 {
			t.Fatal("budget rejection leaked versions", n, err)
		}
	}
}
