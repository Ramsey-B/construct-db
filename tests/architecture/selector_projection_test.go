package architecture

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func TestAuthoritySelectorProjectionCatalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f, l, c := learningFixture(t, ctx)
	p := publisher(t, ctx, f)
	in, _, want := promotionData(t)
	for i := range in {
		in[i].Metadata = json.RawMessage(`{"collection":"assets","account":"a","a/b~":"true"}`)
		in[i].Data = json.RawMessage(strings.TrimSuffix(string(in[i].Data), "}") + `,"other":42}`)
	}
	extras := []records.Input{put("other-account", `{"measurements":[{"value":8}]}`), put("boolean", `{"measurements":[{"value":8}]}`), put("missing", `{"measurements":[{"value":8}]}`)}
	extras[0].Metadata = json.RawMessage(`{"collection":"assets","account":"b","a/b~":"true"}`)
	extras[1].Metadata = json.RawMessage(`{"collection":"assets","account":"a","a/b~":true}`)
	extras[2].Metadata = json.RawMessage(`{"collection":"assets","account":"a"}`)
	mustWrite(t, ctx, f.s, "a", append(append([]records.Input{}, in...), extras...), false, "seed")
	drain(t, ctx, p, "a")
	reader := openLake(t, ctx, f.binding, false)
	selector := authority.MetadataSelector{"collection": "assets", "account": "a", "a/b~": "true"}
	query := func(b authority.QueryBudget, expected []authority.NumericMatch) authority.QueryUsage {
		t.Helper()
		q, err := authority.OpenLearningQuerySession(ctx, reader, "a", b, l)
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		e, err := q.InspectSelector(selector)
		if err != nil {
			t.Fatal(err)
		}
		if !e.PublishedSelectionComplete || e.CollectionCoverageKnown || e.Kind != "metadata_selector" || e.Records != len(expected) {
			t.Fatal("incorrect scope evidence", e)
		}
		e.Selector["account"] = "mutated" // returned evidence must not mutate selection or demand
		got, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781")
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatal("selector oracle", got, expected, err)
		}
		return q.Usage()
	}
	var cold authority.QueryUsage
	for i := 0; i < c.MinUses; i++ {
		cold = query(authority.DefaultQueryBudget(), want)
	}
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, learningWorker(t, ctx, f, l, nil))
	awaitLearning(t, ctx, func() (bool, error) { n, e := manifestCount(ctx, f.lake, "a"); return n == 1, e })
	tiny := authority.DefaultQueryBudget()
	tiny.RawBytes = 1
	tiny.WorkBytes = 1
	hot := query(tiny, want)
	if hot.CatalogHits != 1 || hot.DurableProjectionHits != 1 || hot.RawBytes != 0 || hot.WorkBytes != 0 {
		t.Fatal("warm query loaded raw data", hot)
	}
	// A new path needs raw data; a cached catalog cannot bypass raw-work budgets.
	q, err := authority.OpenLearningQuerySession(ctx, reader, "a", tiny, l)
	if err != nil {
		t.Fatal(err)
	}
	e, err := q.InspectSelector(selector)
	if err != nil {
		t.Fatal(err)
	}
	pad := evidenceField(t, e, `$["pad"]`)
	if _, err = q.AssessKeys(e.ID, e.ID, [][2]string{{pad, pad}}); !errors.Is(err, authority.ErrQueryBudget) {
		t.Fatal("relationship read bypassed budget", err)
	}
	q.Close()
	q, err = authority.OpenLearningQuerySession(ctx, reader, "a", tiny, l)
	if err != nil {
		t.Fatal(err)
	}
	e, err = q.InspectSelector(selector)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = q.NumericMatches(e.ID, evidenceField(t, e, `$["other"]`), "eq", "42"); !errors.Is(err, authority.ErrQueryBudget) {
		t.Fatal("uncached field bypassed raw budget", err)
	}
	q.Close()
	// No partial answers when matching membership exceeds the scope budget.
	small := authority.DefaultQueryBudget()
	small.Records = 7
	q, err = authority.OpenLearningQuerySession(ctx, reader, "a", small, l)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = q.InspectSelector(selector); !errors.Is(err, authority.ErrQueryBudget) {
		t.Fatal("truncated selector accepted", err)
	}
	q.Close()
	// Empty scopes are complete as stored, not claims about the upstream inventory.
	q, err = authority.OpenLearningQuerySession(ctx, reader, "other", tiny, l)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := q.InspectSelector(selector)
	if err != nil || empty.Records != 0 || !empty.PublishedSelectionComplete || empty.CollectionCoverageKnown {
		t.Fatal(empty, err)
	}
	q.Close()
	// Pin before membership changes, then check old cached results afterwards.
	pinned, err := authority.OpenLearningQuerySession(ctx, openLake(t, ctx, f.binding, false), "a", tiny, l)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	old, err := pinned.InspectSelector(selector)
	if err != nil {
		t.Fatal(err)
	}
	added := in[0]
	added.RecordID = "8"
	receipt := mustWrite(t, ctx, f.s, "a", []records.Input{added}, false, "add")
	if _, err = f.s.WaitPublished(ctx, "a", receipt.Token); err != nil {
		t.Fatal(err)
	}
	nine := append(append([]authority.NumericMatch{}, want...), authority.NumericMatch{ID: "8", Revision: 1, Ordinals: []int{1}})
	next := query(authority.DefaultQueryBudget(), nine)
	if next.CatalogHits != 0 || next.DurableProjectionHits != 0 {
		t.Fatal("new membership used stale cache", next)
	}
	for i := 1; i < c.MinUses; i++ {
		query(authority.DefaultQueryBudget(), nine)
	}
	awaitLearning(t, ctx, func() (bool, error) {
		var n int
		err := f.lake.QueryRowContext(ctx, `SELECT coalesce(max(records),0) FROM lake.projection_manifests WHERE tenant='a'`).Scan(&n)
		return n == 9, err
	})
	query(tiny, nine)
	got, err := pinned.NumericMatches(old.ID, evidenceField(t, old, `$["measurements"][*]["value"]`), "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("pinned membership changed", got, err)
	}
	pinned.Close()
	// Metadata-only replacement moves a record out; raw hash alone is not enough.
	moved := in[0]
	moved.Metadata = json.RawMessage(`{"collection":"assets","account":"b","a/b~":"true"}`)
	receipt = mustWrite(t, ctx, f.s, "a", []records.Input{moved}, false, "move")
	if _, err = f.s.WaitPublished(ctx, "a", receipt.Token); err != nil {
		t.Fatal(err)
	}
	if u := query(authority.DefaultQueryBudget(), nine[1:]); u.CatalogHits != 0 {
		t.Fatal("metadata move did not invalidate catalog")
	}
	receipt = mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "1"}}, true, "delete")
	if _, err = f.s.WaitPublished(ctx, "a", receipt.Token); err != nil {
		t.Fatal(err)
	}
	query(authority.DefaultQueryBudget(), nine[2:])
	var demands int
	if err = postgres(t).QueryRowContext(ctx, "SELECT count(*) FROM "+f.ns+".projection_workload WHERE tenant='a'").Scan(&demands); err != nil || demands != 1 {
		t.Fatal("membership fragmented selector demand", demands, err)
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Logf("selector_catalog cold=%+v warm=%+v", cold, hot)
}

func TestAuthorityProjectionCatalogMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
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
	done := startSupervisor(worker, learningWorker(t, ctx, f, l, nil))
	defer stop()
	awaitLearning(t, ctx, func() (bool, error) { n, e := manifestCount(ctx, f.lake, "a"); return n == 1, e })
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// Reconstruct the previous optional format with its existing typed artifact.
	_, err := f.lake.ExecContext(ctx, `ALTER TABLE lake.projection_manifests DROP COLUMN scope_key;
ALTER TABLE lake.projection_manifests DROP COLUMN catalog;
ALTER TABLE lake.projection_manifests DROP COLUMN catalog_hash;
ALTER TABLE lake.projection_manifests DROP COLUMN source_bytes;
UPDATE lake.projection_format SET version=1`)
	if err != nil {
		t.Fatal(err)
	}
	if q, err := authority.OpenLearningQuerySession(ctx, reader, "a", authority.DefaultQueryBudget(), l); err == nil {
		q.Close()
		t.Fatal("old format accepted without migration")
	}
	for i := 0; i < 2; i++ {
		if err = authority.MigrateLakeProjectionCatalog(ctx, f.lake, f.binding); err != nil {
			t.Fatal(err)
		}
	}
	legacy := learningQuery(t, ctx, reader, l, "a", ids, want)
	if legacy.CatalogHits != 0 || legacy.DurableProjectionHits != 1 {
		t.Fatal("migration lost old typed artifact", legacy)
	}
	for i := 1; i < c.MinUses; i++ {
		learningQuery(t, ctx, reader, l, "a", ids, want)
	}
	worker, stop = context.WithCancel(ctx)
	defer stop()
	done = startSupervisor(worker, learningWorker(t, ctx, f, l, nil))
	awaitLearning(t, ctx, func() (bool, error) {
		var n int
		err := f.lake.QueryRowContext(ctx, `SELECT count(*) FROM lake.projection_manifests WHERE catalog IS NOT NULL`).Scan(&n)
		return n == 1, err
	})
	if u := learningQuery(t, ctx, reader, l, "a", ids, want); u.CatalogHits != 1 || u.RawBytes != 0 {
		t.Fatal("legacy artifact not enriched automatically", u)
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err = f.lake.ExecContext(ctx, `UPDATE lake.projection_manifests SET catalog_hash='damaged'`); err != nil {
		t.Fatal(err)
	}
	q, err := authority.OpenLearningQuerySession(ctx, reader, "a", authority.DefaultQueryBudget(), l)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if _, err = q.Inspect(ids); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("damaged catalog accepted", err)
	}
}
