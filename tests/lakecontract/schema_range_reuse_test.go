package lakecontract

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeRangeContributionReuse(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated metadata database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("range-reuse-%d", time.Now().UnixNano())
	repo, _ := schemapg.New(db, namespace)
	if err := repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	units := []schemacatalog.SourceUnit{{ID: strings.Repeat("1", 64), Version: schemacatalog.UnitDigest("stable"), MaxRecords: 1}, {ID: strings.Repeat("2", 64), Version: schemacatalog.UnitDigest("old"), MaxRecords: 1}}
	limits := jsonprofile.DefaultLimits()
	var revision int64
	cut := 0
	begin := func(collection jsonprofile.Collection, units []schemacatalog.SourceUnit, limits jsonprofile.Limits) (schemacatalog.RangeBuild, schemacatalog.RangeWork) {
		t.Helper()
		cut++
		proof, err := schemacatalog.NewRangeContributions(units)
		if err != nil {
			t.Fatal(err)
		}
		source := jsonprofile.Source{Collection: collection, Slice: "current", Snapshot: fmt.Sprint(cut)}
		expected := revision
		if collection != c {
			expected = 0
		}
		b, err := repo.BeginRanges(ctx, expected, source, limits, proof.Inventory(), len(units))
		if err != nil {
			t.Fatal(err)
		}
		w, found, err := repo.NextRange(ctx, b)
		if err != nil || !found {
			t.Fatal("range missing", err)
		}
		w.Contributions = proof
		return b, w
	}
	save := func(b schemacatalog.RangeBuild, w schemacatalog.RangeWork, raw ...string) schemacatalog.RangeWork {
		t.Helper()
		w.Unit++
		source, err := schemacatalog.RangeAggregateSource(b, w)
		if err != nil {
			t.Fatal(err)
		}
		p, err := jsonprofile.NewRange(source, b.Limits, w.Range)
		if err != nil {
			t.Fatal(err)
		}
		for _, body := range raw {
			if err = p.Observe([]byte(body)); err != nil {
				t.Fatal(err)
			}
		}
		e, err := p.Evidence("")
		if err != nil {
			t.Fatal(err)
		}
		w.Checkpoint, err = e.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		w.Evidence = w.Checkpoint.Bytes()
		if err = repo.SaveRange(ctx, b, w.Unit-1, w); err != nil {
			t.Fatal(err)
		}
		w.Revision++
		return w
	}
	b, w := begin(c, units, limits)
	w = save(b, w, `{"a":1}`)
	w = save(b, w, `{"a":1}`, `{"a":2,"old":true}`)
	if err := repo.StageRange(ctx, b, w); err != nil {
		t.Fatal(err)
	}
	oldBuild, oldWork := b, w
	// A staged root survives both repository restart and source change. It is
	// reusable evidence, never a current schema until this new build publishes.
	repo, _ = schemapg.New(db, namespace)
	b, w = begin(c, units, limits)
	w, hit, err := repo.RestoreRange(ctx, b, w)
	if err != nil || !hit || w.Unit != 2 {
		t.Fatal("staged root not restored", hit, err)
	}
	if _, err = repo.PublishRanges(ctx, b); !errors.Is(err, schemacatalog.ErrPending) {
		t.Fatal("restored root bypassed staging", err)
	}
	if err = repo.StageRange(ctx, oldBuild, oldWork); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale build accepted", err)
	}
	changed := append([]schemacatalog.SourceUnit(nil), units...)
	changed[1].Version = schemacatalog.UnitDigest("replacement")
	b, w = begin(c, changed, limits)
	before := w
	w, hit, err = repo.RestoreRange(ctx, b, w)
	if err != nil || !hit || w.Unit != 1 {
		t.Fatal("changed suffix did not retain only stable prefix", w.Unit, hit, err)
	}
	if _, _, err = repo.RestoreRange(ctx, b, before); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale revision restored twice", err)
	}
	if err = repo.StageRange(ctx, b, w); err == nil {
		t.Fatal("missing suffix staged")
	}
	w = save(b, w, `{"a":1}`, `{"a":9,"new":true}`)
	if err = repo.StageRange(ctx, b, w); err != nil {
		t.Fatal(err)
	}
	if err = repo.VerifyRangePopulation(ctx, b, 2); err != nil {
		t.Fatal(err)
	}
	g, err := repo.PublishRanges(ctx, b)
	if err != nil || g.Profile.RecordsSeen != 2 {
		t.Fatal("new complete source not published", err)
	}
	revision = g.Revision
	page, err := repo.Search(ctx, c, schemacatalog.Search{Revision: revision, Limit: 16})
	if err != nil {
		t.Fatal(err)
	}
	oldFound, newFound := false, false
	for _, f := range page.Fields {
		oldFound = oldFound || f.Path == `$["old"]`
		newFound = newFound || f.Path == `$["new"]`
	}
	if oldFound || !newFound {
		t.Fatal("replacement retained deleted fields", oldFound, newFound)
	}
	// Removing the suffix can reuse precisely the remaining prefix.
	b, w = begin(c, units[:1], limits)
	w, hit, err = repo.RestoreRange(ctx, b, w)
	if err != nil || !hit || w.Unit != 1 {
		t.Fatal("remaining prefix missed", err)
	}
	// Removing the FIRST unit must not reuse the former two-unit aggregate.
	b, w = begin(c, units[1:], limits)
	if _, hit, err = repo.RestoreRange(ctx, b, w); err != nil || hit {
		t.Fatal("missing contribution reused", hit, err)
	}
	other := c
	other.TenantID = "other"
	b, w = begin(other, units, limits)
	if _, hit, err = repo.RestoreRange(ctx, b, w); err != nil || hit {
		t.Fatal("tenant leak", hit, err)
	}
	other = c
	other.CollectionID = "other"
	b, w = begin(other, units, limits)
	if _, hit, err = repo.RestoreRange(ctx, b, w); err != nil || hit {
		t.Fatal("collection leak", hit, err)
	}
	smaller := limits
	smaller.Fields--
	b, w = begin(c, units, smaller)
	if _, hit, err = repo.RestoreRange(ctx, b, w); err != nil || hit {
		t.Fatal("changed limits reused", hit, err)
	}
	b, w = begin(c, units, limits)
	if err = repo.SplitRange(ctx, b, w, `$["a"]`); err != nil {
		t.Fatal(err)
	}
	split, found, err := repo.NextRange(ctx, b)
	if err != nil || !found {
		t.Fatal(err)
	}
	split.Contributions = w.Contributions
	if _, hit, err = repo.RestoreRange(ctx, b, split); err != nil || hit {
		t.Fatal("different field interval reused", hit, err)
	}
	if _, _, err = repo.RestoreRange(ctx, b, w); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("removed range restored", err)
	}
	// Even valid canonical evidence copied under another prefix key is rejected.
	// Assert the validation error specifically, not the subsequent stale-build CAS.
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.range_aggregates SET evidence=(SELECT evidence FROM json_schema.range_aggregates WHERE namespace=$1 AND units=1 LIMIT 1) WHERE namespace=$1 AND units=2`, namespace); err != nil {
		t.Fatal(err)
	}
	probe := schemacatalog.RangeWork{ID: oldWork.ID, Revision: 1, Contributions: oldWork.Contributions}
	if _, _, err = repo.RestoreRange(ctx, oldBuild, probe); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("wrong-prefix evidence accepted", err)
	}
	// Corrupt only this isolated test namespace; malformed persisted bytes must
	// also fail validation before attempting to mutate work.
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.range_aggregates SET evidence=$2 WHERE namespace=$1`, namespace, []byte(`{"broken":true}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err = repo.RestoreRange(ctx, oldBuild, probe); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("corrupt cache accepted")
	}
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.range_aggregates SET touched=clock_timestamp()-interval '2 days' WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	if err = repo.PruneFieldState(ctx); err != nil {
		t.Fatal(err)
	}
	var remaining int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.range_aggregates WHERE namespace=$1`, namespace).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatal("expired cache not reclaimed", remaining, err)
	}
	if _, hit, err = repo.RestoreRange(ctx, b, split); err != nil || hit {
		t.Fatal("eviction did not produce a safe miss", hit, err)
	}
	current, err := repo.Load(ctx, c)
	if err != nil || current.Revision != revision || current.Profile.Source != g.Profile.Source {
		t.Fatal("cache cleanup changed current schema", err)
	}
	// Cache admission is bounded independently of authoritative work. Synthetic
	// pressure rows have unrelated keys: they are never eligible reuse evidence.
	b, w = begin(c, units[:1], limits)
	w = save(b, w, `{"a":1}`)
	var scope string
	if err = db.QueryRowContext(ctx, `SELECT scope FROM json_schema.range_aggregates WHERE namespace=$1 LIMIT 1`, namespace).Scan(&scope); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO json_schema.range_aggregates(namespace,scope,cache_key,units,evidence,touched) SELECT $1,$2,'pressure-'||i,1,convert_to('x','UTF8'),clock_timestamp()-interval '1 hour' FROM generate_series(1,$3) i`, namespace, scope, schemapg.RangeAggregateCacheEntries-1); err != nil {
		t.Fatal(err)
	}
	fresh := append([]schemacatalog.SourceUnit(nil), units[:1]...)
	fresh[0].Version = schemacatalog.UnitDigest("count-pressure")
	b, w = begin(c, fresh, limits)
	w = save(b, w, `{"a":2}`)
	var encodedBytes int64
	checkBudget := func() {
		t.Helper()
		if err = db.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(octet_length(evidence)),0) FROM json_schema.range_aggregates WHERE namespace=$1`, namespace).Scan(&remaining, &encodedBytes); err != nil || remaining > schemapg.RangeAggregateCacheEntries || encodedBytes > schemapg.RangeAggregateCacheBytes {
			t.Fatal("cache admission exceeded budget", remaining, encodedBytes, err)
		}
	}
	checkBudget()
	if remaining != schemapg.RangeAggregateCacheEntries {
		t.Fatal("count pressure did not replace one entry", remaining)
	}
	// Both successful byte-pressure eviction and declined admission must leave
	// the actual range checkpoint usable after repository restart.
	for _, decline := range []bool{false, true} {
		if _, err = db.ExecContext(ctx, `DELETE FROM json_schema.range_aggregates WHERE namespace=$1`, namespace); err != nil {
			t.Fatal(err)
		}
		if decline {
			if _, err = db.ExecContext(ctx, `INSERT INTO json_schema.range_aggregates(namespace,scope,cache_key,units,evidence,touched) VALUES($1,$2,'tiny',1,convert_to('x','UTF8'),clock_timestamp()-interval '2 hours')`, namespace, scope); err != nil {
				t.Fatal(err)
			}
		}
		lastSize := schemapg.RangeAggregateCacheBytes / 2
		if decline {
			lastSize--
		}
		if _, err = db.ExecContext(ctx, `INSERT INTO json_schema.range_aggregates(namespace,scope,cache_key,units,evidence) VALUES($1,$2,'large-a',1,convert_to(repeat('x',$3),'UTF8')),($1,$2,'large-b',1,convert_to(repeat('x',$4),'UTF8'))`, namespace, scope, schemapg.RangeAggregateCacheBytes/2, lastSize); err != nil {
			t.Fatal(err)
		}
		fresh[0].Version = schemacatalog.UnitDigest(fmt.Sprint("byte-pressure-", decline))
		b, w = begin(c, fresh, limits)
		w = save(b, w, `{"a":3}`)
		checkBudget()
		if decline && (remaining != 3 || encodedBytes != schemapg.RangeAggregateCacheBytes) {
			t.Fatal("admission should have declined without eviction", remaining, encodedBytes)
		}
		if !decline && remaining != 2 {
			t.Fatal("byte-pressure eviction missing", remaining)
		}
		repo, _ = schemapg.New(db, namespace)
		resumed, found, e := repo.NextRange(ctx, b)
		if e != nil || !found || resumed.Unit != 1 {
			t.Fatal("cache pressure lost durable checkpoint", e)
		}
		resumed.Contributions = w.Contributions
		if err = repo.StageRange(ctx, b, resumed); err != nil {
			t.Fatal("cache pressure prevented staging", err)
		}
	}
	t.Log("exact full/prefix reuse, restart, changed/deleted contribution, missing suffix, tenant/collection/limits/range isolation, stale revision/build, corruption and expiry guards pass")
	t.Log("128-entry / 16-MiB admission: one-entry eviction or safe bypass; durable checkpoints and staging survive pressure and restart")
}
