package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestProjectionHintsBoundedAndScoped(t *testing.T) {
	var h projectionHints
	p := projectionProbe{side: "left", snapshot: TableSnapshot{TableUUID: "table", MetadataLocation: "metadata", SnapshotID: 1}, columns: []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}}
	calls := 0
	load := func(projectionProbe) (bool, error) { calls++; return true, nil }
	check := func(tenant string, p projectionProbe) {
		t.Helper()
		got, err := h.coverage(context.Background(), tenant, []projectionProbe{p}, load)
		if err != nil || !got[p.side] {
			t.Fatal(got, err)
		}
	}
	check("t", p)
	check("t", p)
	if calls != 1 {
		t.Fatal("hint miss", calls)
	}
	check("other", p)
	for _, change := range []func(*projectionProbe){func(p *projectionProbe) { p.snapshot.TableUUID = "other" }, func(p *projectionProbe) { p.snapshot.MetadataLocation = "new" }, func(p *projectionProbe) { p.snapshot.SnapshotID++ }, func(p *projectionProbe) { p.validateTypes = true }, func(p *projectionProbe) {
		p.columns = []scalarProjection{{Alias: "p_0001", Path: []string{"other"}, Type: "integer"}}
	}} {
		next := p
		change(&next)
		before := calls
		check("t", next)
		if calls != before+1 {
			t.Fatal("scope collision")
		}
	}
	for i := 0; i < maxProjectionHints+1; i++ {
		next := p
		next.snapshot.MetadataLocation = fmt.Sprint(i)
		check("t", next)
	}
	if h.count != maxProjectionHints {
		t.Fatal("unbounded hints", h.count)
	}
	before := calls
	check("t", p)
	if calls != before+1 {
		t.Fatal("oldest hint not evicted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := h.coverage(ctx, "t", []projectionProbe{p}, load); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var misses projectionHints
	for i := 0; i < 2; i++ {
		_, err := misses.coverage(context.Background(), "t", []projectionProbe{p}, func(projectionProbe) (bool, error) { return false, nil })
		if err != nil {
			t.Fatal(err)
		}
	}
	if misses.count != 0 {
		t.Fatal("negative coverage cached")
	}
	_, err := misses.coverage(context.Background(), "t", []projectionProbe{p}, func(projectionProbe) (bool, error) { return false, ErrEvidence })
	if !errors.Is(err, ErrEvidence) || misses.count != 0 {
		t.Fatal("error cached", err)
	}
}

func TestCachedSubtreeHintStillChecksEveryRow(t *testing.T) {
	db := stageTestDB(t)
	if _, err := db.Exec("ALTER TABLE input ADD COLUMN p_0001 VARCHAR; ALTER TABLE input ADD COLUMN p_0001_s INTEGER; ALTER TABLE input ADD COLUMN p_0001_h VARCHAR"); err != nil {
		t.Fatal(err)
	}
	p := subtreeLayout(t)
	var hints projectionHints
	probe := projectionProbe{side: "left", columns: []scalarProjection{p}}
	if _, err := hints.coverage(context.Background(), "t", []projectionProbe{probe}, func(projectionProbe) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []string{"UPDATE input SET p_0001_s=0", "UPDATE input SET p_0001_s=NULL", "UPDATE input SET p_0001_h='bad'", "UPDATE input SET revision=2", "UPDATE input SET p_0001='{}'", "INSERT INTO input SELECT * FROM input"} {
		subtreeInput(t, db, p)
		if _, err := db.Exec(mutation); err != nil {
			t.Fatal(err)
		}
		ready, err := hints.coverage(context.Background(), "t", []projectionProbe{probe}, func(projectionProbe) (bool, error) { t.Fatal("cached hint unexpectedly missed"); return false, nil })
		if err != nil {
			t.Fatal(err)
		}
		q, cut, plan := subtreeCompiled(t, p, ready["left"], "count")
		out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
		if !errors.Is(err, ErrQueryCoverage) || out.Complete {
			t.Fatal("hint bypassed validation", mutation, out, err)
		}
		var tables int
		if err := db.QueryRow("SELECT count(*) FROM duckdb_tables() WHERE temporary AND table_name LIKE 'lake_query_stage_%'").Scan(&tables); err != nil || tables != 0 {
			t.Fatal("stage leaked", tables, err)
		}
	}
}

func TestSubtreeStageCancellationCleanup(t *testing.T) {
	db := stageTestDB(t)
	if _, err := db.Exec("ALTER TABLE input ADD COLUMN p_0001 VARCHAR; ALTER TABLE input ADD COLUMN p_0001_s INTEGER; ALTER TABLE input ADD COLUMN p_0001_h VARCHAR"); err != nil {
		t.Fatal(err)
	}
	p := subtreeLayout(t)
	subtreeInput(t, db, p)
	for _, phase := range []string{"source_stage", "source_check", "matching"} {
		t.Run(phase, func(t *testing.T) {
			q, cut, plan := subtreeCompiled(t, p, true, "count")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
				if e.Phase == phase && (phase == "source_stage" && e.End || phase != "source_stage" && !e.End) {
					cancel()
				}
			})
			out, err := executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{10, 1 << 20})
			if err == nil || out.Complete {
				t.Fatal("cancelled stage accepted", out, err)
			}
			assertNoQueryStages(t, db)
			out, err = executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
			if err != nil || !out.Complete || out.Count != 1 {
				t.Fatal("reader reuse after cancellation", out, err)
			}
			assertNoQueryStages(t, db)
		})
	}
}
