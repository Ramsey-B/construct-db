package lakerecords

import (
	"context"
	"errors"
	"testing"
)

func TestColdSubtreeCoverageSharesStage(t *testing.T) {
	db := stageTestDB(t)
	if _, err := db.Exec("ALTER TABLE input ADD COLUMN p_0001 VARCHAR; ALTER TABLE input ADD COLUMN p_0001_s INTEGER; ALTER TABLE input ADD COLUMN p_0001_h VARCHAR"); err != nil {
		t.Fatal(err)
	}
	p := subtreeLayout(t)
	probe := projectionProbe{side: "left", columns: []scalarProjection{p}}
	for _, mode := range []string{"count", "sum", "records"} {
		m, _ := subtreeInput(t, db, p)
		owner := querySQL{stagedSources: map[string]string{}}
		stage, ready, err := stageSubtreeCoverage(context.Background(), db, probe, "input", nil, &owner)
		if err != nil || !ready {
			t.Fatal(stage, ready, err)
		}
		q, cut, plan := subtreeCompiled(t, p, ready, mode, stage)
		for _, check := range q.checks {
			if check.stage {
				t.Fatal("cold coverage caused a second compact scan")
			}
		}
		out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
		if err != nil || !out.Complete || out.Count != 1 {
			t.Fatal(mode, out, err)
		}
		if mode == "sum" && (out.Sum == nil || *out.Sum != "9007199254740993") {
			t.Fatal(out)
		}
		if mode == "records" && (len(out.Records) != 1 || out.Records[0].Raw != string(m.Raw)) {
			t.Fatal(out)
		}
		if err = owner.cleanupStages(db); err != nil {
			t.Fatal(err)
		}
		assertNoQueryStages(t, db)
	}
	for _, mutation := range []string{
		"UPDATE input SET p_0001_h='bad'", "UPDATE input SET revision=2", "UPDATE input SET p_0001='{}'",
		"UPDATE input SET tenant_id='other'", "UPDATE input SET deleted=true", "UPDATE input SET p_0001_s=9",
		"INSERT INTO input SELECT * FROM input",
	} {
		subtreeInput(t, db, p)
		if _, err := db.Exec(mutation); err != nil {
			t.Fatal(err)
		}
		owner := querySQL{stagedSources: map[string]string{}}
		stage, ready, err := stageSubtreeCoverage(context.Background(), db, probe, "input", nil, &owner)
		if err != nil || !ready {
			t.Fatal("routing is not validation", mutation, err)
		}
		q, cut, plan := subtreeCompiled(t, p, ready, "count", stage)
		out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
		if !errors.Is(err, ErrQueryCoverage) || out.Complete {
			t.Fatal("cold stage bypassed proof", mutation, out, err)
		}
		if err = owner.cleanupStages(db); err != nil {
			t.Fatal(err)
		}
		assertNoQueryStages(t, db)
	}
	for _, state := range []string{"0", "NULL"} {
		subtreeInput(t, db, p)
		if _, err := db.Exec("UPDATE input SET p_0001_s=" + state + ",p_0001=NULL,p_0001_h=NULL"); err != nil {
			t.Fatal(err)
		}
		owner := querySQL{stagedSources: map[string]string{}}
		stage, ready, err := stageSubtreeCoverage(context.Background(), db, probe, "input", nil, &owner)
		if err != nil || ready || stage != "" {
			t.Fatal("missing coverage must retain raw fallback", ready, err)
		}
		assertNoQueryStages(t, db)
		q, cut, plan := subtreeCompiled(t, p, false, "sum")
		out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
		if err != nil || !out.Complete || out.Sum == nil || *out.Sum != "9007199254740993" {
			t.Fatal("raw fallback", out, err)
		}
		assertNoQueryStages(t, db)
	}
}

func TestColdSubtreeStageCancellationCleanup(t *testing.T) {
	db := stageTestDB(t)
	if _, err := db.Exec("ALTER TABLE input ADD COLUMN p_0001 VARCHAR; ALTER TABLE input ADD COLUMN p_0001_s INTEGER; ALTER TABLE input ADD COLUMN p_0001_h VARCHAR"); err != nil {
		t.Fatal(err)
	}
	p := subtreeLayout(t)
	subtreeInput(t, db, p)
	for _, after := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
			if e.Phase == "projection_stage" && e.End == after {
				cancel()
			}
		})
		owner := querySQL{stagedSources: map[string]string{}}
		_, ready, err := stageSubtreeCoverage(ctx, db, projectionProbe{side: "left", columns: []scalarProjection{p}}, "input", nil, &owner)
		cancel()
		if err == nil || ready {
			t.Fatal("cancelled preparation accepted", err)
		}
		if err = owner.cleanupStages(db); err != nil {
			t.Fatal(err)
		}
		assertNoQueryStages(t, db)
	}
}
