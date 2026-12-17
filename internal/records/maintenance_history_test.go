package records

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestMaintenanceHistoryPreservesTotalsAndRetry(t *testing.T) {
	path, inputs, seed := reclamationFixture(t)
	s, err := OpenWithOptions(context.Background(), path, OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	before, err := s.maintenanceStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if before.CompletedJobs != 1 {
		t.Fatal(before)
	}
	stop := errors.New("rollback")
	if err = s.pruneMaintenanceHistory(context.Background(), 0, func() error { return stop }); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	after, err := s.maintenanceStatus(context.Background())
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("rollback changed totals", err)
	}
	if err = s.pruneMaintenanceHistory(context.Background(), 0, nil); err != nil {
		t.Fatal(err)
	}
	after, err = s.maintenanceStatus(context.Background())
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("pruning changed totals", before, after, err)
	}
	for _, table := range []string{"maintenance_jobs", "maintenance_inputs", "maintenance_gc", "maintenance_rows"} {
		var count int
		if err = s.db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 0 {
			t.Fatal(table, count, err)
		}
	}
	var retired int
	if err = s.db.QueryRow("SELECT count(*) FROM flush_batches WHERE state='retired'").Scan(&retired); err != nil || retired != 0 {
		t.Fatal(retired, err)
	}
	replay, err := s.Write(context.Background(), "t", inputs, false, "seed")
	if err != nil || !reflect.DeepEqual(seed, replay) {
		t.Fatal("retry changed", err)
	}
	countPlan(t, s, planCount(nil), 16)
	countPlan(t, s, numericPlan(t, s, `$["exact"]`, "eq", "0.123456789123456781"), 14)
	if err = s.pruneMaintenanceHistory(context.Background(), 0, nil); err != nil {
		t.Fatal(err)
	}
	again, _ := s.maintenanceStatus(context.Background())
	if !reflect.DeepEqual(before, again) {
		t.Fatal("double counted totals")
	}
}

func TestMaintenanceHistoryProtectsUnacknowledgedAndReferenced(t *testing.T) {
	for _, mutation := range []string{
		"UPDATE maintenance_gc SET done=false",
		"DELETE FROM maintenance_gc WHERE suffix='.parquet'",
		"UPDATE flush_batches SET state='published' WHERE state='retired'",
		"UPDATE maintenance_jobs SET state='cleanup'",
	} {
		t.Run(mutation, func(t *testing.T) {
			path, _, _ := reclamationFixture(t)
			s, err := OpenWithOptions(context.Background(), path, OpenOptions{QueryReadMode: "parquet"})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err = s.db.Exec(mutation); err != nil {
				t.Fatal(err)
			}
			if err = s.pruneMaintenanceHistory(context.Background(), 0, nil); err != nil {
				t.Fatal(err)
			}
			var count int
			if err = s.db.QueryRow("SELECT count(*) FROM maintenance_jobs").Scan(&count); err != nil || count != 1 {
				t.Fatal("unsafe history pruned", count, err)
			}
		})
	}
}

func TestMaintenanceHistoryBoundedPassAndAutomaticPruning(t *testing.T) {
	s := newStore(t)
	// Fully acknowledged synthetic terminal jobs; no object deletion is involved.
	for i := 0; i < 150; i++ {
		id := fmt.Sprintf("history-%03d", i)
		if _, err := s.db.Exec(strings.ReplaceAll(`INSERT INTO maintenance_jobs VALUES(?, 't', '', 'complete',0,0,1,2,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z');
INSERT INTO maintenance_inputs VALUES(?,?);
INSERT INTO flush_batches VALUES(?,'t',0,'','retired',?,?);
INSERT INTO maintenance_gc VALUES(?,?,'','.manifest.json',true),(?,?,'','.parquet',true),(?,?,'','.jsonl.zst',true)`, "?", literal(id))); err != nil {
			t.Fatal(err)
		}
	}
	cfg := maintenanceConfig(t)
	for _, want := range []int{134, 128, 128} {
		if err := s.Maintain(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := s.db.QueryRow("SELECT count(*) FROM maintenance_jobs").Scan(&count); err != nil || count != want {
			t.Fatal(count, want, err)
		}
		st, err := s.maintenanceStatus(context.Background())
		if err != nil || st.CompletedJobs != 150 || st.ExpiredRevisions != 150 || st.DeletedObjects != 450 {
			t.Fatal(st, err)
		}
	}
}
