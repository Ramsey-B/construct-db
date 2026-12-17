package records

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func reclaimOwner(t *testing.T) *ManagedCatalog {
	t.Helper()
	path, _, _ := reclamationFixture(t)
	m, err := OpenManagedCatalog(context.Background(), path, OpenOptions{QueryReadMode: "parquet"}, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	// Grow then drop a disposable table, leaving measurable reusable blocks.
	if _, err = m.Store.db.Exec(`CREATE TABLE reclaim_padding AS SELECT sha256(i::VARCHAR) AS value FROM range(300000) t(i); CHECKPOINT; DROP TABLE reclaim_padding; CHECKPOINT;`); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestPeriodicCatalogReclaimQuiescesAndPreservesStore(t *testing.T) {
	m := reclaimOwner(t)
	s := m.Store
	old := s.catalogPath
	paused, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- m.reclaim(context.Background(), ReclamationConfig{}, func(stage string) error {
			if stage == "source-closed" {
				close(paused)
				<-release
			}
			return nil
		})
	}()
	<-paused
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err := s.Get(ctx, "t", "0")
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		<-done
		t.Fatal("query crossed quiescence", err)
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if m.Store != s || s.catalogPath == old {
		t.Fatal("store identity or generation incorrect")
	}
	if _, err = os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("retired source still present", err)
	}
	countPlan(t, s, planCount(nil), 16)
	countPlan(t, s, numericPlan(t, s, `$["exact"]`, "eq", "0.123456789123456781"), 14)
	f := fieldsByPath(t, s, "t")
	countPlan(t, s, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"][*]["name"]`].ParentArrayID, Where: &Predicate{And: []*Predicate{leaf(f[`$["items"][*]["name"]`], "eq", `"A"`), leaf(f[`$["items"][*]["role"]`], "eq", `"Admin"`)}}}}), 0)
	put(t, s, "t", "after-switch", `{"n":7}`)
	path := m.legacy
	m.Close()
	reopened, err := OpenManagedCatalog(context.Background(), path, m.opts, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err = reopened.Store.Get(context.Background(), "t", "after-switch"); err != nil {
		t.Fatal(err)
	}
}

func TestPeriodicCatalogDeclineCooldownAndRecovery(t *testing.T) {
	m := reclaimOwner(t)
	old := m.Store.catalogPath
	cfg := ReclamationConfig{MinSavingsPercent: 100, Cooldown: time.Hour}
	if err := m.Reclaim(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if m.Store.catalogPath != old {
		t.Fatal("activated without required savings")
	}
	entries, err := os.ReadDir(m.root)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "catalog-copy-") {
			t.Fatal("declined copy leaked")
		}
	}
	if err = m.reclaim(context.Background(), cfg, func(string) error { t.Fatal("cooldown ignored"); return nil }); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("injected error")
	for _, stage := range []string{"source-closed", "copy-journaled", "selector-renamed"} {
		err = m.reclaim(context.Background(), ReclamationConfig{}, func(point string) error {
			if point == stage {
				return stop
			}
			return nil
		})
		if !errors.Is(err, stop) {
			t.Fatal(stage, err)
		}
		countPlan(t, m.Store, planCount(nil), 16)
	}
}

func TestPeriodicCatalogProcessExit(t *testing.T) {
	if stage := os.Getenv("TEST_RECLAIM_OWNER_EXIT"); stage != "" {
		m, err := OpenManagedCatalog(context.Background(), os.Getenv("TEST_RECLAIM_OWNER_PATH"), OpenOptions{QueryReadMode: "parquet"}, false)
		if err != nil {
			t.Fatal(err)
		}
		err = m.reclaim(context.Background(), ReclamationConfig{}, func(point string) error {
			if point == stage {
				os.Exit(29)
			}
			return nil
		})
		m.Close()
		t.Fatal("exit stage not reached", err)
	}
	for _, stage := range []string{"copy-journaled", "selector-renamed", "retired-files-removed", "retirement-synced"} {
		t.Run(stage, func(t *testing.T) {
			m := reclaimOwner(t)
			path := m.legacy
			m.Close()
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(exe, "-test.run=^TestPeriodicCatalogProcessExit$")
			cmd.Env = append(os.Environ(), "TEST_RECLAIM_OWNER_EXIT="+stage, "TEST_RECLAIM_OWNER_PATH="+path)
			if raw, e := cmd.CombinedOutput(); e == nil || cmd.ProcessState.ExitCode() != 29 {
				t.Fatalf("%s %v", raw, e)
			}
			m, err = OpenManagedCatalog(context.Background(), path, OpenOptions{QueryReadMode: "parquet"}, false)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if (m.Store.catalogPath == path) != (stage == "copy-journaled") {
				t.Fatal("wrong recovered generation")
			}
			countPlan(t, m.Store, planCount(nil), 16)
			if _, err = os.Stat(filepath.Join(m.root, "RETIRE")); !os.IsNotExist(err) {
				t.Fatal("journal not completed", err)
			}
			put(t, m.Store, "t", "post-crash", `{"n":8}`)
		})
	}
}

func TestCatalogRetirementRejectsUnexpectedFiles(t *testing.T) {
	m := reclaimOwner(t)
	err := m.reclaim(context.Background(), ReclamationConfig{}, func(point string) error {
		if point == "copy-journaled" {
			entries, e := os.ReadDir(m.root)
			if e != nil {
				return e
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), "catalog-copy-") {
					return os.WriteFile(filepath.Join(m.root, entry.Name(), "unrelated"), []byte("preserve"), 0600)
				}
			}
		}
		return nil
	})
	// Candidate became active, so its extra file is untouched. Force a savings-
	// declined next copy separately; unknown/orphan directories are never scanned away.
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(filepath.Dir(m.Store.catalogPath), "unrelated")); err != nil {
		t.Fatal(err)
	}
	// When this generation is retired, the unexpected entry must block cleanup.
	if err = m.reclaim(context.Background(), ReclamationConfig{}, nil); err == nil {
		// An equal/larger copy may be declined and leave this generation active.
		if _, err = os.Stat(filepath.Join(filepath.Dir(m.Store.catalogPath), "unrelated")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPeriodicCatalogUnrecoverableSelectionFailsClosed(t *testing.T) {
	m := reclaimOwner(t)
	old := m.Store.catalogPath
	err := m.reclaim(context.Background(), ReclamationConfig{}, func(point string) error {
		if point == "selector-renamed" {
			return os.WriteFile(filepath.Join(m.root, "CURRENT"), []byte("invalid"), 0600)
		}
		return nil
	})
	if !errors.Is(err, ErrCatalogUnavailable) {
		t.Fatal("ambiguous selector was not fatal", err)
	}
	if _, err = m.Store.Get(context.Background(), "t", "0"); err == nil {
		t.Fatal("served old catalog after failed recovery")
	}
	if _, err = os.Stat(old); err != nil {
		t.Fatal("deleted source despite failed recovery", err)
	}
}

func TestPeriodicCatalogPreservesChangedReadMode(t *testing.T) {
	m, err := OpenManagedCatalog(context.Background(), filepath.Join(t.TempDir(), "catalog.duckdb"), OpenOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	put(t, m.Store, "t", "r", `{"n":1}`)
	cfg := maintenanceConfig(t)
	archive(t, m.Store, cfg)
	if err = m.Store.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	evict(t, m.Store)
	if err = m.Reclaim(context.Background(), ReclamationConfig{MinSavingsPercent: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Store.Get(context.Background(), "t", "r"); err != nil {
		t.Fatal("changed routing lost on reopen", err)
	}
}
