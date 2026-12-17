package records

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestManagedCatalogActivationAndNoStaleFallback(t *testing.T) {
	ctx := context.Background()
	path, inputs, seed := reclamationFixture(t)
	opts := OpenOptions{QueryReadMode: "parquet"}
	m, err := OpenManagedCatalog(ctx, path, opts, true)
	if err != nil {
		t.Fatal(err)
	}
	if m.Store.catalogPath == path {
		t.Fatal("did not activate copy")
	}
	selected := m.Store.catalogPath
	countPlan(t, m.Store, planCount(nil), 16)
	countPlan(t, m.Store, numericPlan(t, m.Store, `$["exact"]`, "eq", "0.123456789123456781"), 14)
	f := fieldsByPath(t, m.Store, "t")
	countPlan(t, m.Store, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"][*]["name"]`].ParentArrayID, Where: &Predicate{And: []*Predicate{leaf(f[`$["items"][*]["name"]`], "eq", `"A"`), leaf(f[`$["items"][*]["role"]`], "eq", `"Admin"`)}}}}), 0)
	replay, err := m.Store.Write(ctx, "t", inputs, false, "seed")
	if err != nil || replay.SnapshotID != seed.SnapshotID {
		t.Fatal(replay, err)
	}
	put(t, m.Store, "t", "new-generation-write", `{"n":42}`)
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = OpenManagedCatalog(ctx, path, opts, false)
	if err != nil {
		t.Fatal(err)
	}
	if m.Store.catalogPath != selected {
		t.Fatal("lost active generation")
	}
	if _, err = m.Store.Get(ctx, "t", "new-generation-write"); err != nil {
		t.Fatal(err)
	}
	m.Close()
	// A missing selected catalog must not be recreated or replaced by stale data.
	if err = os.Rename(selected, selected+".unavailable"); err != nil {
		t.Fatal(err)
	}
	if m, err = OpenManagedCatalog(ctx, path, opts, false); err == nil {
		m.Close()
		t.Fatal("silently fell back to stale legacy")
	}
	if _, err = os.Stat(selected); !os.IsNotExist(err) {
		t.Fatal("recreated missing selected database", err)
	}
}

func TestManagedCatalogOwnership(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	m, err := OpenManagedCatalog(ctx, path, OpenOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	other, err := OpenManagedCatalog(ctx, path, OpenOptions{}, false)
	if err == nil {
		other.Close()
		t.Fatal("second owner accepted")
	}
	assertCode(t, err, "catalog_owned")
	alias := filepath.Join(t.TempDir(), "alias")
	if err = os.Symlink(filepath.Dir(path), alias); err != nil {
		t.Fatal(err)
	}
	other, err = OpenManagedCatalog(ctx, filepath.Join(alias, filepath.Base(path)), OpenOptions{}, false)
	if err == nil {
		other.Close()
		t.Fatal("alias bypassed owner lock")
	}
	assertCode(t, err, "catalog_owned")
}

func TestManagedCatalogProcessBoundaries(t *testing.T) {
	if stage := os.Getenv("TEST_CATALOG_EXIT_STAGE"); stage != "" {
		m, err := openManagedCatalog(context.Background(), os.Getenv("TEST_CATALOG_SOURCE"), OpenOptions{}, true, func(point string) error {
			if point == stage {
				os.Exit(29)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if stage == "write-after-activation" {
			put(t, m.Store, "t", "committed-write", `{"v":3}`)
			os.Exit(29) // Leave the active generation's WAL for restart recovery.
		}
		m.Close()
		t.Fatal("did not reach exit point")
	}
	for _, stage := range []string{"source-closed", "copy-verified", "candidate-reopened", "selector-synced", "selector-renamed", "selector-durable", "write-after-activation"} {
		t.Run(stage, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.duckdb")
			m, err := OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
			if err != nil {
				t.Fatal(err)
			}
			put(t, m.Store, "t", "original", `{"v":1}`)
			path = m.Store.catalogPath // macOS /var aliases canonicalize to /private/var.
			m.Close()
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(exe, "-test.run=^TestManagedCatalogProcessBoundaries$")
			cmd.Env = append(os.Environ(), "TEST_CATALOG_EXIT_STAGE="+stage, "TEST_CATALOG_SOURCE="+path)
			if raw, e := cmd.CombinedOutput(); e == nil || cmd.ProcessState.ExitCode() != 29 {
				t.Fatalf("%s %v", raw, e)
			}
			m, err = OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
			if err != nil {
				t.Fatal(err)
			}
			committed := stage == "selector-renamed" || stage == "selector-durable" || stage == "write-after-activation"
			if (m.Store.catalogPath != path) != committed {
				t.Fatal("incorrect authority after interruption", m.Store.catalogPath)
			}
			if _, err = m.Store.Get(context.Background(), "t", "original"); err != nil {
				t.Fatal(err)
			}
			if stage == "write-after-activation" {
				if _, err = m.Store.Get(context.Background(), "t", "committed-write"); err != nil {
					t.Fatal("lost acknowledged active-generation write", err)
				}
			}
			put(t, m.Store, "t", "after-restart", `{"v":2}`)
			m.Close()
			m, err = OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			if _, err = m.Store.Get(context.Background(), "t", "after-restart"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestManagedCatalogInvalidSelectors(t *testing.T) {
	for _, value := range []string{"", `{"version":2,"generation":"legacy"}`, `{"version":1,"generation":"../catalog.duckdb"}`, `{"version":1,"generation":"catalog-copy-x/candidate.partial.duckdb"}`, `{"version":1,"generation":"legacy","extra":true}`, `{"version":1,"generation":"legacy"} {}`} {
		t.Run(value, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.duckdb")
			m, err := OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
			if err != nil {
				t.Fatal(err)
			}
			m.Close()
			if err = os.WriteFile(filepath.Join(path+".generations", "CURRENT"), []byte(value), 0600); err != nil {
				t.Fatal(err)
			}
			if m, err = OpenManagedCatalog(context.Background(), path, OpenOptions{}, false); err == nil {
				m.Close()
				t.Fatal("accepted invalid selector")
			}
		})
	}
}

func TestManagedCatalogInterruptedInitialization(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	stop := errors.New("interrupted initialization")
	_, err := openManagedCatalog(context.Background(), path, OpenOptions{}, false, func(stage string) error {
		if stage == "initial-directory" {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if m, err := OpenManagedCatalog(context.Background(), path, OpenOptions{}, false); err == nil {
		m.Close()
		t.Fatal("guessed legacy authority")
	}
}

func TestManagedCatalogMissingSelectionDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	m, err := OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	m.Close()
	if err = os.Rename(path+".generations", path+".saved-generations"); err != nil {
		t.Fatal(err)
	}
	if m, err = OpenManagedCatalog(context.Background(), path, OpenOptions{}, false); err == nil {
		m.Close()
		t.Fatal("missing selector directory fell back to legacy")
	}
}

func TestManagedCatalogCandidateBudgetAndCanceledStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := OpenManagedCatalog(ctx, path, OpenOptions{}, false); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	m, err := OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	m.Close()
	for _, name := range []string{"catalog-copy-a", "catalog-copy-b", "catalog-copy-c", "catalog-copy-d"} {
		if err = os.Mkdir(filepath.Join(path+".generations", name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	_, err = OpenManagedCatalog(context.Background(), path, OpenOptions{}, true)
	assertCode(t, err, "budget_exceeded")
	m, err = OpenManagedCatalog(context.Background(), path, OpenOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	m.Close()
}
