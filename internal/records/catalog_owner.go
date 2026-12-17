package records

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// ManagedCatalog owns the logical CATALOG_PATH for its entire lifetime. Embedded
// Open/OpenWithOptions remain unmanaged: never mix them with a managed owner.
type ManagedCatalog struct {
	Store        *Store
	guard        sync.Mutex
	closed       bool
	root, legacy string
	opts         OpenOptions
	lock         *os.File
	once         sync.Once
	closeErr     error
}

var failedCatalogLocks struct {
	sync.Mutex
	files []*os.File
}

func retainFailedCatalogLock(f *os.File) {
	// Pin failed-close locks until process exit, including against GC finalizers.
	failedCatalogLocks.Lock()
	defer failedCatalogLocks.Unlock()
	failedCatalogLocks.files = append(failedCatalogLocks.files, f)
}

func (m *ManagedCatalog) Close() error {
	m.guard.Lock()
	defer m.guard.Unlock()
	m.once.Do(func() {
		m.closed = true
		m.Store.mu.Lock()
		defer m.Store.mu.Unlock()
		m.closeErr = m.Store.Close()
		// Do not release ownership if closing the database failed. The process
		// must exit before another owner is allowed to touch this catalog.
		if m.closeErr == nil {
			m.closeErr = m.lock.Close()
		} else {
			retainFailedCatalogLock(m.lock)
		}
	})
	return m.closeErr
}

type catalogSelection struct {
	Version    int    `json:"version"`
	Generation string `json:"generation"`
}

// OpenManagedCatalog resolves a durable selector under exclusive local ownership.
// Optional reclamation runs only before Store is exposed, never against workers
// or requests. Journaled retired generations are cleaned, never used as fallback.
func OpenManagedCatalog(ctx context.Context, path string, opts OpenOptions, rebuild bool) (*ManagedCatalog, error) {
	return openManagedCatalog(ctx, path, opts, rebuild, nil)
}

// hook supplies deterministic process-exit/error injection only in package tests.
func openManagedCatalog(ctx context.Context, path string, opts OpenOptions, rebuild bool, hook func(string) error) (_ *ManagedCatalog, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("managed catalog requires a file path")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	// Canonicalize parent aliases so symlinked parent paths share an owner lock.
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	path = filepath.Join(parent, filepath.Base(path))
	lock, err := lockCatalogOwner(path + ".owner.lock")
	if err != nil {
		return nil, err
	}
	keepLock := false
	defer func() {
		if !keepLock {
			lock.Close()
		} else if err != nil {
			retainFailedCatalogLock(lock)
		}
	}()
	const marker = "managed-catalog-v1\n"
	markerBytes := make([]byte, len(marker)+1)
	n, readErr := lock.ReadAt(markerBytes, 0)
	if readErr != nil && readErr != io.EOF {
		return nil, readErr
	}
	initialized := n > 0
	if initialized && string(markerBytes[:n]) != marker {
		return nil, fmt.Errorf("invalid catalog ownership marker")
	}
	step := func(name string) error {
		if hook != nil {
			return hook(name)
		}
		return nil
	}
	root := path + ".generations"
	info, statErr := os.Lstat(root)
	if os.IsNotExist(statErr) {
		if initialized {
			return nil, fmt.Errorf("managed catalog selector directory missing; refusing legacy fallback")
		}
		// A failed first initialization can leave an empty selector directory.
		// Subsequent startup fails closed, never guesses whether a legacy file
		// is authoritative. No work is served before CURRENT is durable.
		if e := requireCatalogFile(path); e != nil && !os.IsNotExist(e) {
			return nil, e
		}
		initial, e := OpenWithOptions(ctx, path, opts)
		if e != nil {
			return nil, e
		}
		if e = initial.Close(); e != nil {
			keepLock = true
			return nil, e
		}
		if err = syncCatalogFile(path); err != nil {
			return nil, err
		}
		if err = syncCatalogFile(parent); err != nil {
			return nil, err
		}
		if err = os.Mkdir(root, 0700); err != nil {
			return nil, err
		}
		if err = syncCatalogFile(parent); err != nil {
			return nil, err
		}
		if err = step("initial-directory"); err != nil {
			return nil, err
		}
		if err = writeCatalogSelection(root, catalogSelection{Version: 1, Generation: "legacy"}, nil); err != nil {
			return nil, err
		}
	} else if statErr != nil {
		return nil, statErr
	} else if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("catalog generation directory must not be a symlink")
	}
	selected, err := readCatalogSelection(root, path)
	if err != nil {
		return nil, err
	}
	// A prior process may have exited between selector rename and directory sync.
	// Make the observed authority durable before allowing any new writes.
	if err = syncCatalogFile(root); err != nil {
		return nil, err
	}
	if !initialized {
		if _, err = lock.WriteAt([]byte(marker), 0); err != nil {
			return nil, err
		}
		if err = lock.Sync(); err != nil {
			return nil, err
		}
		if err = syncCatalogFile(parent); err != nil {
			return nil, err
		}
	}
	if err = step("resolved"); err != nil {
		return nil, err
	}
	// Opening/closing first recovers WAL and applies normal startup migrations to
	// the authoritative generation, under the same lock and object configuration.
	s, err := OpenWithOptions(ctx, selected, opts)
	if err != nil {
		return nil, err
	}
	if err = cleanupCatalogRetirement(root, path, selected, nil); err != nil {
		s.Close()
		return nil, err
	}
	if rebuild {
		if err = s.Close(); err != nil {
			keepLock = true
			return nil, err
		}
		entries, e := os.ReadDir(root)
		if e != nil {
			return nil, e
		}
		copies := 0
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "catalog-copy-") {
				copies++
			}
		}
		if copies >= 4 {
			return nil, problem("budget_exceeded", "startup reclamation retains at most four candidate directories; disable rebuilding to serve the current generation")
		}
		if err = step("source-closed"); err != nil {
			return nil, err
		}
		copy, e := RebuildCatalogCopy(ctx, selected, root)
		if e != nil {
			return nil, e
		}
		if err = step("copy-verified"); err != nil {
			return nil, err
		}
		// Reopen using identical options before committing authority. This is a
		// startup compatibility check, not an exhaustive remote-archive audit.
		candidate, e := OpenWithOptions(ctx, copy.Path, opts)
		if e != nil {
			return nil, e
		}
		if e = candidate.Close(); e != nil {
			keepLock = true
			return nil, e
		}
		if err = syncCatalogFile(copy.Path); err != nil {
			return nil, err
		}
		if err = syncCatalogFile(copy.Directory); err != nil {
			return nil, err
		}
		if err = step("candidate-reopened"); err != nil {
			return nil, err
		}
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		selection := catalogSelection{Version: 1, Generation: filepath.Base(copy.Directory) + "/catalog.duckdb"}
		if err = prepareCatalogRetirement(root, path, selected, copy.Path); err != nil {
			return nil, err
		}
		if err = writeCatalogSelection(root, selection, step); err != nil {
			return nil, err
		}
		// After pointer rename, failures terminate startup. Never roll back: a
		// restart must follow CURRENT even if this process failed after commit.
		selected = copy.Path
		s, err = OpenWithOptions(ctx, selected, opts)
		if err != nil {
			return nil, err
		}
		if err = cleanupCatalogRetirement(root, path, selected, nil); err != nil {
			s.Close()
			return nil, err
		}
	}
	keepLock = true
	return &ManagedCatalog{Store: s, lock: lock, root: root, legacy: path, opts: opts}, nil
}

func requireCatalogFile(path string) error {
	i, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !i.Mode().IsRegular() {
		return fmt.Errorf("selected catalog must be an existing regular file, not a symlink")
	}
	return nil
}

func readCatalogSelection(root, legacy string) (string, error) {
	current := filepath.Join(root, "CURRENT")
	if err := requireCatalogFile(current); err != nil {
		return "", fmt.Errorf("catalog selector unavailable: %w", err)
	}
	f, err := os.Open(current)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(b) > 4096 {
		return "", fmt.Errorf("catalog selector exceeds read budget")
	}
	var sel catalogSelection
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err = d.Decode(&sel); err != nil {
		return "", fmt.Errorf("invalid catalog selector: %w", err)
	}
	if d.Decode(new(any)) != io.EOF || sel.Version != 1 {
		return "", fmt.Errorf("unsupported catalog selector")
	}
	selected := legacy
	if sel.Generation != "legacy" {
		parts := strings.Split(sel.Generation, "/")
		if len(parts) != 2 || !strings.HasPrefix(parts[0], "catalog-copy-") || parts[1] != "catalog.duckdb" || strings.ContainsAny(parts[0], `\:`) {
			return "", fmt.Errorf("invalid catalog generation")
		}
		dir := filepath.Join(root, parts[0])
		i, e := os.Lstat(dir)
		if e != nil || !i.IsDir() || i.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("selected generation directory unavailable")
		}
		selected = filepath.Join(dir, parts[1])
	}
	if err = requireCatalogFile(selected); err != nil {
		return "", fmt.Errorf("selected catalog unavailable: %w", err)
	}
	return selected, nil
}

func writeCatalogSelection(root string, sel catalogSelection, hook func(string) error) error {
	step := func(name string) error {
		if hook != nil {
			return hook(name)
		}
		return nil
	}
	f, err := os.CreateTemp(root, "selector-pending-")
	if err != nil {
		return err
	}
	// Failed outputs remain private and ignored; never scan them for recovery.
	defer f.Close()
	if err = json.NewEncoder(f).Encode(sel); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = step("selector-synced"); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(root, "CURRENT")); err != nil {
		return err
	}
	if err = step("selector-renamed"); err != nil {
		return err
	}
	if err = syncCatalogFile(root); err != nil {
		return err
	}
	return step("selector-durable")
}
