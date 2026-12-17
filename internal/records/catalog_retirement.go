package records

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type catalogRetirement struct {
	Version   int    `json:"version"`
	Source    string `json:"source"`
	Successor string `json:"successor"`
}

func generationName(root, legacy, path string) (string, error) {
	if path == legacy {
		return "legacy", nil
	}
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return "", err
	}
	if _, err = generationPath(root, legacy, rel); err != nil {
		return "", err
	}
	return rel, nil
}

func generationPath(root, legacy, name string) (string, error) {
	if name == "legacy" {
		return legacy, nil
	}
	parts := strings.Split(name, "/")
	if len(parts) != 2 || !strings.HasPrefix(parts[0], "catalog-copy-") || parts[1] != "catalog.duckdb" || strings.ContainsAny(parts[0], `\:`) {
		return "", fmt.Errorf("invalid retirement generation")
	}
	return filepath.Join(root, parts[0], parts[1]), nil
}

func durableCatalogJSON(root, name string, value any) error {
	f, err := os.CreateTemp(root, "journal-pending-")
	if err != nil {
		return err
	}
	defer f.Close()
	if err = json.NewEncoder(f).Encode(value); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(root, name)); err != nil {
		return err
	}
	return syncCatalogFile(root)
}

func prepareCatalogRetirement(root, legacy, source, successor string) error {
	if _, err := os.Lstat(filepath.Join(root, "RETIRE")); !os.IsNotExist(err) {
		return fmt.Errorf("unresolved catalog retirement journal")
	}
	a, err := generationName(root, legacy, source)
	if err != nil {
		return err
	}
	b, err := generationName(root, legacy, successor)
	if err != nil {
		return err
	}
	if a == b || b == "legacy" {
		return fmt.Errorf("invalid catalog retirement transition")
	}
	return durableCatalogJSON(root, "RETIRE", catalogRetirement{Version: 1, Source: a, Successor: b})
}

// Called only under managed ownership after CURRENT has been resolved and opened.
// Before commit it removes the abandoned successor; after commit it removes the
// retired source. No directory scanning chooses authority or deletion targets.
func cleanupCatalogRetirement(root, legacy, active string, hook func(string) error) error {
	journal := filepath.Join(root, "RETIRE")
	if err := requireCatalogFile(journal); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	f, err := os.Open(journal)
	if err != nil {
		return err
	}
	d := json.NewDecoder(io.LimitReader(f, 4097))
	d.DisallowUnknownFields()
	var r catalogRetirement
	err = d.Decode(&r)
	if err == nil && d.Decode(new(any)) != io.EOF {
		err = fmt.Errorf("invalid retirement journal")
	}
	f.Close()
	if err != nil {
		return err
	}
	if r.Version != 1 || r.Source == r.Successor || r.Successor == "legacy" {
		return fmt.Errorf("invalid retirement journal")
	}
	source, err := generationPath(root, legacy, r.Source)
	if err != nil {
		return err
	}
	successor, err := generationPath(root, legacy, r.Successor)
	if err != nil {
		return err
	}
	current, err := readCatalogSelection(root, legacy)
	if err != nil {
		return err
	}
	if current != active {
		return fmt.Errorf("active catalog differs from durable selector")
	}
	target := source
	if current == source {
		target = successor
	} else if current != successor {
		return fmt.Errorf("retirement journal does not match active generation")
	}
	if target == current {
		return fmt.Errorf("refusing to delete active catalog")
	}
	// Validate every existing entry before unlinking anything. Only a cleanly
	// closed database (and optional empty WAL) is supported, never recursive rm.
	parent := filepath.Dir(target)
	if target != legacy {
		i, e := os.Lstat(parent)
		if e != nil && !os.IsNotExist(e) {
			return e
		}
		if e == nil {
			if !i.IsDir() || i.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("unsafe retirement directory")
			}
			entries, e := os.ReadDir(parent)
			if e != nil {
				return e
			}
			for _, entry := range entries {
				if entry.Name() != "catalog.duckdb" && entry.Name() != "catalog.duckdb.wal" {
					return fmt.Errorf("unexpected file in retired generation")
				}
			}
		}
	}
	for _, path := range []string{target, target + ".wal"} {
		i, e := os.Lstat(path)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil {
			return e
		}
		if !i.Mode().IsRegular() || path == target+".wal" && i.Size() != 0 {
			return fmt.Errorf("retired catalog is not cleanly closed or regular")
		}
	}
	for _, path := range []string{target + ".wal", target} {
		if e := os.Remove(path); e != nil && !os.IsNotExist(e) {
			return e
		}
	}
	if hook != nil {
		if err = hook("retired-files-removed"); err != nil {
			return err
		}
	}
	if target != legacy {
		if e := os.Remove(parent); e != nil && !os.IsNotExist(e) {
			return e
		}
		if err = syncCatalogFile(root); err != nil {
			return err
		}
	} else if err = syncCatalogFile(parent); err != nil {
		return err
	}
	if hook != nil {
		if err = hook("retirement-synced"); err != nil {
			return err
		}
	}
	if err = os.Remove(journal); err != nil {
		return err
	}
	return syncCatalogFile(root)
}
