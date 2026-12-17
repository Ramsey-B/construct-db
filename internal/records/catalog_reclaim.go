package records

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

var ErrCatalogUnavailable = errors.New("selected catalog could not be reopened; stop the owner process")

type ReclamationConfig struct {
	MinBytes          int64
	MinSavingsBytes   int64
	MinSavingsPercent int
	Cooldown          time.Duration
}

func DefaultReclamationConfig() ReclamationConfig {
	return ReclamationConfig{MinBytes: 16 << 20, MinSavingsBytes: 1 << 20, MinSavingsPercent: 20, Cooldown: time.Hour}
}

// Reclaim is an autonomous maintenance pass, with the same stable Store pointer
// used by handlers. The store gate excludes ALL operations while the DB swaps.
// Requests already active win admission; new ones queue/cancel normally.
func (m *ManagedCatalog) Reclaim(ctx context.Context, cfg ReclamationConfig) error {
	return m.reclaim(ctx, cfg, nil)
}

func (m *ManagedCatalog) reclaim(ctx context.Context, cfg ReclamationConfig, hook func(string) error) (err error) {
	if cfg.MinBytes < 0 || cfg.MinSavingsBytes < 0 || cfg.MinSavingsPercent < 0 || cfg.MinSavingsPercent > 100 || cfg.Cooldown < 0 {
		return fmt.Errorf("invalid reclamation policy")
	}
	m.guard.Lock()
	defer m.guard.Unlock()
	if m.closed {
		return ErrCatalogUnavailable
	}
	s := m.Store
	ctx, err = s.mu.Background(ctx, "catalog-reclamation", false)
	if err != nil {
		return err
	}
	defer s.mu.Unlock()
	// Configuration can be changed by embedded callers under the same gate.
	// Snapshot it here rather than reverting to the owner's original options.
	opts := m.opts
	opts.QueryReadMode, opts.MaxResidentPayloadBytes, opts.DiskMinFreeBytes = s.queryReadMode, s.maxResidentPayloadBytes, s.diskMinFreeBytes
	opts.S3 = nil
	if c := s.objectClient; c != nil {
		opts.S3 = &S3Config{Endpoint: c.endpoint, AccessKey: c.key, SecretKey: c.secret, Region: c.region}
	}
	step := func(point string) error {
		if hook != nil {
			return hook(point)
		}
		return nil
	}
	if err = cleanupCatalogRetirement(m.root, m.legacy, s.catalogPath, hook); err != nil {
		return err
	}
	info, err := os.Stat(s.catalogPath)
	if err != nil {
		return err
	}
	if info.Size() < cfg.MinBytes || info.Size() > maxReclamationSourceBytes {
		return nil
	}
	if err = s.checkDiskSpace(ctx); err != nil {
		return err
	}
	var last int64
	if err = s.db.QueryRowContext(ctx, "SELECT last_attempt FROM catalog_reclamation WHERE id=1").Scan(&last); err != nil {
		return err
	}
	if last > 0 && time.Since(time.Unix(0, last)) < cfg.Cooldown {
		return nil
	}
	// Persist cooldown in both source and copied candidate; restart doesn't reset it.
	if _, err = s.db.ExecContext(ctx, "UPDATE catalog_reclamation SET last_attempt=? WHERE id=1", time.Now().UnixNano()); err != nil {
		return err
	}
	if err = s.db.Close(); err != nil {
		return fmt.Errorf("%w: %v", ErrCatalogUnavailable, err)
	}
	// Every return after source close reopens exactly CURRENT before releasing the
	// gate. Ignore work cancellation for this bounded recovery step. No old fallback.
	defer func() {
		recovery, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		selected, e := readCatalogSelection(m.root, m.legacy)
		if e == nil {
			e = syncCatalogFile(m.root)
		}
		var reopened *Store
		if e == nil {
			reopened, e = OpenWithOptions(recovery, selected, opts)
		}
		if e != nil {
			err = fmt.Errorf("%w: %v (maintenance: %v)", ErrCatalogUnavailable, e, err)
			return
		}
		// Preserve the gate, configuration and process-local telemetry. DB-backed
		// state comes from the selected generation, including exact retry responses.
		s.db, s.catalogPath, s.objectClient = reopened.db, reopened.catalogPath, reopened.objectClient
		if e = cleanupCatalogRetirement(m.root, m.legacy, selected, hook); e != nil && err == nil {
			err = e
		}
	}()
	if err = step("source-closed"); err != nil {
		return err
	}
	// Same hard count cap as startup protects unknown/orphan candidates. They are
	// not automatically deleted merely because they have a generated-looking name.
	entries, err := os.ReadDir(m.root)
	if err != nil {
		return err
	}
	count := 0
	for _, e := range entries {
		if len(e.Name()) >= 13 && e.Name()[:13] == "catalog-copy-" {
			count++
		}
	}
	if count >= 4 {
		return problem("budget_exceeded", "untracked candidate directories block further reclamation")
	}
	copy, err := RebuildCatalogCopy(ctx, s.catalogPath, m.root)
	if err != nil {
		return err
	}
	if err = prepareCatalogRetirement(m.root, m.legacy, s.catalogPath, copy.Path); err != nil {
		return err
	}
	if err = step("copy-journaled"); err != nil {
		return err
	}
	saved := copy.SourceBytes - copy.CopyBytes
	if saved < cfg.MinSavingsBytes || saved*100 < copy.SourceBytes*int64(cfg.MinSavingsPercent) {
		// CURRENT remains source; the journal removes only the declined candidate.
		return nil
	}
	candidate, err := OpenWithOptions(ctx, copy.Path, opts)
	if err != nil {
		return err
	}
	if err = candidate.Close(); err != nil {
		return fmt.Errorf("%w: %v", ErrCatalogUnavailable, err)
	}
	if err = syncCatalogFile(copy.Path); err != nil {
		return err
	}
	if err = syncCatalogFile(copy.Directory); err != nil {
		return err
	}
	if err = step("candidate-reopened"); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return writeCatalogSelection(m.root, catalogSelection{Version: 1, Generation: filepath.Base(copy.Directory) + "/catalog.duckdb"}, hook)
}
