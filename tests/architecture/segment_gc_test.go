package architecture

// Private-fixture quiescence barrier, NOT distributed reader fencing. Every
// engine accessing the fixture must register before beginning its transaction.
import (
	"context"
	"database/sql"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"jsonstorage/internal/authority"
)

type segmentBarrier struct {
	sync.RWMutex
	// Set by the private fixture owner alongside openLake, never caller input.
	binding string
}

func (s segmentStore) enter() func() {
	if s.guard == nil {
		return func() {}
	}
	s.guard.RLock()
	return s.guard.RUnlock
}

func (s segmentStore) begin(ctx context.Context, db *sql.DB) (*sql.Tx, func(), error) {
	release := s.enter()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		release()
		return nil, func() {}, err
	}
	var once sync.Once
	return tx, func() { once.Do(func() { tx.Rollback(); release() }) }, nil
}

type segmentGCResult struct {
	Disposition string `json:"disposition"`
	Snapshots   int    `json:"expired_snapshots"`
	Files       int    `json:"deleted_files"`
	Before      int    `json:"objects_before"`
	After       int    `json:"objects_after"`
}

var segmentPrivateBinding = regexp.MustCompile(`^segment_(rebase|load|gc|prune)_[0-9]+$`)

func segmentPaths(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var path string
		if err = rows.Scan(&path); err != nil {
			return nil, err
		}
		paths = append(paths, path)
		if len(paths) > 4096 {
			return nil, authority.ErrInvalid
		}
	}
	sort.Strings(paths)
	return paths, rows.Err()
}

func (s segmentStore) reclaim(ctx context.Context, binding, stop string) (segmentGCResult, error) {
	r := segmentGCResult{Disposition: "reader_busy"}
	if s.guard == nil || s.guard.binding != binding || !segmentPrivateBinding.MatchString(binding) || (stop != "" && stop != "after_expire" && stop != "after_delete") {
		return r, authority.ErrInvalid
	}
	if !s.guard.TryLock() {
		return r, nil
	}
	defer s.guard.Unlock()
	// No registered reader, writer or lease publication can enter until both
	// catalog expiration and physical deletion finish. Durable logical views
	// remain represented by live generation rows in the current snapshot.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT snapshot_id FROM lake.snapshots() WHERE snapshot_id<(SELECT max(snapshot_id) FROM lake.snapshots()) ORDER BY snapshot_id LIMIT 257`)
	if err != nil {
		return r, err
	}
	var versions []string
	for rows.Next() {
		var v int64
		if err = rows.Scan(&v); err != nil {
			rows.Close()
			return r, err
		}
		if v < 0 {
			rows.Close()
			return r, authority.ErrInvariant
		}
		versions = append(versions, strconv.FormatInt(v, 10))
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return r, err
	}
	// Bounded oldest batch, retaining the current snapshot unconditionally.
	if len(versions) > 256 {
		versions = versions[:256]
	}
	if len(versions) > 0 {
		if _, err = tx.ExecContext(ctx, "CALL ducklake_expire_snapshots('lake',versions=>["+strings.Join(versions, ",")+"])"); err != nil {
			return r, err
		}
	}
	if err = tx.Commit(); err != nil {
		return r, err
	}
	r.Snapshots = len(versions)
	if stop == "after_expire" {
		return r, errLocatedCrash
	}
	tx, err = s.db.BeginTx(ctx, nil)
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	paths, err := segmentPaths(ctx, tx, "CALL ducklake_cleanup_old_files('lake',dry_run=>true,cleanup_all=>true)")
	if err != nil {
		return r, err
	}
	prefix := "s3://architecture-probe/" + binding + "/"
	for _, p := range paths {
		if !strings.HasPrefix(p, prefix) || strings.Contains(strings.TrimPrefix(p, prefix), "..") {
			return r, authority.ErrInvariant
		}
	}
	before, err := segmentPaths(ctx, tx, "SELECT file FROM glob(?)", prefix+"**")
	if err != nil {
		return r, err
	}
	r.Before = len(before)
	beforeSet := map[string]bool{}
	for _, p := range before {
		beforeSet[p] = true
	}
	// A previous attempt may have deleted some objects before losing its
	// catalog commit/acknowledgment. S3 deletion is idempotent; absent scheduled
	// paths must not permanently wedge recovery. Count newly removed objects.
	present := 0
	for _, p := range paths {
		if beforeSet[p] {
			present++
		}
	}
	deleted, err := segmentPaths(ctx, tx, "CALL ducklake_cleanup_old_files('lake',cleanup_all=>true)")
	if err != nil {
		return r, err
	}
	if strings.Join(deleted, "\n") != strings.Join(paths, "\n") {
		return r, authority.ErrInvariant
	}
	if stop == "after_delete" {
		r.Disposition, r.Files = "deleted_before_catalog_commit", present
		return r, errLocatedCrash
	}
	if err = tx.Commit(); err != nil {
		return r, err
	}
	tx, err = s.db.BeginTx(ctx, nil)
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	after, err := segmentPaths(ctx, tx, "SELECT file FROM glob(?)", prefix+"**")
	if err != nil {
		return r, err
	}
	deletedSet := map[string]bool{}
	for _, p := range deleted {
		deletedSet[p] = true
	}
	for _, p := range after {
		if deletedSet[p] || !beforeSet[p] {
			return r, authority.ErrInvariant
		}
	}
	if len(after) != len(before)-present {
		return r, authority.ErrInvariant
	}
	r.Disposition, r.Files, r.After = "reclaimed", present, len(after)
	return r, nil
}
