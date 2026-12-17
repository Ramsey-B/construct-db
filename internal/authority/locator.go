package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
)

// ErrLocatorUnavailable means absence is NOT established. The reader must use
// a snapshot-correct fallback or refuse; it must not report "record not found".
var ErrLocatorUnavailable = errors.New("locator generation unavailable")

var locatorNamespace = regexp.MustCompile(`^locator_[a-z0-9_]{1,48}$`)

// Locator is an isolated qualification component, not wired to the API. Keys
// refer to a stored publisher-assigned placement column, NOT DuckLake rowid or
// file offsets. Binding identifies an immutable source-table incarnation.
// Readers must pin the lake snapshot first, obtain its publication revision,
// then Resolve that exact revision and verify fetched tenant/ID/key identities.
type Locator struct {
	db          *sql.DB
	ns, binding string
}

type RecordLocation struct {
	ID      string `json:"id"`
	Key     int64  `json:"key"`
	Deleted bool   `json:"deleted"`
}

// CreateLocator is an explicit migration; never reconstruct missing state on
// open. One locator namespace belongs to one immutable physical table binding.
func CreateLocator(ctx context.Context, db *sql.DB, ns, binding string) (*Locator, error) {
	if db == nil || !locatorNamespace.MatchString(ns) || !validID(binding) {
		return nil, ErrInvalid
	}
	l := &Locator{db: db, ns: ns, binding: binding}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for _, q := range []string{
		"CREATE SCHEMA " + ns,
		"CREATE TABLE " + ns + ".identity(id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL,binding TEXT NOT NULL)",
		"CREATE TABLE " + ns + ".heads(source TEXT NOT NULL,tenant TEXT NOT NULL,revision BIGINT NOT NULL,PRIMARY KEY(source,tenant))",
		"CREATE TABLE " + ns + ".ready(source TEXT NOT NULL,tenant TEXT NOT NULL,revision BIGINT NOT NULL CHECK(revision>0),PRIMARY KEY(source,tenant,revision))",
		"CREATE TABLE " + ns + ".locations(source TEXT NOT NULL,tenant TEXT NOT NULL,id TEXT NOT NULL,first BIGINT NOT NULL,last BIGINT,key BIGINT NOT NULL CHECK(key>0),PRIMARY KEY(source,tenant,id,first),CHECK(last IS NULL OR last>first))",
		"CREATE UNIQUE INDEX current_location ON " + ns + ".locations(source,tenant,id) WHERE last IS NULL",
		"CREATE UNIQUE INDEX current_placement ON " + ns + ".locations(source,tenant,key) WHERE last IS NULL",
	} {
		if _, err = tx.ExecContext(ctx, q); err != nil {
			return nil, err
		}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+ns+".identity VALUES (1,1,$1)", binding); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return l, nil
}

func OpenLocator(ctx context.Context, db *sql.DB, ns, binding string) (*Locator, error) {
	if db == nil || !locatorNamespace.MatchString(ns) || !validID(binding) {
		return nil, ErrInvalid
	}
	var version int
	var actual string
	if err := db.QueryRowContext(ctx, "SELECT version,binding FROM "+ns+".identity WHERE id=1").Scan(&version, &actual); err != nil {
		return nil, err
	}
	if version != 1 || actual != binding {
		return nil, ErrInvariant
	}
	return &Locator{db: db, ns: ns, binding: binding}, nil
}

func validateLocations(items []RecordLocation, delta bool) error {
	if len(items) < 1 || len(items) > 1024 {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		if !validID(item.ID) || seen[item.ID] || (!item.Deleted && item.Key <= 0) || (item.Deleted && (!delta || item.Key != 0)) {
			return ErrInvalid
		}
		seen[item.ID] = true
	}
	return nil
}

// Build streams a COMPLETE pinned source snapshot in pages of at most 1024
// records. Its caller must not filter out existing records. A failed/partial
// stream rolls back all pages and never publishes a ready marker. It is only
// for initial backfill; retry after rollback is allowed, overwriting is not.
func (l *Locator) Build(ctx context.Context, source, tenant string, revision, expected int64, scan func(func([]RecordLocation) error) error) error {
	if scan == nil || expected < 0 {
		return ErrInvalid
	}
	return l.publish(ctx, source, tenant, 0, revision, func(tx *sql.Tx) error {
		var count int64
		var failure error
		err := scan(func(page []RecordLocation) error {
			if failure != nil {
				return failure
			}
			failure = validateLocations(page, false)
			if failure == nil && count+int64(len(page)) > expected {
				failure = ErrInvariant
			}
			if failure == nil {
				failure = l.insert(ctx, tx, source, tenant, revision, page)
			}
			if failure == nil {
				count += int64(len(page))
			}
			return failure
		})
		if failure != nil {
			return failure
		}
		if err != nil {
			return err
		}
		if count != expected {
			return ErrInvariant
		}
		// Publish usable planner statistics together with the first generation.
		// Do not depend on asynchronous autovacuum to cost indexed lookups on
		// a freshly loaded relation. ANALYZE samples data;
		// it does not add a service or depend on an operator-triggered job.
		_, err = tx.ExecContext(ctx, "ANALYZE "+l.ns+".locations")
		return err
	})
}

// Advance publishes one complete, bounded delta AFTER the lake commit. Keys
// must come from that committed write's placement assignment/change feed. A
// crash between commits leaves the new revision unavailable, never falsely
// empty. The fenced lake publisher must serialize writes and replay the exact
// delta before advancing again. This is not a distributed transaction.
func (l *Locator) Advance(ctx context.Context, source, tenant string, previous, revision int64, items []RecordLocation) error {
	if previous <= 0 {
		return ErrInvalid
	}
	if err := validateLocations(items, true); err != nil {
		return err
	}
	return l.publish(ctx, source, tenant, previous, revision, func(tx *sql.Tx) error {
		ids := make([]string, len(items))
		for i, item := range items {
			ids[i] = item.ID
		}
		if _, err := tx.ExecContext(ctx, "UPDATE "+l.ns+".locations SET last=$3 WHERE source=$1 AND tenant=$2 AND last IS NULL AND id=ANY($4::text[])", source, tenant, revision, ids); err != nil {
			return err
		}
		return l.insert(ctx, tx, source, tenant, revision, items)
	})
}

func (l *Locator) insert(ctx context.Context, tx *sql.Tx, source, tenant string, revision int64, items []RecordLocation) error {
	body, err := json.Marshal(items)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+l.ns+".locations(source,tenant,id,first,key) SELECT $1,$2,id,$3,key FROM jsonb_to_recordset($4::jsonb) AS r(id text,key bigint,deleted boolean) WHERE NOT deleted", source, tenant, revision, string(body))
	return err
}

func (l *Locator) publish(ctx context.Context, source, tenant string, previous, revision int64, write func(*sql.Tx) error) error {
	if !validID(source) || !validID(tenant) || previous < 0 || revision <= previous {
		return ErrInvalid
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+l.ns+".heads VALUES ($1,$2,0) ON CONFLICT DO NOTHING", source, tenant); err != nil {
		return err
	}
	var current int64
	if err = tx.QueryRowContext(ctx, "SELECT revision FROM "+l.ns+".heads WHERE source=$1 AND tenant=$2 FOR UPDATE", source, tenant).Scan(&current); err != nil {
		return err
	}
	if current != previous {
		return ErrRevision
	}
	if err = write(tx); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+l.ns+".ready VALUES($1,$2,$3)", source, tenant, revision); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+l.ns+".heads SET revision=$3 WHERE source=$1 AND tenant=$2", source, tenant, revision); err != nil {
		return err
	}
	return tx.Commit()
}

// Resolve returns only live mappings at an EXACT completed publication revision.
// Old intervals remain readable by old pinned lake readers after replacement or
// deletion. History GC requires reader leases and is intentionally not automatic.
func (l *Locator) Resolve(ctx context.Context, source, tenant string, revision int64, ids []string) (map[string]int64, error) {
	if !validID(source) || !validID(tenant) || revision <= 0 || len(ids) < 1 || len(ids) > 1024 {
		return nil, ErrInvalid
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !validID(id) || seen[id] {
			return nil, ErrInvalid
		}
		seen[id] = true
	}
	tx, err := l.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var ready bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+l.ns+".ready WHERE source=$1 AND tenant=$2 AND revision=$3)", source, tenant, revision).Scan(&ready); err != nil {
		return nil, err
	}
	if !ready {
		return nil, ErrLocatorUnavailable
	}
	rows, err := tx.QueryContext(ctx, "SELECT id,key FROM "+l.ns+".locations WHERE source=$1 AND tenant=$2 AND id=ANY($3::text[]) AND first<=$4 AND (last IS NULL OR last>$4)", source, tenant, ids, revision)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]int64, len(ids))
	for rows.Next() {
		var id string
		var key int64
		if err = rows.Scan(&id, &key); err != nil {
			return nil, err
		}
		if _, ok := result[id]; ok {
			return nil, fmt.Errorf("%w: overlapping location history", ErrInvariant)
		}
		result[id] = key
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return result, nil
}
