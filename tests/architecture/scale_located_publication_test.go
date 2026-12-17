package architecture

// Integration qualification for the existing selective publication path. This
// is not the production authority publisher or a distributed ownership service.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"jsonstorage/internal/authority"
)

// Explicit equalities preserve placement-column file pruning in the pinned
// bundle. Empty sets must select no rows, not accidentally select the source.
func locationPredicate(column, tenant string, locations map[string]int64) (string, []any, error) {
	if column != "location" && column != "r.location" && column != "parent_location" {
		return "", nil, authority.ErrInvalid
	}
	if len(locations) > 1024 {
		return "", nil, authority.ErrInvalid
	}
	ids := make([]string, 0, len(locations))
	for id := range locations {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	args := []any{tenant}
	terms := []string{}
	seen := map[int64]bool{}
	for _, id := range ids {
		key := locations[id]
		if id == "" || key <= 0 || seen[key] {
			return "", nil, authority.ErrInvalid
		}
		seen[key] = true
		args = append(args, key)
		terms = append(terms, fmt.Sprintf("%s=$%d", column, len(args)))
	}
	if len(terms) == 0 {
		return "false", args, nil
	}
	return "(" + strings.Join(terms, " OR ") + ")", args, nil
}

func verifyLocations(ctx context.Context, tx *sql.Tx, table, tenant string, want map[string]int64) error {
	pred, args, err := locationPredicate("location", tenant, want)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT id,location FROM lake."+scaleIdentifier(table)+" WHERE tenant=$1 AND "+pred, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var id string
		var key int64
		if err = rows.Scan(&id, &key); err != nil {
			return err
		}
		if seen[id] || want[id] != key {
			return fmt.Errorf("%w: located parent identity mismatch", authority.ErrInvariant)
		}
		seen[id] = true
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(seen) != len(want) {
		return fmt.Errorf("%w: located parent missing", authority.ErrInvariant)
	}
	return nil
}

// This is transaction-local proof derived from OLD parent elements, before the
// source is replaced. Never derive a delete route from replacement/new values.
type indexDeleteRoute struct {
	tx                  *sql.Tx
	tenant, fingerprint string
	revision            int64
	buckets             []string
	anchors             []string
	nullAnchor          bool
	anchorsComplete     bool
	anchorEqualities    bool // qualified alternative to broad IN pruning
	complete            bool
	before              map[string]int64
}

func (x elementIndex) prepareDeleteRoute(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string, before map[string]int64, trace locationTrace) (indexDeleteRoute, error) {
	route := indexDeleteRoute{tx: tx, tenant: tenant, fingerprint: x.fingerprint(c), before: maps.Clone(before)}
	if !x.Placement {
		return route, authority.ErrInvalid
	}
	var err error
	route.revision, err = indexEpoch(ctx, tx, x.Source, tenant)
	if err != nil {
		return route, err
	}
	covered, err := x.covered(ctx, tx, c, tenant, route.revision)
	if err != nil || !covered {
		return route, err
	}
	pred, args, err := locationPredicate("r.location", tenant, before)
	if err != nil {
		return route, err
	}
	q, err := x.selectElements(c, " AND "+pred)
	if err != nil {
		return route, err
	}
	anchorColumn, _ := indexColumn(x.Children, x.Anchor, "e")
	err = trace.run("index_delete_route", tx, func() error {
		rows, e := tx.QueryContext(ctx, "SELECT DISTINCT bucket,"+anchorColumn+" FROM ("+q+") old_elements ORDER BY bucket,"+anchorColumn, args...)
		if e != nil {
			return e
		}
		defer rows.Close()
		buckets := map[string]bool{}
		anchorBytes := 0
		route.anchorsComplete = true
		for rows.Next() {
			var bucket string
			var anchor sql.NullString
			if e = rows.Scan(&bucket, &anchor); e != nil {
				return e
			}
			if !validIndexBucket(bucket) {
				return authority.ErrInvariant
			}
			if !buckets[bucket] {
				route.buckets = append(route.buckets, bucket)
				buckets[bucket] = true
			}
			if !anchor.Valid {
				route.nullAnchor = true
			} else if route.anchorsComplete {
				anchorBytes += len(anchor.String)
				if len(route.anchors) >= 1024 || anchorBytes > 256*1024 {
					// Never truncate a predicate: fall back to the complete bucket
					// route when old values exceed the bounded optimization budget.
					route.anchorsComplete = false
					route.anchors = nil
				} else {
					route.anchors = append(route.anchors, anchor.String)
				}
			}
		}
		return rows.Err()
	})
	if err == nil {
		route.complete = true
	}
	return route, err
}

func validIndexBucket(bucket string) bool {
	return len(bucket) == 1 && strings.Contains("0123456789abcdef_", bucket)
}

func (x elementIndex) deleteLocated(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string, revision int64, before map[string]int64, route indexDeleteRoute, trace locationTrace) error {
	// Missing, stale, or foreign-transaction routing is not an empty route.
	// Refuse the publication rather than advancing coverage after a partial delete.
	if !route.complete || route.tx != tx || route.tenant != tenant || route.revision != revision || route.fingerprint != x.fingerprint(c) || !maps.Equal(route.before, before) {
		return authority.ErrLocatorUnavailable
	}
	pred, args, err := locationPredicate("parent_location", tenant, before)
	if err != nil {
		return err
	}
	buckets := []string{}
	seen := map[string]bool{}
	for _, bucket := range route.buckets {
		if !validIndexBucket(bucket) || seen[bucket] {
			return authority.ErrInvariant
		}
		seen[bucket] = true
		args = append(args, bucket)
		buckets = append(buckets, fmt.Sprintf("$%d", len(args)))
	}
	// Covered empty/null arrays have no index entries; do not scan the index.
	if len(buckets) == 0 {
		return nil
	}
	anchorFilter := ""
	if route.anchorsComplete {
		column, e := indexColumn(x.Children, x.Anchor, "e")
		if e != nil {
			return e
		}
		values := make([]string, 0, len(route.anchors))
		for _, value := range route.anchors {
			args = append(args, value)
			value := fmt.Sprintf("$%d", len(args))
			if route.anchorEqualities {
				value = column + "=" + value
			}
			values = append(values, value)
		}
		terms := []string{}
		if len(values) > 0 {
			if route.anchorEqualities {
				terms = append(terms, "("+strings.Join(values, " OR ")+")")
			} else {
				terms = append(terms, column+" IN ("+strings.Join(values, ",")+")")
			}
		}
		if route.nullAnchor {
			terms = append(terms, column+" IS NULL")
		}
		if len(terms) == 0 {
			return authority.ErrInvariant
		}
		anchorFilter = " AND (" + strings.Join(terms, " OR ") + ")"
	}
	// Explicit partition pruning; do not rely on virtual row IDs or an engine
	// inferring the relationship between location and its stored range column.
	ranges := ""
	if x.PlacementSpan > 0 {
		keys := map[int64]bool{}
		for _, key := range before {
			keys[(key-1)/x.PlacementSpan] = true
		}
		ordered := make([]int64, 0, len(keys))
		for key := range keys {
			ordered = append(ordered, key)
		}
		slices.Sort(ordered)
		params := make([]string, 0, len(ordered))
		for _, key := range ordered {
			args = append(args, key)
			params = append(params, fmt.Sprintf("$%d", len(args)))
		}
		if len(params) == 0 {
			return authority.ErrInvariant
		}
		ranges = " AND placement_range IN (" + strings.Join(params, ",") + ")"
	}
	return trace.run("index_delete", tx, func() error {
		_, e := tx.ExecContext(ctx, "DELETE FROM lake."+scaleIdentifier(x.Table)+" WHERE tenant=$1 AND bucket IN ("+strings.Join(buckets, ",")+")"+ranges+anchorFilter+" AND "+pred, args...)
		return e
	})
}

func (x elementIndex) maintainLocated(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string, before, after map[string]int64, route indexDeleteRoute, trace locationTrace) error {
	if !x.Placement {
		return authority.ErrInvalid
	}
	if err := x.validate(c); err != nil {
		return err
	}
	revision, err := indexEpoch(ctx, tx, x.Source, tenant)
	if err != nil {
		return err
	}
	covered, err := x.covered(ctx, tx, c, tenant, revision)
	if err != nil {
		return err
	}
	if covered {
		source, _ := c.source(x.Source)
		if err = verifyLocations(ctx, tx, source.Table, tenant, after); err != nil {
			return err
		}
		if err = x.deleteLocated(ctx, tx, c, tenant, revision, before, route, trace); err != nil {
			return err
		}
		pred, args, err := locationPredicate("r.location", tenant, after)
		if err != nil {
			return err
		}
		q, err := x.selectElements(c, " AND "+pred)
		if err != nil {
			return err
		}
		if err = trace.run("index_insert", tx, func() error {
			_, e := tx.ExecContext(ctx, "INSERT INTO lake."+scaleIdentifier(x.Table)+" "+q, args...)
			return e
		}); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE lake.index_coverage SET revision=? WHERE index_id=? AND tenant=?", revision+1, x.ID, tenant); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE lake.source_epochs SET revision=? WHERE source=? AND tenant=?", revision+1, x.Source, tenant)
	return err
}

type locatedPublisher struct {
	db         *sql.DB
	locator    *authority.Locator
	c          scaleCatalog
	x          elementIndex
	trace      locationTrace
	fusedProof bool // qualification-only combined typed verification/old-value scan
}
type locationTrace func(string, *sql.Tx, func() error) error

func (trace locationTrace) run(label string, tx *sql.Tx, work func() error) error {
	if trace == nil {
		return work()
	}
	return trace(label, tx, work)
}

type locatedJournal struct {
	Previous, Revision int64
	Locations          []authority.RecordLocation
}

// Called on every publication attempt, including a newly opened publisher.
// The immutable pending body is committed in the SAME lake transaction as data.
// No background goroutine acknowledges data it cannot prove is indexed.
func (p locatedPublisher) recover(ctx context.Context) error {
	var body string
	rows, err := p.db.QueryContext(ctx, "SELECT body FROM lake.locator_pending")
	if err != nil {
		return err
	}
	count := 0
	for rows.Next() {
		count++
		if count > 1 {
			rows.Close()
			return authority.ErrInvariant
		}
		if err = rows.Scan(&body); err != nil {
			rows.Close()
			return err
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || count == 0 {
		return err
	}
	var journal locatedJournal
	if err = json.Unmarshal([]byte(body), &journal); err != nil {
		return err
	}
	if journal.Previous <= 0 || journal.Revision != journal.Previous+1 || len(journal.Locations) == 0 || len(journal.Locations) > 1024 {
		return authority.ErrInvariant
	}
	err = p.locator.Advance(ctx, p.x.Source, "a", journal.Previous, journal.Revision, journal.Locations)
	if errors.Is(err, authority.ErrRevision) {
		// PostgreSQL may have committed before its acknowledgment was lost.
		ids := []string{}
		for _, v := range journal.Locations {
			ids = append(ids, v.ID)
		}
		got, e := p.locator.Resolve(ctx, p.x.Source, "a", journal.Revision, ids)
		if e != nil {
			return e
		}
		for _, v := range journal.Locations {
			key, ok := got[v.ID]
			if v.Deleted && ok || !v.Deleted && (!ok || key != v.Key) {
				return authority.ErrInvariant
			}
		}
		err = nil
	}
	if err != nil {
		return err
	}
	_, err = p.db.ExecContext(ctx, "DELETE FROM lake.locator_pending WHERE body=?", body)
	return err
}

// stopAfterCommit injects a lost process/ack before PostgreSQL publication. A
// subsequent publish automatically reconciles the journal before doing new work.
func (p locatedPublisher) publish(ctx context.Context, deltas []selectiveDelta, stopAfterCommit bool) error {
	if len(deltas) == 0 || len(deltas) > 1024 {
		return authority.ErrInvalid
	}
	ids := make([]string, len(deltas))
	seen := map[string]bool{}
	bytes := 0
	for i, d := range deltas {
		if d.ID == "" || seen[d.ID] || !json.Valid(d.Data) {
			return authority.ErrInvalid
		}
		seen[d.ID] = true
		ids[i] = d.ID
		bytes += len(d.Data)
		if bytes > 8<<20 {
			return authority.ErrInvalid
		}
	}
	if err := p.trace.run("recover_before", nil, func() error { return p.recover(ctx) }); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	revision, err := indexEpoch(ctx, tx, p.x.Source, "a")
	if err != nil {
		return err
	}
	var before map[string]int64
	err = p.trace.run("locator_resolve", nil, func() error {
		var e error
		before, e = p.locator.Resolve(ctx, p.x.Source, "a", revision, ids)
		return e
	})
	if err != nil {
		return err
	}
	var deleteRoute indexDeleteRoute
	if p.fusedProof {
		if err = p.trace.run("verify_raw_events", tx, func() error { return verifyLocations(ctx, tx, "raw_events", "a", before) }); err != nil {
			return err
		}
		deleteRoute, err = p.x.verifyTypedRoute(ctx, tx, p.c, "a", before, p.trace)
		// Explicit anchor equalities remain an ABBA control only: the native
		// fresh-scatter comparison showed no file-pruning benefit over IN.
	} else {
		// Never turn corrupt/stale placement metadata into an insert or absence.
		for _, table := range []string{"raw_events", "join_events"} {
			if err = p.trace.run("verify_"+table, tx, func() error { return verifyLocations(ctx, tx, table, "a", before) }); err != nil {
				return err
			}
		}
		deleteRoute, err = p.x.prepareDeleteRoute(ctx, tx, p.c, "a", before, p.trace)
	}
	if err != nil {
		return err
	}
	var next int64
	if err = tx.QueryRowContext(ctx, "SELECT next_key FROM lake.location_head").Scan(&next); err != nil {
		return err
	}
	if next <= 0 || next > int64(^uint64(0)>>1)-int64(len(deltas)) {
		return authority.ErrInvariant
	}
	after := map[string]int64{}
	journal := locatedJournal{Previous: revision, Revision: revision + 1}
	type staged struct {
		selectiveDelta
		Location int64 `json:"location"`
	}
	stage := []staged{}
	for _, d := range deltas {
		key := int64(0)
		if !d.Deleted {
			key = next
			next++
			after[d.ID] = key
		}
		stage = append(stage, staged{d, key})
		journal.Locations = append(journal.Locations, authority.RecordLocation{ID: d.ID, Key: key, Deleted: d.Deleted})
	}
	body, err := json.Marshal(stage)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE located_delta AS SELECT value->>'id' AS id,(value->>'deleted')::BOOLEAN AS deleted,(value->'data')::VARCHAR AS data,(value->>'location')::BIGINT AS location FROM json_each(?)`, string(body)); err != nil {
		return err
	}
	pred, args, err := locationPredicate("location", "a", before)
	if err != nil {
		return err
	}
	for _, table := range []string{"raw_events", "join_events"} {
		if err = p.trace.run("delete_"+table, tx, func() error {
			_, e := tx.ExecContext(ctx, "DELETE FROM lake."+table+" WHERE tenant=$1 AND "+pred, args...)
			return e
		}); err != nil {
			return err
		}
	}
	for i, q := range []string{
		"INSERT INTO lake.raw_events SELECT 'a',id,data,location FROM located_delta WHERE NOT deleted",
		`INSERT INTO lake.join_events SELECT 'a',id,doc.account,doc.owner,doc.payload,doc.items,location FROM (SELECT id,location,json_transform(data,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}') AS doc FROM located_delta WHERE NOT deleted)`,
	} {
		if err = p.trace.run(fmt.Sprintf("source_insert_%d", i), tx, func() error {
			_, e := tx.ExecContext(ctx, q)
			return e
		}); err != nil {
			return err
		}
	}
	if err = p.x.maintainLocated(ctx, tx, p.c, "a", before, after, deleteRoute, p.trace); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.location_head SET next_key=?", next); err != nil {
		return err
	}
	body, err = json.Marshal(journal)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.locator_pending VALUES (?)", string(body)); err != nil {
		return err
	}
	if err = p.trace.run("lake_commit", nil, tx.Commit); err != nil {
		return err
	}
	if stopAfterCommit {
		return errLocatedCrash
	}
	return p.trace.run("locator_publish_and_clear", nil, func() error { return p.recover(ctx) })
}

var errLocatedCrash = errors.New("injected stop after lake commit")
