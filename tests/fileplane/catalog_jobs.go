package fileplane

// Sparse, collection-scoped catalog trees. Every mutation in an enrolled domain
// invalidates its leaf and ancestors in the publication transaction. Missing
// children then mean no records in that subtree, not a missing profile job.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

const catalogSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_catalog_domains (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains
);
CREATE TABLE IF NOT EXISTS qualification.file_catalog_collections (
 namespace TEXT NOT NULL REFERENCES qualification.file_catalog_domains,
 collection_key TEXT NOT NULL, tenant_key TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 PRIMARY KEY(namespace,collection_key)
);
CREATE INDEX IF NOT EXISTS file_catalog_tenant ON qualification.file_catalog_collections(namespace,tenant_key,collection_key);
CREATE TABLE IF NOT EXISTS qualification.file_catalog_nodes (
 namespace TEXT NOT NULL, collection_key TEXT NOT NULL, tenant_key TEXT NOT NULL, prefix TEXT NOT NULL CHECK(prefix ~ '^[0-9a-f]{0,64}$'),
 generation BIGINT NOT NULL DEFAULT 1 CHECK(generation>0),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','ready','refused')),
 queued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), reason TEXT NOT NULL DEFAULT '',
 summary JSONB, merge_state BYTEA,
 PRIMARY KEY(namespace,collection_key,prefix),
 FOREIGN KEY(namespace,collection_key) REFERENCES qualification.file_catalog_collections
);
ALTER TABLE qualification.file_catalog_nodes ADD COLUMN IF NOT EXISTS incarnation UUID NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE qualification.file_catalog_nodes ADD COLUMN IF NOT EXISTS string_ranges JSONB;
CREATE INDEX IF NOT EXISTS file_catalog_pending ON qualification.file_catalog_nodes(namespace,queued_at,collection_key,prefix) WHERE status='pending';
CREATE INDEX IF NOT EXISTS file_catalog_retry ON qualification.file_catalog_nodes(namespace,queued_at,collection_key,prefix) WHERE status='refused' AND reason IN ('slice profile refused','private evidence unavailable');
CREATE INDEX IF NOT EXISTS file_catalog_prefix ON qualification.file_catalog_nodes(namespace,tenant_key,prefix,collection_key);
CREATE INDEX IF NOT EXISTS file_catalog_empty ON qualification.file_catalog_nodes(namespace,(length(prefix)) DESC,collection_key,prefix)
 WHERE status='ready' AND prefix<>'' AND summary->>'coverage_complete'='true' AND summary->>'records_seen'='0' AND summary->>'records_profiled'='0';
CREATE TABLE IF NOT EXISTS qualification.file_catalog_splits (
 namespace TEXT NOT NULL REFERENCES qualification.file_catalog_domains,
 tenant_key TEXT NOT NULL, tenant TEXT NOT NULL, prefix TEXT NOT NULL,
 after_key TEXT NOT NULL DEFAULT '', queued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,tenant_key,prefix)
);
CREATE INDEX IF NOT EXISTS file_catalog_split_queue ON qualification.file_catalog_splits(namespace,queued_at,tenant_key,prefix);
`

func catalogHash(parts ...string) string {
	b, _ := json.Marshal(parts)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}
func catalogLimits() jsonprofile.Limits {
	l := jsonprofile.DefaultLimits()
	l.Fields = 64
	l.MetadataBytes = 32 << 10
	l.Records = 1024
	return l
}

type catalogTarget struct {
	Scope  jsonprofile.Collection
	Prefix string
}

// Shared with the index-growth probe so qualification measures the actual
// keyed invalidation path rather than a filtered UPDATE approximation.
const catalogInvalidateNodesSQL = `INSERT INTO qualification.file_catalog_nodes AS nodes(namespace,collection_key,tenant_key,prefix)
 SELECT $1,k,c.tenant_key,p FROM unnest($2::text[],$3::text[]) v(k,p) JOIN qualification.file_catalog_collections c ON c.namespace=$1 AND c.collection_key=v.k
 ON CONFLICT(namespace,collection_key,prefix) DO UPDATE SET generation=nodes.generation+1,status='pending',search_state='pending',summary=NULL,merge_state=NULL,string_ranges=NULL,reason='',queued_at=CASE WHEN nodes.status='pending' THEN nodes.queued_at ELSE clock_timestamp() END`

func catalogEnrolled(ctx context.Context, tx *sql.Tx, ns string) (bool, error) {
	var yes bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_domains WHERE namespace=$1)`, ns).Scan(&yes)
	return yes, err
}

// Domain lock is already owned by the publication/split transaction. Work is
// deduplicated by collection/prefix and issued in bounded SQL batches. There is
// no all-collection or all-leaf lookup on a record write.
func invalidateCatalog(ctx context.Context, tx *sql.Tx, ns string, targets []catalogTarget) error {
	if len(targets) > 4096 {
		return errors.New("catalog invalidation budget")
	}
	enrolled, err := catalogEnrolled(ctx, tx, ns)
	if err != nil || !enrolled {
		return err
	}
	identities := map[string]jsonprofile.Collection{}
	nodes := map[string]map[string]bool{}
	for _, target := range targets {
		if err := target.Scope.Validate(); err != nil {
			return err
		}
		if len(target.Prefix) > 64 || strings.Trim(target.Prefix, "0123456789abcdef") != "" {
			return errors.New("catalog prefix")
		}
		key := catalogHash(target.Scope.TenantID, target.Scope.CollectionID)
		if prior, ok := identities[key]; ok && prior != target.Scope {
			return jsonprofile.ErrEvidence
		}
		identities[key] = target.Scope
		if nodes[key] == nil {
			nodes[key] = map[string]bool{}
		}
		for i := 0; i <= len(target.Prefix); i++ {
			nodes[key][target.Prefix[:i]] = true
		}
	}
	var keys []string
	for key := range identities {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for start := 0; start < len(keys); start += 64 {
		batch := keys[start:min(start+64, len(keys))]
		var tenants, collections, tenantKeys []string
		for _, key := range batch {
			scope := identities[key]
			tenants = append(tenants, scope.TenantID)
			collections = append(collections, scope.CollectionID)
			tenantKeys = append(tenantKeys, catalogHash(scope.TenantID))
		}
		r, e := tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_collections(namespace,collection_key,tenant_key,tenant,collection)
 SELECT $1,k,tk,t,c FROM unnest($2::text[],$3::text[],$4::text[],$5::text[]) v(k,tk,t,c)
 ON CONFLICT(namespace,collection_key) DO UPDATE SET collection=EXCLUDED.collection WHERE file_catalog_collections.tenant=EXCLUDED.tenant AND file_catalog_collections.collection=EXCLUDED.collection`, ns, batch, tenantKeys, tenants, collections)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		if n != int64(len(batch)) {
			return jsonprofile.ErrEvidence
		}
	}
	var nk, np []string
	flush := func() error {
		if len(nk) == 0 {
			return nil
		}
		_, e := tx.ExecContext(ctx, catalogInvalidateNodesSQL, ns, nk, np)
		nk = nil
		np = nil
		return e
	}
	for _, key := range keys {
		var prefixes []string
		for prefix := range nodes[key] {
			prefixes = append(prefixes, prefix)
		}
		sort.Strings(prefixes)
		for _, prefix := range prefixes {
			nk = append(nk, key)
			np = append(np, prefix)
			if len(nk) == 128 {
				if err = flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

func enqueueCatalogSplit(ctx context.Context, tx *sql.Tx, s SplitPlan) error {
	yes, err := catalogEnrolled(ctx, tx, s.Namespace)
	if err != nil || !yes {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_splits(namespace,tenant_key,tenant,prefix) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, s.Namespace, catalogHash(s.Tenant), s.Tenant, s.Prefix)
	return err
}

type catalogAttempt struct {
	Namespace, Key, Prefix   string
	Incarnation              string
	Scope                    jsonprofile.Collection
	Generation, RouteVersion int64
	Evidence                 *jsonprofile.Evidence
	Status, Reason           string
}

var ErrCatalogStale = errors.New("catalog inputs changed")

// A read-only repeatable snapshot captures the node and immediate dependencies.
// The transaction ends before decoding/merging. No remote query or reader lease
// is created: after a crash, pure computation can safely run again.
func (p *Plane) catalogPrepare(ctx context.Context, ns string) (*catalogAttempt, error) {
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	a := &catalogAttempt{Namespace: ns, Status: "ready"}
	err = tx.QueryRowContext(ctx, `SELECT n.collection_key,n.prefix,n.generation,c.tenant,c.collection,r.version,n.incarnation::text FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key) JOIN qualification.file_routing_domains r USING(namespace) WHERE n.namespace=$1 AND n.status='pending' ORDER BY n.queued_at,n.collection_key,n.prefix LIMIT 1`, ns).Scan(&a.Key, &a.Prefix, &a.Generation, &a.Scope.TenantID, &a.Scope.CollectionID, &a.RouteVersion, &a.Incarnation)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var splitting bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2)`, ns, catalogHash(a.Scope.TenantID)).Scan(&splitting); err != nil {
		return nil, err
	}
	if splitting {
		a.Status = "pending"
		a.Reason = "routing migration pending"
		return a, nil
	}
	var slice string
	err = tx.QueryRowContext(ctx, `SELECT slice FROM qualification.file_routes WHERE namespace=$1 AND tenant=$2 AND prefix=$3 AND retired IS NULL`, ns, a.Scope.TenantID, a.Prefix).Scan(&slice)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err == nil {
		var status string
		var public, private []byte
		err = tx.QueryRowContext(ctx, `SELECT status,summary,merge_state FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, slice).Scan(&status, &public, &private)
		if errors.Is(err, sql.ErrNoRows) || status == "pending" {
			a.Status = "pending"
			a.Reason = "slice profile pending"
			return a, nil
		}
		if err != nil {
			return nil, err
		}
		var paged SliceProfile
		if status == "ready" && json.Unmarshal(public, &paged) == nil && paged.CollectionPages != "" {
			a.Evidence, err = readPagedCollection(ctx, tx, ns, a.Scope.TenantID, a.Prefix, a.Scope.CollectionID, &paged, private)
			if err != nil {
				a.Status = "refused"
				a.Reason = "private evidence unavailable"
				return a, nil
			}
			return a, tx.Commit()
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		if status != "ready" {
			a.Status = "refused"
			a.Reason = "slice profile refused"
			return a, nil
		}
		var summary SliceProfile
		if err = json.Unmarshal(public, &summary); err != nil {
			return nil, err
		}
		states, e := decodeSliceEvidence(&summary, private)
		if e != nil {
			a.Status = "refused"
			a.Reason = "private evidence unavailable"
			return a, nil
		}
		for _, state := range states {
			if state.Summary().Source.Collection == a.Scope {
				if state.Partition() != a.Prefix {
					return nil, jsonprofile.ErrEvidence
				}
				a.Evidence = state
				return a, nil
			}
		}
		if !summary.Complete {
			a.Status = "refused"
			a.Reason = "collection absence not proven"
			return a, nil
		}
		prof, e := jsonprofile.New(jsonprofile.Source{Collection: a.Scope, Slice: slice, Snapshot: fmt.Sprintf("%s@%d", ns, summary.RawSnapshot)}, catalogLimits())
		if e != nil {
			return nil, e
		}
		a.Evidence, e = prof.Evidence(a.Prefix)
		return a, e
	}
	var prefixes []string
	for _, digit := range "0123456789abcdef" {
		prefixes = append(prefixes, a.Prefix+string(digit))
	}
	rows, err := tx.QueryContext(ctx, `SELECT prefix,status,merge_state FROM qualification.file_catalog_nodes WHERE namespace=$1 AND collection_key=$2 AND prefix=ANY($3::text[])`, ns, a.Key, prefixes)
	if err != nil {
		return nil, err
	}
	private := map[string][]byte{}
	statuses := map[string]string{}
	for rows.Next() {
		var prefix, status string
		var data []byte
		if err = rows.Scan(&prefix, &status, &data); err != nil {
			break
		}
		statuses[prefix] = status
		private[prefix] = data
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	// Pending wins over refusal, so a root is not left refused while another
	// child is still rebuilding. Writes already invalidated every ancestor.
	for _, status := range statuses {
		if status == "pending" {
			a.Status = "pending"
			a.Reason = "child pending"
			return a, nil
		}
	}
	for _, status := range statuses {
		if status == "refused" {
			a.Status = "refused"
			a.Reason = "child refused"
			return a, nil
		}
	}
	var children []*jsonprofile.Evidence
	for _, prefix := range prefixes {
		var state *jsonprofile.Evidence
		if data, ok := private[prefix]; ok {
			state, err = jsonprofile.DecodeEvidence(data)
		} else {
			var prof *jsonprofile.Profiler
			prof, err = jsonprofile.New(jsonprofile.Source{Collection: a.Scope, Slice: "catalog-empty:" + prefix, Snapshot: fmt.Sprintf("catalog:%d", a.Generation)}, catalogLimits())
			if err == nil {
				state, err = prof.Evidence(prefix)
			}
		}
		if err != nil {
			a.Status = "refused"
			a.Reason = "invalid child evidence"
			return a, nil
		}
		children = append(children, state)
	}
	a.Evidence, err = jsonprofile.Aggregate(jsonprofile.Source{Collection: a.Scope, Slice: "catalog:" + a.Prefix, Snapshot: fmt.Sprintf("generation:%d", a.Generation)}, a.Prefix, children)
	if err != nil {
		a.Status = "refused"
		a.Reason = "aggregate evidence budget or incompatibility"
		return a, nil
	}
	return a, nil
}

func (p *Plane) catalogFinish(ctx context.Context, a *catalogAttempt) error {
	var public, private, ranges []byte
	var err error
	if a.Status == "ready" {
		if a.Evidence == nil {
			return jsonprofile.ErrEvidence
		}
		public, err = json.Marshal(a.Evidence.Summary())
		if err != nil {
			return err
		}
		private, err = a.Evidence.EncodePrivate()
		if err != nil {
			return err
		}
		if len(public) > 1<<20 || len(private) > 1<<20 {
			return jsonprofile.ErrEvidence
		}
		ranges, err = json.Marshal(a.Evidence.PrivateStringRanges())
		if err != nil || len(ranges) > 64<<10 {
			return jsonprofile.ErrEvidence
		}
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch, version int64
	if err = tx.QueryRowContext(ctx, `SELECT d.epoch,r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE namespace=$1 FOR UPDATE OF d`, a.Namespace).Scan(&epoch, &version); err != nil {
		return err
	}
	if version != a.RouteVersion {
		return ErrCatalogStale
	}
	r, err := tx.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET status=$5,summary=$6,merge_state=$7,reason=$8,string_ranges=$10,queued_at=clock_timestamp() WHERE namespace=$1 AND collection_key=$2 AND prefix=$3 AND generation=$4 AND status='pending' AND incarnation=$9::uuid`, a.Namespace, a.Key, a.Prefix, a.Generation, a.Status, public, private, a.Reason, a.Incarnation, ranges)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrCatalogStale
	}
	if err = publishCatalogTerms(ctx, tx, a); err != nil {
		return err
	}
	if a.Status == "ready" && catalogEmpty(a.Evidence) && a.Prefix != "" {
		if err = deleteEmptyCatalogNode(ctx, tx, a); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Public for the background worker and fault-injection qualification, not an
// endpoint accepting caller-generated evidence. Nodes stay pending until commit.
// The boolean means useful progress, not merely rotating a blocked queue entry.
// Returning false on a pending dependency lets the profiler run that dependency
// instead of spending its next sixteen scheduling slots polling the same node.
func (p *Plane) catalogStep(ctx context.Context, ns string, prepared func(*catalogAttempt)) (bool, error) {
	if !namespacePattern.MatchString(ns) {
		return false, errors.New("catalog namespace")
	}
	// Indexed scheduling hints only. Queue membership is re-read by each
	// existing fenced operation. Work arriving after this snapshot waits at
	// most until another poll; this cannot make stale evidence current.
	var split, prune, retry, pending, conjunctionPending bool
	err := p.DB.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1),
 EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='ready' AND prefix<>'' AND summary->>'coverage_complete'='true' AND summary->>'records_seen'='0' AND summary->>'records_profiled'='0'),
 EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='refused' AND reason IN ('slice profile refused','private evidence unavailable') AND queued_at<clock_timestamp()-interval '5 seconds'),
 EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending'),
 EXISTS(SELECT 1 FROM qualification.file_catalog_published WHERE namespace=$1 AND conjunction_keys IS NULL)`, ns).Scan(&split, &prune, &retry, &pending, &conjunctionPending)
	if err != nil {
		return false, err
	}
	if split {
		if worked, err := p.catalogSplitStep(ctx, ns); worked || err != nil {
			return worked, err
		}
	}
	if prune {
		if worked, err := p.catalogPruneStep(ctx, ns); worked || err != nil {
			return worked, err
		}
	}
	if retry {
		if worked, err := p.catalogRetryStep(ctx, ns); worked || err != nil {
			return worked, err
		}
	}
	// One bounded derived-index repair alongside normal profiling: do not wait
	// for a continuously ingesting namespace to have an empty pending queue.
	backfilled := false
	if conjunctionPending {
		backfilled, err = p.catalogConjunctionBackfill(ctx, ns)
		if err != nil {
			return backfilled, err
		}
	}
	if !pending {
		if backfilled {
			return true, nil
		}
		return p.catalogSearchBackfill(ctx, ns, nil)
	}
	a, err := p.catalogPrepare(ctx, ns)
	if err != nil || a == nil {
		return backfilled, err
	}
	if prepared != nil {
		prepared(a)
	}
	err = p.catalogFinish(ctx, a)
	if errors.Is(err, ErrCatalogStale) {
		return true, nil
	}
	return backfilled || a.Status != "pending", err
}

// Retry only recoverable leaf dependency refusals, one indexed candidate at a
// time after five seconds. A rebuilt profile can unblock the catalog without a
// new caller write. Field/merge budget refusals are not hot-looped as transients.
func (p *Plane) catalogRetryStep(ctx context.Context, ns string) (bool, error) {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return false, err
	}
	var key, prefix, tenant, collection string
	err = tx.QueryRowContext(ctx, `SELECT n.collection_key,n.prefix,c.tenant,c.collection FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key) WHERE n.namespace=$1 AND n.status='refused' AND n.reason IN ('slice profile refused','private evidence unavailable') AND n.queued_at<clock_timestamp()-interval '5 seconds' ORDER BY n.queued_at,n.collection_key,n.prefix LIMIT 1`, ns).Scan(&key, &prefix, &tenant, &collection)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var ready bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_routes r JOIN qualification.file_profile_jobs j ON j.namespace=r.namespace AND j.slice=r.slice WHERE r.namespace=$1 AND r.tenant=$2 AND r.prefix=$3 AND r.retired IS NULL AND j.status='ready' AND j.merge_state IS NOT NULL)`, ns, tenant, prefix).Scan(&ready)
	if err != nil {
		return false, err
	}
	if ready {
		err = invalidateCatalog(ctx, tx, ns, []catalogTarget{{jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, prefix}})
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET queued_at=clock_timestamp() WHERE namespace=$1 AND collection_key=$2 AND prefix=$3`, ns, key, prefix)
	}
	if err != nil {
		return false, err
	}
	return ready, tx.Commit()
}

// Strings are structural paths, not executable SQL or normalization rules.
func catalogMatches(path, query string) bool {
	path = strings.ToLower(path)
	for _, word := range strings.Fields(strings.ToLower(query)) {
		if !strings.Contains(path, word) {
			return false
		}
	}
	return true
}
