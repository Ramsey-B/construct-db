package architecture

// Qualification-only physical access path. Definitions are server-owned, not
// model input. Coverage and data must be read/published in the SAME transaction.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/records"
)

type elementIndex struct {
	ID, Source, Table, Array, Anchor string
	Roots, Children                  []string
	Placement                        bool
	// Qualification-only layout candidate. Zero retains bucket-only partitioning.
	PlacementSpan int64
	// Requires a covered one-to-one positive placement mapping. Never derive
	// internal keys from caller ID syntax or use them outside a pinned revision.
	PhysicalIdentity bool
}

func (x elementIndex) fingerprint(c scaleCatalog) string {
	s, _ := c.source(x.Source)
	// Fingerprint covered structure, not changing sample counts/value statistics.
	// Bind the physical source table as well as the logical source identity.
	paths := append([]string{x.Array}, x.Roots...)
	paths = append(paths, x.Children...)
	shape := []any{}
	for _, path := range paths {
		for _, f := range s.Fields {
			if f.Path == path {
				types := []string{}
				for typ, n := range f.Types {
					if n > 0 {
						types = append(types, typ)
					}
				}
				sort.Strings(types)
				shape = append(shape, map[string]any{"path": f.Path, "segments": f.Segments, "array_depth": f.ArrayDepth, "types": types})
				break
			}
		}
	}
	b, _ := json.Marshal(struct {
		Definition  elementIndex
		SourceTable string
		Shape       []any
	}{x, s.Table, shape})
	return records.Hash(b)
}
func indexBucket(value string) string {
	s := sha256.Sum256([]byte(value))
	return hex.EncodeToString(s[:])[:1]
}

func (x elementIndex) parentIdentity() string {
	if x.PhysicalIdentity {
		return "parent_location"
	}
	return "parent_id"
}

type indexQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (x elementIndex) validatePlacementIdentity(ctx context.Context, q indexQueryer, c scaleCatalog, tenant string) error {
	if !x.PhysicalIdentity {
		return nil
	}
	s, err := c.source(x.Source)
	if err != nil {
		return err
	}
	var rows, ids, locations, invalid int64
	err = q.QueryRowContext(ctx, "SELECT count(*),count(DISTINCT id),count(DISTINCT location),count(*) FILTER (WHERE location IS NULL OR location<=0) FROM lake."+scaleIdentifier(s.Table)+" WHERE tenant=?", tenant).Scan(&rows, &ids, &locations, &invalid)
	if err != nil {
		return err
	}
	if rows != ids || rows != locations || invalid != 0 {
		return fmt.Errorf("physical parent identity requires unique IDs and positive unique placements")
	}
	return nil
}
func indexColumn(paths []string, path, prefix string) (string, error) {
	i := slices.Index(paths, path)
	if i < 0 {
		return "", fmt.Errorf("field outside index coverage")
	}
	return scaleIdentifier(fmt.Sprintf("%s%d", prefix, i)), nil
}

func (x elementIndex) validate(c scaleCatalog) error {
	if x.PlacementSpan < 0 || (x.PlacementSpan > 0 && !x.Placement) {
		return fmt.Errorf("placement ranges require stored positive placement keys")
	}
	if x.PhysicalIdentity && !x.Placement {
		return fmt.Errorf("physical parent identity requires placement coverage")
	}
	if x.ID == "" || x.Table == "" || len(x.Roots) > 8 || len(x.Children) == 0 || len(x.Children) > 8 || slices.Index(x.Children, x.Anchor) < 0 {
		return fmt.Errorf("invalid index definition")
	}
	s, err := c.source(x.Source)
	if err != nil {
		return err
	}
	a, err := scaleField(s, x.Array, nil, true)
	if err != nil {
		return err
	}
	for _, p := range x.Roots {
		if _, err := scaleField(s, p, nil, false); err != nil {
			return err
		}
	}
	for _, p := range x.Children {
		if _, err := scaleField(s, p, &a, false); err != nil {
			return err
		}
	}
	return nil
}

func (x elementIndex) selectElements(c scaleCatalog, subset string) (string, error) {
	return x.selectElementsPlan(c, subset, true)
}

// Keep the legacy late-filter form available for measured plan comparisons.
func (x elementIndex) selectElementsPlan(c scaleCatalog, subset string, prefilter bool) (string, error) {
	s, err := c.source(x.Source)
	if err != nil {
		return "", err
	}
	return x.selectElementsFrom(c, subset, prefilter, "lake."+scaleIdentifier(s.Table))
}

// Relation is server-owned compiler input, never model-provided SQL.
func (x elementIndex) selectElementsFrom(c scaleCatalog, subset string, prefilter bool, relation string) (string, error) {
	if err := x.validate(c); err != nil {
		return "", err
	}
	s, _ := c.source(x.Source)
	a, _ := scaleField(s, x.Array, nil, true)
	b := scaleCompiler{typed: true}
	arr, _ := b.access(a, "r", nil)
	anchor, _ := scaleField(s, x.Anchor, &a, false)
	anchorValue, _ := b.access(anchor, "u.element", &a)
	cols := []string{"r.tenant", "r.id AS parent_id", "u.ordinality AS element_ordinal", "coalesce(substr(sha256(" + anchorValue + "),1,1),'_') AS bucket"}
	for i, p := range x.Roots {
		f, _ := scaleField(s, p, nil, false)
		value, _ := b.access(f, "r", nil)
		cols = append(cols, value+" AS "+scaleIdentifier(fmt.Sprintf("r%d", i)))
	}
	for i, p := range x.Children {
		f, _ := scaleField(s, p, &a, false)
		value, _ := b.access(f, "u.element", &a)
		cols = append(cols, value+" AS "+scaleIdentifier(fmt.Sprintf("e%d", i)))
	}
	if x.Placement {
		cols = append(cols, "r.location AS parent_location")
	}
	if x.PlacementSpan > 0 {
		cols = append(cols, fmt.Sprintf("((r.location-1)//%d) AS placement_range", x.PlacementSpan))
	}
	parent := relation + " r"
	where := " WHERE r.tenant=$1" + subset
	if prefilter && subset != "" {
		// Restrict the parent relation before expanding arrays. Do not force a
		// full-source materialization for rebuilds (where subset is empty).
		parent = "(SELECT * FROM " + parent + where + ") r"
		where = ""
	}
	return "SELECT " + strings.Join(cols, ",") + " FROM " + parent + ", UNNEST(" + arr + ") WITH ORDINALITY AS u(element,ordinality)" + where, nil
}

func (x elementIndex) create(ctx context.Context, db *sql.DB, c scaleCatalog, tenant string) error {
	selectSQL, err := x.selectElements(c, "")
	if err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "CREATE TABLE lake."+scaleIdentifier(x.Table)+" AS "+selectSQL+" LIMIT 0", tenant); err != nil {
		return err
	}
	partitions := "tenant,bucket"
	if x.PlacementSpan > 0 {
		partitions += ",placement_range"
	}
	_, err = db.ExecContext(ctx, "ALTER TABLE lake."+scaleIdentifier(x.Table)+" SET PARTITIONED BY ("+partitions+")")
	return err
}

func indexEpoch(ctx context.Context, tx *sql.Tx, source, tenant string) (int64, error) {
	var revision int64
	var count int
	err := tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(revision),-1) FROM lake.source_epochs WHERE source=? AND tenant=?", source, tenant).Scan(&count, &revision)
	if err == nil && count != 1 {
		err = fmt.Errorf("missing or ambiguous source epoch")
	}
	return revision, err
}

func (x elementIndex) covered(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string, revision int64) (bool, error) {
	var count, valid int
	err := tx.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE revision=? AND fingerprint=? AND complete) FROM lake.index_coverage WHERE index_id=? AND tenant=?`, revision, x.fingerprint(c), x.ID, tenant).Scan(&count, &valid)
	return count == 1 && valid == 1, err
}

func (x elementIndex) rebuild(ctx context.Context, db *sql.DB, c scaleCatalog, tenant string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	revision, err := indexEpoch(ctx, tx, x.Source, tenant)
	if err != nil {
		return err
	}
	source, _ := c.source(x.Source)
	var rows, ids int64
	if err := tx.QueryRowContext(ctx, "SELECT count(*),count(DISTINCT id) FROM lake."+scaleIdentifier(source.Table)+" WHERE tenant=?", tenant).Scan(&rows, &ids); err != nil {
		return err
	}
	if rows != ids {
		return fmt.Errorf("index requires unique non-null parent IDs within tenant")
	}
	if err := x.validatePlacementIdentity(ctx, tx, c, tenant); err != nil {
		return err
	}
	selectSQL, err := x.selectElements(c, "")
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM lake."+scaleIdentifier(x.Table)+" WHERE tenant=?", tenant); err != nil {
		return err
	}
	anchorColumn, _ := indexColumn(x.Children, x.Anchor, "e")
	order := "bucket,"
	if x.PlacementSpan > 0 {
		order += "placement_range,"
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake."+scaleIdentifier(x.Table)+" "+selectSQL+" ORDER BY "+order+anchorColumn+","+x.parentIdentity()+",element_ordinal", tenant); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM lake.index_coverage WHERE index_id=? AND tenant=?", x.ID, tenant); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.index_coverage VALUES (?,?,?,?,true)", x.ID, tenant, revision, x.fingerprint(c)); err != nil {
		return err
	}
	return tx.Commit()
}

// Called by the writer transaction AFTER source replacement/deletion, BEFORE
// commit. A stale index never becomes complete merely by applying one delta.
// Every source write advances its epoch, even when maintenance cannot cover it.
func (x elementIndex) maintain(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant, id string) error {
	return x.maintainBatch(ctx, tx, c, tenant, []string{id})
}

// One source publication, one epoch advance, irrespective of batch size. The
// caller must replace/delete ALL listed source records before invoking this and
// roll back the whole transaction on error. Multiple indexes require a shared
// publication coordinator; calling this once per index is not that protocol.
func (x elementIndex) maintainBatch(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string, ids []string) error {
	if x.PhysicalIdentity {
		return fmt.Errorf("physical identity requires located publication and placement verification")
	}
	if len(ids) == 0 || len(ids) > 1024 {
		return fmt.Errorf("index delta requires 1..1024 IDs")
	}
	args := []any{tenant}
	params := []string{}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			return fmt.Errorf("duplicate ID in index delta request")
		}
		seen[id] = true
		args = append(args, id)
		params = append(params, fmt.Sprintf("$%d", len(args)))
	}
	in := " IN (" + strings.Join(params, ",") + ")"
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
		var rows, distinctIDs int
		if err := tx.QueryRowContext(ctx, "SELECT count(*),count(DISTINCT id) FROM lake."+scaleIdentifier(source.Table)+" WHERE tenant=$1 AND id"+in, args...).Scan(&rows, &distinctIDs); err != nil {
			return err
		}
		if rows != distinctIDs {
			return fmt.Errorf("duplicate parent ID in index delta")
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM lake."+scaleIdentifier(x.Table)+" WHERE tenant=$1 AND parent_id"+in, args...); err != nil {
			return err
		}
		selectSQL, err := x.selectElements(c, " AND r.id"+in)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake."+scaleIdentifier(x.Table)+" "+selectSQL, args...); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE lake.index_coverage SET revision=? WHERE index_id=? AND tenant=?", revision+1, x.ID, tenant); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE lake.source_epochs SET revision=? WHERE source=? AND tenant=?", revision+1, x.Source, tenant)
	return err
}

// compileSelective validates the logical plan first. Eligibility is a physical
// choice: every existential group needs an anchor equality for partition pruning.
// Broader/different-array plans retain full functionality via the typed fallback.
func (x elementIndex) compileSelective(c scaleCatalog, p scalePlan, tenant string) (string, []any, error) {
	return x.compileSelectiveFrom(c, p, tenant, "lake."+scaleIdentifier(x.Table))
}

func (x elementIndex) compileSelectiveFrom(c scaleCatalog, p scalePlan, tenant, relation string) (string, []any, error) {
	return x.compileSelectiveAccess(c, p, tenant, relation, true)
}

// Bucket predicates are an access hint, not a substitute for exact anchor
// equality. Unbucketed physical layouts should not manufacture/hash a bucket
// at read time. This choice is server-owned; anchor validation still applies.
func (x elementIndex) compileSelectiveAccess(c scaleCatalog, p scalePlan, tenant, relation string, bucketed bool) (string, []any, error) {
	if _, _, err := c.compile(p, tenant, true); err != nil {
		return "", nil, err
	}
	if err := x.validate(c); err != nil {
		return "", nil, err
	}
	if p.Source != x.Source || len(p.Any) == 0 {
		return "", nil, fmt.Errorf("index shape not applicable")
	}
	b := scaleCompiler{typed: true}
	ta := b.bind(tenant)
	rootWhere := []string{"tenant=" + ta}
	for _, w := range p.Where {
		col, err := indexColumn(x.Roots, w.Field, "r")
		if err != nil {
			return "", nil, err
		}
		rootWhere = append(rootWhere, col+"="+b.bind(w.Equals))
	}
	groups := []string{}
	for _, a := range p.Any {
		if a.Field != x.Array {
			return "", nil, fmt.Errorf("different array")
		}
		where := append([]string{}, rootWhere...)
		anchorFound := false
		for _, w := range a.Where {
			col, err := indexColumn(x.Children, w.Field, "e")
			if err != nil {
				return "", nil, err
			}
			where = append(where, col+"="+b.bind(w.Equals))
			if w.Field == x.Anchor {
				if bucketed {
					where = append(where, "bucket="+b.bind(indexBucket(w.Equals)))
				}
				anchorFound = true
			}
		}
		if !anchorFound {
			return "", nil, fmt.Errorf("no selective anchor in existential group")
		}
		groups = append(groups, "SELECT * FROM "+relation+" WHERE "+strings.Join(where, " AND "))
	}
	matches := "(" + groups[0] + ") r"
	identity := x.parentIdentity()
	for i, g := range groups[1:] {
		alias := fmt.Sprintf("g%d", i)
		matches += " SEMI JOIN (" + g + ") " + alias + " ON r." + identity + "=" + alias + "." + identity
	}
	if p.Operation == "record_count" {
		return "SELECT count(DISTINCT r." + identity + ") FROM " + matches, b.args, nil
	}
	var rel scaleRelationship
	for _, r := range c.Relationships {
		if r.ID == p.Relationship {
			rel = r
		}
	}
	dst, _ := c.source(rel.To)
	keys, joins := []string{}, []string{}
	for i, key := range rel.Keys {
		col, err := indexColumn(x.Roots, key[0], "r")
		if err != nil {
			return "", nil, err
		}
		name := scaleIdentifier(fmt.Sprintf("k%d", i))
		keys = append(keys, "r."+col+" AS "+name)
		f, _ := scaleField(dst, key[1], nil, false)
		right, _ := b.access(f, "t", nil)
		joins = append(joins, "q."+name+"="+right)
	}
	return "SELECT count(*) FROM lake." + scaleIdentifier(dst.Table) + " t SEMI JOIN (SELECT " + strings.Join(keys, ",") + " FROM " + matches + ") q ON " + strings.Join(joins, " AND ") + " WHERE t.tenant=" + ta, b.args, nil
}

// The two aggregates always return one row. Coverage must match exactly ONE
// source epoch and ONE complete index generation; max() is never used to choose
// among duplicate authority rows. All reads occur inside the caller's snapshot.
func (x elementIndex) readCoverage(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string) (int64, bool, error) {
	var epochs, generations int
	var revision, indexRevision int64
	var fingerprint string
	var complete bool
	err := tx.QueryRowContext(ctx, `SELECT e.n,e.revision,c.n,c.revision,c.fingerprint,c.complete
		FROM (SELECT count(*) AS n,coalesce(max(revision),-1) AS revision FROM lake.source_epochs WHERE source=$1 AND tenant=$2) e
		CROSS JOIN (SELECT count(*) AS n,coalesce(max(revision),-1) AS revision,
		coalesce(max(fingerprint),'') AS fingerprint,coalesce(bool_and(complete),false) AS complete
		FROM lake.index_coverage WHERE index_id=$3 AND tenant=$2) c`, x.Source, tenant, x.ID).Scan(&epochs, &revision, &generations, &indexRevision, &fingerprint, &complete)
	if err != nil {
		return 0, false, err
	}
	if epochs != 1 {
		return 0, false, fmt.Errorf("missing or ambiguous source epoch")
	}
	return revision, generations == 1 && indexRevision == revision && fingerprint == x.fingerprint(c) && complete, nil
}

type indexRoute struct {
	SQL                       string
	Args                      []any
	Name                      string
	Revision                  int64
	CompileTime, MetadataTime time.Duration
}

// combined=false preserves the prior two-statement route for controlled tests.
// Neither path reuses coverage across transactions or skips logical validation.
func (x elementIndex) routeSnapshot(ctx context.Context, tx *sql.Tx, c scaleCatalog, p scalePlan, tenant string, combined bool) (indexRoute, error) {
	started := time.Now()
	r := indexRoute{Revision: -1}
	baseline, args, err := c.compile(p, tenant, true)
	if err != nil {
		return r, err
	}
	r.SQL, r.Args, r.Name = baseline, args, "fallback_shape"
	indexed, indexArgs, err := x.compileSelective(c, p, tenant)
	r.CompileTime = time.Since(started)
	if err != nil {
		return r, nil
	}
	started = time.Now()
	var ok bool
	if combined {
		r.Revision, ok, err = x.readCoverage(ctx, tx, c, tenant)
	} else {
		r.Revision, err = indexEpoch(ctx, tx, x.Source, tenant)
		if err == nil {
			ok, err = x.covered(ctx, tx, c, tenant, r.Revision)
		}
	}
	r.MetadataTime = time.Since(started)
	if err != nil {
		return r, err
	}
	r.Name = "fallback_coverage"
	if !ok {
		return r, nil
	}
	r.SQL, r.Args, r.Name = indexed, indexArgs, "element_index"
	return r, nil
}

func (x elementIndex) route(ctx context.Context, tx *sql.Tx, c scaleCatalog, p scalePlan, tenant string) (string, []any, string, error) {
	// ABBA measurements did not establish a combined-lookup benefit. Preserve
	// the simpler default; the combined candidate remains opt-in in comparisons.
	r, err := x.routeSnapshot(ctx, tx, c, p, tenant, false)
	return r.SQL, r.Args, r.Name, err
}
