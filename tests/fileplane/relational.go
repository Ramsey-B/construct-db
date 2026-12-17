package fileplane

// First generic relational slice. The bounded raw compiler establishes semantics;
// fresh selected-string layouts execute via projected_relational.go instead.
// Neither path is a qualified large-data general relational executor yet.
import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

var ErrRelational = errors.New("relational request unsupported, stale or outside budget")

// Server-owned, explicitly declared execution relationship. Neither overlap
// estimates nor a model-generated description can admit a relationship.
type CollectionRelation struct {
	ID          string `json:"id"`
	Left        string `json:"left_collection"`
	Right       string `json:"right_collection"`
	LeftField   string `json:"left_field_id"`
	RightField  string `json:"right_field_id"`
	Description string `json:"description"`
}
type RelationalContext struct {
	Evidence string                         `json:"evidence,omitempty"`
	View     string                         `json:"view"`
	Relation CollectionRelation             `json:"relationship"`
	Fields   map[string][]jsonprofile.Field `json:"fields"`
}
type CollectionPredicate struct {
	Field string `json:"field_id"`
	Value string `json:"value"`
}
type CollectionQueryProposal struct {
	Status     string                `json:"status"`
	Relation   string                `json:"relation_id"`
	Result     string                `json:"result"`
	Predicates []CollectionPredicate `json:"predicates"`
}
type PreparedCollectionQuery struct {
	namespace, reader, view, sql, result, collection string
	tenant                                           string
	coverageSQL                                      string
	coverageProof                                    []ProjectionCoverage
	pair                                             RoutedPublication
	InputFiles                                       int
	InputBytes                                       int64
	InventoryOpens                                   int
	InventoryBytes                                   int64
	Projected                                        bool
	Pruning                                          *ProjectionPruning
	Directory                                        *CollectionDirectory
	selected                                         *projectedSlices
	countSQL                                         []string // disjoint left-count work units, one pinned view
}
type CollectionQueryRecord struct {
	ID   string `json:"id"`
	Body string `json:"body"` // Exact original bytes, not model output/reserialization.
}
type CollectionQueryResult struct {
	View           string                  `json:"catalog_view"`
	Snapshot       int64                   `json:"snapshot"`
	Collection     string                  `json:"collection"`
	Complete       bool                    `json:"complete"`
	Count          *int64                  `json:"count,omitempty"`
	Records        []CollectionQueryRecord `json:"records,omitempty"`
	Stats          trino.Stats             `json:"stats"`
	CoverageStats  *trino.Stats            `json:"coverage_stats,omitempty"`
	CoverageMethod string                  `json:"coverage_method,omitempty"`
	HydrationStats *trino.Stats            `json:"hydration_stats,omitempty"`
	HydrationFiles int                     `json:"hydration_files,omitempty"`
	HydrationBytes int64                   `json:"hydration_bytes,omitempty"`
	QueryBatches   int                     `json:"query_batches,omitempty"`
}

func DecodeCollectionQuery(b []byte) (CollectionQueryProposal, error) {
	var out CollectionQueryProposal
	if len(b) > 8192 || !utf8.Valid(b) {
		return out, ErrRelational
	}
	// Reject duplicate keys and ambiguous input instead of last-key-wins decode.
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "decode", CollectionID: "proposal"}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
	if p.Observe(b) != nil {
		return out, ErrRelational
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(&out) != nil {
		return out, ErrRelational
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return out, ErrRelational
	}
	return out, nil
}

func relationValid(tenant string, r CollectionRelation) bool {
	return r.ID != "" && len(r.ID) <= 128 && r.Left != r.Right && len(r.Description) <= 2048 &&
		(jsonprofile.Collection{TenantID: tenant, CollectionID: r.Left}).Validate() == nil &&
		(jsonprofile.Collection{TenantID: tenant, CollectionID: r.Right}).Validate() == nil
}

func relationCatalog(ctx context.Context, tx *sql.Tx, ns, tenant string, r CollectionRelation) (RelationalContext, error) {
	out := RelationalContext{Relation: r, Fields: map[string][]jsonprofile.Field{}}
	if !namespacePattern.MatchString(ns) || !relationValid(tenant, r) {
		return out, ErrRelational
	}
	var splitting bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2)`, ns, catalogHash(tenant)).Scan(&splitting); err != nil {
		return out, err
	}
	if splitting {
		return out, ErrRelational
	}
	bindings := []string{ns, tenant, r.ID, r.Left, r.Right, r.LeftField, r.RightField, r.Description}
	for _, col := range []string{r.Left, r.Right} {
		var generation int64
		var status string
		var b []byte
		err := tx.QueryRowContext(ctx, `SELECT n.generation,n.status,n.summary FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key) WHERE n.namespace=$1 AND n.collection_key=$2 AND n.prefix='' AND c.tenant=$3 AND c.collection=$4`, ns, catalogHash(tenant, col), tenant, col).Scan(&generation, &status, &b)
		if err != nil {
			return out, err
		}
		var s jsonprofile.Summary
		if status != "ready" || len(b) > 1<<20 || json.Unmarshal(b, &s) != nil || !s.Complete || s.Version != jsonprofile.Version || s.Source.Collection != (jsonprofile.Collection{TenantID: tenant, CollectionID: col}) || len(s.Fields) > 64 {
			return out, ErrRelational
		}
		out.Fields[col] = s.Fields
		bindings = append(bindings, fmt.Sprint(generation), string(b))
	}
	out.View = catalogHash(bindings...)
	b, _ := json.Marshal(out)
	if len(b) > 32768 {
		return out, ErrRelational
	}
	return out, nil
}

func (p *Plane) ReadRelationalContext(ctx context.Context, ns, tenant string, r CollectionRelation) (RelationalContext, error) {
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return RelationalContext{}, err
	}
	defer tx.Rollback()
	out, err := relationCatalog(ctx, tx, ns, tenant, r)
	if errors.Is(err, ErrRelational) {
		out, err = projectionRelationContext(ctx, tx, ns, tenant, r)
	}
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// The field ID must come from this exact catalog. Only string equality (null
// excluded), nested object paths, and one same-element array group are admitted.
func relationField(c RelationalContext, col, id string) (jsonprofile.Field, error) {
	for _, f := range c.Fields[col] {
		if f.ID == id {
			_, contracted := f.Types["string"]
			if f.Types["string"] == 0 && !(c.Evidence == projectionContextEvidence && contracted) {
				return f, ErrRelational
			}
			for kind := range f.Types {
				if kind != "string" && kind != "null" {
					return f, ErrRelational
				}
			}
			return f, nil
		}
	}
	return jsonprofile.Field{}, ErrRelational
}

// JSON-profile paths use bracketed JSON string keys. Decode each key rather than
// splitting on dots/brackets inside keys; never accept caller SQL/JSONPath code.
func relationPath(path string) (string, error) {
	if !strings.HasPrefix(path, "$") || len(path) > 2048 {
		return "", ErrRelational
	}
	left := path[1:]
	out := "$"
	for left != "" {
		if !strings.HasPrefix(left, `["`) {
			return "", ErrRelational
		}
		d := json.NewDecoder(strings.NewReader(left[1:]))
		var key string
		if d.Decode(&key) != nil {
			return "", ErrRelational
		}
		n := int(d.InputOffset()) + 1
		if n >= len(left) || left[n] != ']' {
			return "", ErrRelational
		}
		// Trino 483's quoted path tokenizer only recognizes escaped quotes
		// and backslashes, not JSON's \u/\n escapes. Keep other characters
		// literal inside the quoted subscript; the outer SQL literal is escaped
		// separately. Raw storage still accepts NUL keys, but this path refuses.
		if strings.ContainsRune(key, 0) {
			return "", ErrRelational
		}
		encoded := strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(key)
		out += `["` + encoded + `"]`
		left = left[n+1:]
	}
	return out, nil
}

func relationalSQL(ns, tenant string, snapshot int64, slices []string, c RelationalContext, proposal CollectionQueryProposal) (string, string, error) {
	if !namespacePattern.MatchString(ns) || snapshot <= 0 || len(slices) == 0 || len(slices) > 16 || proposal.Status != "ready" || proposal.Relation != c.Relation.ID || len(proposal.Predicates) > 8 {
		return "", "", ErrRelational
	}
	r := c.Relation
	lf, e := relationField(c, r.Left, r.LeftField)
	if e != nil || len(lf.ArrayAncestors) != 0 {
		return "", "", ErrRelational
	}
	rf, e := relationField(c, r.Right, r.RightField)
	if e != nil || len(rf.ArrayAncestors) != 0 {
		return "", "", ErrRelational
	}
	fieldExpr := func(alias, path string) (string, error) {
		p, e := relationPath(path)
		return "json_extract_scalar(" + alias + "," + sqlString(p) + ")", e
	}
	lex, e := fieldExpr("l.body", lf.Path)
	if e != nil {
		return "", "", e
	}
	rex, e := fieldExpr("r.body", rf.Path)
	if e != nil {
		return "", "", e
	}
	rootTests := []string{}
	arrayTests := []string{}
	arrayPath := ""
	seen := map[string]bool{}
	for _, v := range proposal.Predicates {
		if len(v.Value) > 1024 || !utf8.ValidString(v.Value) || strings.ContainsRune(v.Value, 0) || seen[v.Field] {
			return "", "", ErrRelational
		}
		seen[v.Field] = true
		f, e := relationField(c, r.Left, v.Field)
		if e != nil {
			return "", "", e
		}
		alias, path := "l.body", f.Path
		if len(f.ArrayAncestors) > 0 {
			if len(f.ArrayAncestors) != 1 {
				return "", "", ErrRelational
			}
			parent := f.ArrayAncestors[0]
			if arrayPath != "" && arrayPath != parent {
				return "", "", ErrRelational
			}
			arrayPath = parent
			if !strings.HasPrefix(f.Path, parent+"[]") {
				return "", "", ErrRelational
			}
			alias, path = "e", "$"+strings.TrimPrefix(f.Path, parent+"[]")
		}
		ex, e := fieldExpr(alias, path)
		if e != nil {
			return "", "", e
		}
		ex += "=" + sqlString(v.Value)
		if alias == "e" {
			arrayTests = append(arrayTests, ex)
		} else {
			rootTests = append(rootTests, ex)
		}
	}
	if arrayPath != "" {
		path, e := relationPath(arrayPath)
		if e != nil {
			return "", "", e
		}
		// A mixed scalar/array parent would silently lose rows if TRY were used.
		found := false
		for _, f := range c.Fields[r.Left] {
			if f.Path == arrayPath {
				found = true
				for kind := range f.Types {
					if kind != "array" && kind != "null" {
						return "", "", ErrRelational
					}
				}
			}
		}
		if !found {
			return "", "", ErrRelational
		}
		rootTests = append(rootTests, "any_match(CAST(json_extract(l.body,"+sqlString(path)+") AS ARRAY(JSON)), e -> ("+strings.Join(arrayTests, " AND ")+"))")
	}
	filter := "true"
	if len(rootTests) > 0 {
		filter = strings.Join(rootTests, " AND ")
	}
	var quoted []string
	for _, slice := range slices {
		quoted = append(quoted, sqlString(slice))
	}
	sort.Strings(quoted)
	base := fmt.Sprintf("lake.%s.raw FOR VERSION AS OF %d", ns, snapshot)
	source := func(col string) string {
		return "SELECT id,body FROM " + base + " WHERE tenant=" + sqlString(tenant) + " AND collection=" + sqlString(col) + " AND slice IN (" + strings.Join(quoted, ",") + ")"
	}
	// EXISTS counts/returns records, never join pairs. Duplicate relationship
	// values or repeated array elements cannot multiply a selected record.
	sqlText := "WITH lsrc AS (" + source(r.Left) + "), rsrc AS (" + source(r.Right) + ") "
	// A left selection does not require a related record: orphan source records
	// still count. Related-right selection uses an existence join, not pair count.
	col, from := r.Left, "lsrc l WHERE ("+filter+")"
	if strings.HasPrefix(proposal.Result, "right_") {
		col = r.Right
		from = "rsrc r WHERE EXISTS (SELECT 1 FROM lsrc l WHERE (" + filter + ") AND " + lex + "=" + rex + ")"
	}
	switch proposal.Result {
	case "left_count", "right_count":
		sqlText += "SELECT count(*) FROM " + from
	case "left_records", "right_records":
		alias := "l"
		if col == r.Right {
			alias = "r"
		}
		sqlText += "SELECT " + alias + ".id," + alias + ".body FROM " + from + " ORDER BY " + alias + ".id LIMIT 65"
	default:
		return "", "", ErrRelational
	}
	return sqlText, col, nil
}

// Authorization supplies tenant and the declared relation; a proposal cannot
// choose either. Catalog roots and the durable pin share the publication lock.
func (p *Plane) PrepareCollectionQuery(ctx context.Context, ns, tenant, reader, view string, r CollectionRelation, proposal CollectionQueryProposal) (*PreparedCollectionQuery, error) {
	return p.prepareCollectionQuery(ctx, ns, tenant, reader, view, r, proposal, nil)
}

// A federated schema union validates types across the full logical scope. The
// local catalog VIEW and coverage remain bound to the local pin; only field
// cards are supplied from the union so a missing local field can match zero rows.
func (p *Plane) prepareCollectionQuery(ctx context.Context, ns, tenant, reader, view string, r CollectionRelation, proposal CollectionQueryProposal, logical *RelationalContext) (*PreparedCollectionQuery, error) {
	return p.prepareCollectionQueryGuarded(ctx, ns, tenant, reader, view, r, proposal, logical, nil)
}

func (p *Plane) prepareCollectionQueryGuarded(ctx context.Context, ns, tenant, reader, view string, r CollectionRelation, proposal CollectionQueryProposal, logical *RelationalContext, guard func(*sql.Tx) error) (*PreparedCollectionQuery, error) {
	var c RelationalContext
	var coverageProof []ProjectionCoverage
	var directory *CollectionDirectory
	pair, err := p.pinCurrentExtra(ctx, ns, reader, true, func(tx *sql.Tx) error {
		var e error
		if guard != nil {
			if e = guard(tx); e != nil {
				return e
			}
		}
		if strings.HasPrefix(view, "projection:") {
			c, e = projectionRelationContext(ctx, tx, ns, tenant, r)
		} else {
			c, e = relationCatalog(ctx, tx, ns, tenant, r)
		}
		if e != nil {
			return e
		}
		if guard != nil && view == "" {
			view = c.View
		}
		if c.View != view {
			return ErrRelational
		}
		if logical != nil {
			if logical.Relation != r {
				return ErrRelational
			}
			c.Fields = logical.Fields
		}
		coverageProof, e = pinProjectionCoverage(ctx, tx, ns, reader, tenant, r)
		if e == nil && len(coverageProof) == 2 && c.Evidence != projectionContextEvidence {
			directory, e = pinCollectionDirectory(ctx, tx, ns, reader, tenant, c, coverageProof, proposal)
		}
		return e
	})
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = p.ReleasePin(cleanup, ns, reader)
		}
	}()
	var slices []string
	if directory != nil {
		slices = directory.Slices
	} else {
		rows, err := p.DB.QueryContext(ctx, `SELECT slice FROM qualification.file_routes WHERE namespace=$1 AND tenant=$2 AND born<=$3 AND (retired IS NULL OR retired>$3) ORDER BY prefix LIMIT 17`, ns, tenant, pair.RouteVersion)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var s string
			if err = rows.Scan(&s); err != nil {
				break
			}
			slices = append(slices, s)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	if len(slices) > 16 {
		return nil, ErrRelational
	}
	out := &PreparedCollectionQuery{namespace: ns, reader: reader, view: view, pair: pair, result: proposal.Result, tenant: tenant}
	out.coverageProof = coverageProof
	out.Directory = directory
	meta, _, err := p.maintenanceMetadata(ctx, pair.ItemsLocation)
	if err != nil {
		return nil, err
	}
	out.Projected = meta.CurrentSchema().Equals(projectedCollectionSchema("items"))
	if out.Projected && len(coverageProof) == 2 && coverageProof[0].Incomplete == 0 && coverageProof[1].Incomplete == 0 {
		left, e := p.readStringProjection(ctx, ns, jsonprofile.Collection{TenantID: tenant, CollectionID: r.Left})
		if e != nil {
			return nil, e
		}
		right, e := p.readStringProjection(ctx, ns, jsonprofile.Collection{TenantID: tenant, CollectionID: r.Right})
		if e != nil {
			return nil, e
		}
		// Semantic validation and definition binding must precede statistics use.
		out.sql, out.coverageSQL, out.collection, err = projectedRelationalSQL(ns, tenant, pair, slices, c, proposal, left, right)
		if err != nil {
			return nil, err
		}
		if coverageProof[0].Fingerprint != left.fingerprint() || coverageProof[1].Fingerprint != right.fingerprint() {
			return nil, ErrRelational
		}
		selected, stats, e := p.planProjectedSlices(ctx, pair, meta, slices, c, proposal, left, right)
		if errors.Is(e, errProjectionWorkUnit) && proposal.Result == "left_count" {
			// Each record and all of its array rows belong to exactly one pinned
			// slice. Only that additive count can be summed without cross-batch
			// DISTINCT/join state; related counts must retain their refusal.
			out.countSQL, e = projectedCountWorkUnits(ns, tenant, pair, c, proposal, left, right, selected.Left)
		}
		if e != nil {
			return nil, e
		}
		out.sql, out.coverageSQL, out.collection, err = projectedRelationalSQLSlices(ns, tenant, pair, slices, c, proposal, left, right, &selected)
		if err != nil {
			return nil, err
		}
		out.InputFiles, out.InputBytes = stats.SelectedFiles, stats.SelectedBytes
		out.InventoryOpens, out.InventoryBytes = stats.InventoryOpens, stats.InventoryBytes
		out.Pruning = &stats
		out.selected = &selected
		ok = true
		return out, nil
	}
	stages := []string{"raw"}
	if out.Projected {
		stages = []string{"items"}
	}
	for _, slice := range slices {
		for _, stage := range stages {
			inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "query-admission", slice, map[string]string{"raw": pair.RawLocation, "items": pair.ItemsLocation}}, stage)
			if e != nil {
				return nil, e
			}
			out.InputFiles += inv.Data + inv.Deletes
			out.InputBytes += inv.FileBytes
			out.InventoryOpens += inv.Opens
			out.InventoryBytes += inv.MetadataBytes
			if out.InputFiles > 32 || out.InputBytes > 8<<20 {
				return nil, ErrRelational
			}
		}
	}
	if out.Projected {
		left, e := p.readStringProjection(ctx, ns, jsonprofile.Collection{TenantID: tenant, CollectionID: r.Left})
		if e != nil {
			return nil, e
		}
		right, e := p.readStringProjection(ctx, ns, jsonprofile.Collection{TenantID: tenant, CollectionID: r.Right})
		if e != nil {
			return nil, e
		}
		out.sql, out.coverageSQL, out.collection, err = projectedRelationalSQL(ns, tenant, pair, slices, c, proposal, left, right)
		if err == nil && coverageProof != nil {
			if len(coverageProof) != 2 || coverageProof[0].Fingerprint != left.fingerprint() || coverageProof[1].Fingerprint != right.fingerprint() {
				return nil, ErrRelational
			}
		}
	} else {
		out.sql, out.collection, err = relationalSQL(ns, tenant, pair.RawSnapshot, slices, c, proposal)
	}
	if err != nil {
		return nil, err
	}
	ok = true
	return out, nil
}

// Caller retains the pin until proven terminal, including error/unknown outcomes.
// This Go boundary is not yet a durable submitted-query coordinator or HTTP API.
func (p *Plane) ExecuteCollectionQuery(ctx context.Context, q *trino.Client, a *PreparedCollectionQuery) (CollectionQueryResult, error) {
	var out CollectionQueryResult
	if a == nil || a.sql == "" {
		return out, ErrRelational
	}
	var savedProof, savedDirectory []byte
	if err := p.DB.QueryRowContext(ctx, `SELECT projection_coverage,collection_directory FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2 AND raw_snapshot=$3 AND route_version=$4 AND items_snapshot=$5`, a.namespace, a.reader, a.pair.RawSnapshot, a.pair.RouteVersion, a.pair.ItemsSnapshot).Scan(&savedProof, &savedDirectory); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return out, ErrRelational
		}
		return out, err
	}
	if err := verifyCollectionDirectory(savedDirectory, a.Directory); err != nil {
		return out, err
	}
	if len(a.coverageProof) > 0 {
		if err := verifyProjectionProof(savedProof, a.coverageProof); err != nil {
			return out, err
		}
		out.CoverageMethod = "publication-proof"
	} else if a.coverageSQL != "" {
		if len(savedProof) != 0 {
			return out, ErrRelational
		}
		coverage, e := q.Query(ctx, a.coverageSQL)
		if e != nil {
			return out, e
		}
		if len(coverage.Rows) != 1 || len(coverage.Rows[0]) != 1 || string(coverage.Rows[0][0]) != "0" {
			return out, ErrRelational
		}
		out.CoverageStats = &coverage.Stats
		out.CoverageMethod = "snapshot-scan"
	}
	var result trino.Result
	var err error
	if len(a.countSQL) != 0 {
		result, err = executeCountWorkUnits(ctx, q, a)
		out.QueryBatches = len(a.countSQL)
	} else {
		result, err = q.Query(ctx, a.sql)
		out.QueryBatches = 1
	}
	if err != nil {
		return out, err
	}
	out.View, out.Snapshot, out.Collection, out.Stats = a.view, a.pair.RawSnapshot, a.collection, result.Stats
	if strings.HasSuffix(a.result, "_count") {
		var count int64
		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || json.Unmarshal(result.Rows[0][0], &count) != nil || count < 0 {
			return out, ErrRelational
		}
		out.Count = &count
	} else {
		if a.Projected {
			ids, e := selectedRecordIDs(result.Rows)
			if e != nil {
				return out, e
			}
			if len(ids) == 0 {
				out.Complete = true
				return out, nil
			}
			hydrated, files, bytes, e := p.hydrateCollectionIDs(ctx, q, a, ids)
			if e != nil {
				return out, e
			}
			out.HydrationStats = &hydrated.Stats
			out.HydrationFiles = files
			out.HydrationBytes = bytes
			result = hydrated
			if e = verifyHydratedIDs(result.Rows, ids); e != nil {
				return out, e
			}
		}
		if len(result.Rows) > 64 {
			return out, ErrRelational
		}
		total := 0
		for _, row := range result.Rows {
			var rec CollectionQueryRecord
			if len(row) != 2 || json.Unmarshal(row[0], &rec.ID) != nil || json.Unmarshal(row[1], &rec.Body) != nil {
				return out, ErrRelational
			}
			total += len(rec.ID) + len(rec.Body)
			if total > 1<<20 {
				return CollectionQueryResult{}, ErrRelational
			}
			out.Records = append(out.Records, rec)
		}
	}
	out.Complete = true
	return out, nil
}
