package fileplane

// One engine-side semi-join over a complete, pinned ownership vector. Local
// answers are never joined/summed in Go. This is a bounded synchronous execution
// unit, not an unbounded federation job scheduler or an online shard mover.
import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

type QuerySpaceContext struct {
	RelationalContext
	// Global KMV estimates are deliberately not approximated by summing local
	// estimates. Zero estimates in these cards mean unavailable, not empty.
	Cardinality string `json:"cardinality_evidence"`
	contexts    []RelationalContext
	domains     []QueryDomain
	ownership   string
}

func (p *Plane) ReadQuerySpaceContext(ctx context.Context, space, tenant string, r CollectionRelation) (QuerySpaceContext, error) {
	var out QuerySpaceContext
	ds, ownership, err := p.queryDomains(ctx, space, tenant)
	if err != nil {
		return out, err
	}
	out.domains, out.ownership = ds, ownership
	out.Relation = r
	out.Fields = map[string][]jsonprofile.Field{}
	out.Cardinality = "unavailable-across-domains"
	bindings := []string{space, tenant, ownership}
	merged := map[string]map[string]jsonprofile.Field{}
	for _, d := range ds {
		c, e := p.ReadRelationalContext(ctx, d.Namespace, tenant, r)
		if e != nil {
			return out, e
		}
		out.contexts = append(out.contexts, c)
		bindings = append(bindings, d.Namespace, c.View)
		for col, fs := range c.Fields {
			if merged[col] == nil {
				merged[col] = map[string]jsonprofile.Field{}
			}
			for _, f := range fs {
				v, exists := merged[col][f.ID]
				if !exists {
					v = f
					v.Documents = 0
					v.Occurrences = 0
					v.Types = map[string]int64{}
					v.Formats = map[string]int64{}
					v.DistinctEstimate = 0
					v.DistinctApproximate = true
					v.ValueCoverageComplete = false
				}
				if v.Path != f.Path || strings.Join(v.ArrayAncestors, "\x00") != strings.Join(f.ArrayAncestors, "\x00") || f.Documents > math.MaxInt64-v.Documents || f.Occurrences > math.MaxInt64-v.Occurrences {
					return out, ErrRelational
				}
				v.Documents += f.Documents
				v.Occurrences += f.Occurrences
				for k, n := range f.Types {
					if n > math.MaxInt64-v.Types[k] {
						return out, ErrRelational
					}
					v.Types[k] += n
				}
				for k, n := range f.Formats {
					if n > math.MaxInt64-v.Formats[k] {
						return out, ErrRelational
					}
					v.Formats[k] += n
				}
				merged[col][f.ID] = v
			}
			if len(merged[col]) > 64 {
				return out, ErrRelational
			}
		}
	}
	for col, fs := range merged {
		for _, f := range fs {
			out.Fields[col] = append(out.Fields[col], f)
		}
		sort.Slice(out.Fields[col], func(i, j int) bool { return out.Fields[col][i].Path < out.Fields[col][j].Path })
	}
	out.View = catalogHash(bindings...)
	b, _ := json.Marshal(out)
	if len(b) > 32768 {
		return out, ErrRelational
	}
	return out, nil
}

type PreparedQuerySpace struct {
	space, tenant, ownership, view, sql, result, collection string
	reader                                                  string
	parts                                                   []*PreparedCollectionQuery
	domains                                                 []QueryDomain
	InputFiles                                              int   `json:"input_files"`
	InputBytes                                              int64 `json:"input_bytes"`
	InventoryOpens                                          int   `json:"inventory_opens"`
	InventoryBytes                                          int64 `json:"inventory_bytes"`
}

func (p *Plane) ReleaseQuerySpace(ctx context.Context, a *PreparedQuerySpace) error {
	if a == nil {
		return ErrRelational
	}
	var first error
	for _, part := range a.parts {
		if e := p.releaseQuerySpacePart(ctx, part); e != nil && first == nil {
			first = e
		}
	}
	// A missing local pin cascades its source binding. Preserve the parent on
	// partial release so retries remain possible; never remove another query.
	if a.reader != "" {
		_, err := p.DB.ExecContext(ctx, `DELETE FROM qualification.file_query_space_pins p WHERE reader=$1 AND space=$2 AND tenant=$3 AND ownership=$4 AND NOT EXISTS(SELECT 1 FROM qualification.file_query_space_sources s WHERE s.reader=p.reader)`, a.reader, a.space, a.tenant, a.ownership)
		if first == nil {
			first = err
		}
	}
	return first
}

func (p *Plane) releaseQuerySpacePart(ctx context.Context, part *PreparedCollectionQuery) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, part.namespace).Scan(&epoch); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2 AND raw_snapshot=$3 AND items_snapshot=$4 AND route_version=$5`, part.namespace, part.reader, part.pair.RawSnapshot, part.pair.ItemsSnapshot, part.pair.RouteVersion)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, part.namespace); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p *Plane) PrepareQuerySpace(ctx context.Context, space, tenant, reader, view string, r CollectionRelation, proposal CollectionQueryProposal) (*PreparedQuerySpace, error) {
	if reader == "" || len(reader) > 128 {
		return nil, ErrRelational
	}
	// A cleanup retry cannot release a later query that reuses the caller's
	// request label, even if the physical snapshot pair is unchanged.
	pinReader := "space-" + uuid.NewString()
	c, err := p.ReadQuerySpaceContext(ctx, space, tenant, r)
	if err != nil {
		return nil, err
	}
	if c.View != view {
		return nil, ErrRelational
	}
	if _, _, err = relationalSQL(c.domains[0].Namespace, tenant, 1, []string{"validation-only"}, c.RelationalContext, proposal); err != nil {
		return nil, err
	}
	a := &PreparedQuerySpace{space: space, tenant: tenant, reader: pinReader, ownership: c.ownership, view: view, result: proposal.Result, domains: c.domains}
	ok := false
	defer func() {
		if !ok {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = p.ReleaseQuerySpace(cleanup, a)
		}
	}()
	var leftSources, rightSources []string
	for i, d := range c.domains {
		part, e := p.prepareCollectionQuery(ctx, d.Namespace, tenant, pinReader, c.contexts[i].View, r, proposal, &c.RelationalContext)
		if e != nil {
			return nil, e
		}
		a.parts = append(a.parts, part)
		if !part.Projected || part.selected == nil || part.Directory == nil || len(part.coverageProof) != 2 {
			return nil, ErrRelational
		}
		a.InputFiles += part.InputFiles
		a.InputBytes += part.InputBytes
		a.InventoryOpens += part.InventoryOpens
		a.InventoryBytes += part.InventoryBytes
		// Keep the same combined selected-input safety envelope as a local
		// query. The source count is a planning-unit budget, not a scale claim.
		if a.InputFiles > 32 || a.InputBytes > 8<<20 || a.InventoryOpens > 32 || a.InventoryBytes > 1<<20 {
			return nil, ErrRelational
		}
		left, e := p.readStringProjection(ctx, d.Namespace, jsonprofile.Collection{TenantID: tenant, CollectionID: r.Left})
		if e != nil {
			return nil, e
		}
		right, e := p.readStringProjection(ctx, d.Namespace, jsonprofile.Collection{TenantID: tenant, CollectionID: r.Right})
		if e != nil {
			return nil, e
		}
		ls, rs, e := federatedSources(c.RelationalContext, proposal, part, left, right)
		if e != nil {
			return nil, e
		}
		leftSources = append(leftSources, ls)
		rightSources = append(rightSources, rs)
	}
	a.collection = r.Left
	selected := "SELECT origin,id FROM matched"
	if strings.HasPrefix(proposal.Result, "right_") {
		a.collection = r.Right
		selected = "SELECT r.origin,r.id FROM rsrc r WHERE EXISTS (SELECT 1 FROM matched l WHERE l.join_value=r.join_value)"
	}
	a.sql = "WITH matched AS (" + strings.Join(leftSources, " UNION ALL ") + "), rsrc AS (" + strings.Join(rightSources, " UNION ALL ") + "), selected AS (" + selected + ") "
	if strings.HasSuffix(proposal.Result, "_count") {
		a.sql += "SELECT count(*) FROM selected"
	} else {
		a.sql += "SELECT origin,id FROM selected ORDER BY id,origin LIMIT 65"
	}
	if len(a.sql) > 128<<10 {
		return nil, ErrRelational
	}
	if err = p.bindQuerySpacePin(ctx, a); err != nil {
		return nil, err
	}
	ok = true
	return a, nil
}

// Each physical definition may assign a path to a different slot. Normalize
// join values in SQL, never assume slot positions match between domains.
func federatedSources(c RelationalContext, proposal CollectionQueryProposal, a *PreparedCollectionQuery, left, right StringProjection) (string, string, error) {
	if a == nil || a.selected == nil {
		return "", "", ErrRelational
	}
	if _, _, _, e := projectedRelationalSQLSlices(a.namespace, a.tenant, a.pair, a.Directory.Slices, c, proposal, left, right, a.selected); e != nil {
		return "", "", e
	}
	slot := func(d StringProjection, col, id string) (string, error) {
		f, e := relationField(c, col, id)
		if e != nil {
			return "", e
		}
		for i, p := range d.Paths {
			if p == f.Path {
				return fmt.Sprintf("s%d", i), nil
			}
		}
		return "", ErrRelational
	}
	lf, e := slot(left, c.Relation.Left, c.Relation.LeftField)
	if e != nil {
		return "", "", e
	}
	rf, e := slot(right, c.Relation.Right, c.Relation.RightField)
	if e != nil {
		return "", "", e
	}
	where := func(col string, ss []string) string {
		filter := "false"
		if len(ss) > 0 {
			var quoted []string
			for _, s := range ss {
				quoted = append(quoted, sqlString(s))
			}
			filter = "slice IN (" + strings.Join(quoted, ",") + ")"
		}
		return "tenant=" + sqlString(a.tenant) + " AND collection=" + sqlString(col) + " AND " + filter
	}
	array := false
	var predicates []string
	for _, v := range proposal.Predicates {
		s, e := slot(left, c.Relation.Left, v.Field)
		if e != nil {
			return "", "", e
		}
		f, _ := relationField(c, c.Relation.Left, v.Field)
		array = array || len(f.ArrayAncestors) > 0
		predicates = append(predicates, s+"="+sqlString(v.Value))
	}
	ordinal := "ordinal=-1"
	if array {
		ordinal = "ordinal>=0"
	}
	predicates = append(predicates, ordinal)
	base := fmt.Sprintf("lake.%s.items FOR VERSION AS OF %d", a.namespace, a.pair.ItemsSnapshot)
	origin := sqlString(a.namespace) + " AS origin,"
	ls := "SELECT DISTINCT " + origin + "id," + lf + " AS join_value FROM " + base + " WHERE " + where(c.Relation.Left, a.selected.Left) + " AND " + strings.Join(predicates, " AND ")
	rs := "SELECT " + origin + "id," + rf + " AS join_value FROM " + base + " WHERE " + where(c.Relation.Right, a.selected.Right) + " AND ordinal=-1"
	return ls, rs, nil
}

type QuerySourceSnapshot struct {
	Namespace string `json:"namespace"`
	Raw       int64  `json:"raw_snapshot"`
	Items     int64  `json:"items_snapshot"`
	Routes    int64  `json:"route_version"`
}
type QuerySpaceResult struct {
	View           string                  `json:"view"`
	Ownership      string                  `json:"ownership"`
	Consistency    string                  `json:"consistency"`
	Sources        []QuerySourceSnapshot   `json:"sources"`
	Collection     string                  `json:"collection"`
	Complete       bool                    `json:"complete"`
	Count          *int64                  `json:"count,omitempty"`
	Records        []CollectionQueryRecord `json:"records,omitempty"`
	Stats          trino.Stats             `json:"stats"`
	HydrationFiles int                     `json:"hydration_files"`
	HydrationBytes int64                   `json:"hydration_bytes"`
}

func (p *Plane) verifyCollectionQueryPin(ctx context.Context, a *PreparedCollectionQuery) error {
	var proof, directory []byte
	if a == nil || len(a.coverageProof) != 2 || a.Directory == nil {
		return ErrRelational
	}
	err := p.DB.QueryRowContext(ctx, `SELECT projection_coverage,collection_directory FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2 AND raw_snapshot=$3 AND items_snapshot=$4 AND route_version=$5`, a.namespace, a.reader, a.pair.RawSnapshot, a.pair.ItemsSnapshot, a.pair.RouteVersion).Scan(&proof, &directory)
	if err != nil {
		return ErrRelational
	}
	if err = verifyCollectionDirectory(directory, a.Directory); err != nil {
		return err
	}
	return verifyProjectionProof(proof, a.coverageProof)
}

func (p *Plane) ExecuteQuerySpace(ctx context.Context, q *trino.Client, a *PreparedQuerySpace) (QuerySpaceResult, error) {
	var out QuerySpaceResult
	if a == nil || a.sql == "" || len(a.parts) == 0 {
		return out, ErrRelational
	}
	if err := p.verifyQuerySpacePin(ctx, a); err != nil {
		return out, err
	}
	for _, part := range a.parts {
		if e := p.verifyCollectionQueryPin(ctx, part); e != nil {
			return out, e
		}
		out.Sources = append(out.Sources, QuerySourceSnapshot{part.namespace, part.pair.RawSnapshot, part.pair.ItemsSnapshot, part.pair.RouteVersion})
	}
	result, err := q.Query(ctx, a.sql)
	if err != nil {
		return out, err
	}
	out.View, out.Ownership, out.Collection, out.Consistency, out.Stats = a.view, a.ownership, a.collection, "pinned-source-vector-not-global-atomic", result.Stats
	if strings.HasSuffix(a.result, "_count") {
		var n int64
		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || json.Unmarshal(result.Rows[0][0], &n) != nil || n < 0 {
			return QuerySpaceResult{}, ErrRelational
		}
		out.Count = &n
	} else {
		if len(result.Rows) > 64 {
			return QuerySpaceResult{}, ErrRelational
		}
		byDomain := map[string][]string{}
		seen := map[string]bool{}
		for _, row := range result.Rows {
			var ns, id string
			if len(row) != 2 || json.Unmarshal(row[0], &ns) != nil || json.Unmarshal(row[1], &id) != nil || seen[id] {
				return QuerySpaceResult{}, ErrRelational
			}
			key, e := recordKeyHash(jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: a.tenant, CollectionID: a.collection}, RecordID: id})
			if e != nil {
				return QuerySpaceResult{}, e
			}
			owned := false
			for _, d := range a.domains {
				owned = owned || (d.Namespace == ns && key >= d.Lower && key < d.Upper)
			}
			if !owned {
				return QuerySpaceResult{}, ErrRelational
			}
			seen[id] = true
			byDomain[ns] = append(byDomain[ns], id)
		}
		total := 0
		for _, part := range a.parts {
			ids := byDomain[part.namespace]
			if len(ids) == 0 {
				continue
			}
			sort.Strings(ids)
			copy := *part
			copy.collection = a.collection
			copy.InputFiles = a.InputFiles + out.HydrationFiles
			copy.InputBytes = a.InputBytes + out.HydrationBytes
			h, files, bytes, e := p.hydrateCollectionIDs(ctx, q, &copy, ids)
			if e != nil {
				return QuerySpaceResult{}, e
			}
			if e = verifyHydratedIDs(h.Rows, ids); e != nil {
				return QuerySpaceResult{}, e
			}
			out.HydrationFiles += files
			out.HydrationBytes += bytes
			for _, row := range h.Rows {
				var rec CollectionQueryRecord
				if json.Unmarshal(row[0], &rec.ID) != nil || json.Unmarshal(row[1], &rec.Body) != nil {
					return QuerySpaceResult{}, ErrRelational
				}
				total += len(rec.ID) + len(rec.Body)
				if total > 1<<20 {
					return QuerySpaceResult{}, ErrRelational
				}
				out.Records = append(out.Records, rec)
			}
		}
		sort.Slice(out.Records, func(i, j int) bool { return out.Records[i].ID < out.Records[j].ID })
	}
	out.Complete = true
	return out, nil
}
