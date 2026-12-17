package trino

import (
	"encoding/json"
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// PreparedQuerySource is host-owned registration metadata, never a model input.
// The host must verify the exact manifest/file set and Iceberg table identity,
// pin both sources and prevent table cleanup from deleting shared artifact files.
// Foreground admission supplies only complete, owner-bound registrations.
type PreparedQuerySource struct {
	Table          TableName
	SnapshotID     int64
	Artifact       queryspec.ScalarArtifact
	Layout         []queryspec.Projection
	FieldContracts *queryspec.PreparedFieldContracts `json:"-"`
	Publication    *queryspec.PreparedPublication    `json:"-"`
	FileSelection  *queryspec.PreparedFileSelection  `json:"-"`
}

type preparedValue struct{ value, kind string }
type preparedQueryNode struct {
	layout                                   []queryspec.Projection
	group                                    *queryspec.Projection
	integrity, coverage, contract, transform string
}

func preparedFieldKey(f queryspec.Field) string {
	// Match shared coverage identity: empty/nil Nested encode the same ancestry.
	f.Format = ""
	if len(f.Path) == 0 {
		f.Path = []string{}
	}
	if len(f.Nested) == 0 {
		f.Nested = nil
	}
	b, _ := json.Marshal(f)
	return string(b)
}

func (q *queryExpressions) prepareQueryNode(tenant string, n *queryNode, col queryspec.Collection, s QuerySource, ids []string) (*preparedQueryNode, error) {
	p := s.Prepared
	if p == nil {
		return nil, nil
	}
	if !queryspec.ValidProjectionLayout(p.Layout) || !p.Artifact.ValidFor(s.TableUUID, s.SnapshotID, p.Layout) || p.SnapshotID <= 0 {
		return nil, queryspec.ErrPlan
	}
	table, err := p.Table.sql()
	if err != nil {
		return nil, err
	}
	if len(n.required) == 0 {
		return nil, nil
	}
	fields := make([]queryspec.Field, 0, len(n.required))
	for _, id := range n.required {
		f := col.Fields[id]
		fields = append(fields, f)
	}
	selected := &preparedQueryNode{}
	if p.Artifact.Version == queryspec.TypedArtifactVersion {
		for _, candidate := range p.Layout {
			if candidate.CoversSubtree(fields) {
				copy := candidate
				selected.group = &copy
				selected.layout = []queryspec.Projection{candidate}
				break
			}
		}
	}
	if selected.group == nil {
		seen := map[string]bool{}
		for _, f := range fields {
			found := false
			for _, candidate := range p.Layout {
				if candidate.Matches(f) {
					if !seen[candidate.Alias] {
						selected.layout = append(selected.layout, candidate)
						seen[candidate.Alias] = true
					}
					found = true
					break
				}
			}
			if !found {
				return nil, nil
			}
		}
	}
	source := fmt.Sprintf("%s FOR VERSION AS OF %d", table, p.SnapshotID)
	// Only exact selected physical witnesses discharge the field contract.
	// Integrity/coverage additionally require protected publication authority;
	// constructed-key guards remain a separate operator-versioned obligation.
	if p.FieldContracts.Covers(p.Artifact, selected.layout, fields) {
		col.ValidateTypes = false
	}
	trusted := p.Publication.Covers(p.Artifact, tenant, n.name) && p.FieldContracts.Covers(p.Artifact, selected.layout, fields)
	var guards queryExpressions
	identity := `tenant_id IS DISTINCT FROM ` + guards.param(tenant) + ` OR collection_id IS DISTINCT FROM ` + guards.param(n.name) + ` OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR content_hash IS NULL OR NOT regexp_like(content_hash,'^[0-9a-f]{64}$') OR projection_complete IS DISTINCT FROM false`
	bad, uncovered, mismatch := []string{identity}, []string{}, []string{}
	columns := []string{"record_id id", "content_hash", "revision", "operation_id", "CAST(NULL AS JSON) j"}
	for _, projection := range selected.layout {
		value, state, hash := projection.Alias, projection.Alias+"_s", projection.Alias+"_h"
		typed := projection.Type == queryspec.CompactSubtreeProjection
		if typed {
			value += "_t"
		}
		index := -1
		for i, entry := range p.Layout {
			if entry.Alias == projection.Alias {
				index = i
				break
			}
		}
		proof, e := ProjectionArtifactProof(p.Layout, index)
		if e != nil {
			return nil, e
		}
		allowed := "0,1,2,3,4"
		if typed {
			allowed = "0,4"
		}
		bad = append(bad, "("+state+" IS NULL AND ("+value+" IS NOT NULL OR "+hash+" IS NOT NULL)) OR (deleted AND ("+state+" IS NOT NULL OR "+value+" IS NOT NULL OR "+hash+" IS NOT NULL)) OR (NOT deleted AND "+state+" IS NOT NULL AND ("+state+" NOT IN ("+allowed+") OR "+hash+" IS DISTINCT FROM "+proof+" OR ("+state+"=4 AND "+value+" IS NULL) OR ("+state+"<>4 AND "+value+" IS NOT NULL)))")
		missing := state + " IS NULL OR " + state + "=0"
		if !typed && col.ValidateTypes {
			missing += " OR " + state + "=1"
			mismatch = append(mismatch, state+"=3")
		}
		uncovered = append(uncovered, "("+missing+")")
		columns = append(columns, value, state)
	}
	selected.integrity, err = guards.statement(fmt.Sprintf("SELECT abs(count(*)-%d)+count(*)-count(DISTINCT record_id)+count_if((%s) IS DISTINCT FROM FALSE) FROM %s CROSS JOIN query_parameters p", p.Artifact.RowCount, strings.Join(bad, " OR "), source))
	if err != nil {
		return nil, err
	}
	selected.coverage = "SELECT count_if(NOT deleted AND (" + strings.Join(uncovered, " OR ") + ")) FROM " + source
	if trusted {
		selected.integrity, selected.coverage = "", ""
	}
	base := n.alias + "_base"
	selection := ""
	var fileBranches []string
	if trusted && ids != nil {
		selection = " AND FALSE"
		if len(ids) > 0 {
			values := make([]string, len(ids))
			for i, id := range ids {
				values[i] = q.param(id)
			}
			selection = " AND record_id IN (" + strings.Join(values, ",") + ") AND record_id>=" + q.param(ids[0]) + " AND record_id<=" + q.param(ids[len(ids)-1])
		}
		if files, ok := p.FileSelection.Files(p.Artifact, tenant, n.name, ids); ok {
			// Iceberg's hidden path column prunes native splits. Keep each exact
			// ID with its file so broad per-file ID ranges do not defeat pruning.
			var paths, branches []string
			for _, file := range files {
				path := q.param(file.Location)
				paths = append(paths, path)
				var members []string
				for _, id := range file.IDs {
					members = append(members, q.param(id))
				}
				branches = append(branches, `("$path"=`+path+" AND record_id IN ("+strings.Join(members, ",")+") AND record_id>="+q.param(file.IDs[0])+" AND record_id<="+q.param(file.IDs[len(file.IDs)-1])+")")
			}
			// Separate native scans preserve each file's ID domain through
			// connector pushdown. An OR combines domains across files. Bound
			// extra base-source branches across the plan, not the dataset size;
			// wider selections retain the original exact predicate/fallback.
			if len(branches) > 1 && len(branches)-1 <= 8-q.fileScanBranches {
				fileBranches = branches
				q.fileScanBranches += len(branches) - 1
			}
			if len(paths) == 0 {
				selection += " AND FALSE"
			} else {
				selection += ` AND "$path" IN (` + strings.Join(paths, ",") + ") AND (" + strings.Join(branches, " OR ") + ")"
			}
		}
	}
	selectFrom := "SELECT " + strings.Join(columns, ",") + " FROM " + source + " CROSS JOIN query_parameters p WHERE NOT deleted AND tenant_id=" + q.param(tenant) + " AND collection_id=" + q.param(n.name)
	baseSQL := selectFrom + selection
	if len(fileBranches) > 0 {
		parts := make([]string, len(fileBranches))
		for i, branch := range fileBranches {
			parts[i] = selectFrom + " AND " + branch
		}
		baseSQL = strings.Join(parts, " UNION ALL ")
	}
	q.ctes = append(q.ctes, base+" AS ("+baseSQL+")")
	if q.prepared == nil {
		q.prepared = map[string]*preparedQueryNode{}
	}
	q.prepared[base] = selected
	if col.ValidateTypes {
		checks := queryExpressions{prepared: map[string]*preparedQueryNode{base: selected}}
		checks.bindPreparedRoot(base, "b.j", "b.")
		for _, f := range fields {
			if f.Format == "" {
				continue
			}
			var invalid string
			if selected.group != nil {
				invalid, err = checks.typedFormatMismatch(*selected.group, f, "b."+selected.group.Alias+"_t")
			} else {
				value, _, e := checks.value("b.j", f)
				if e != nil {
					return nil, e
				}
				var valid string
				valid, err = checks.formatValid(value, f)
				invalid = "(" + value + " IS NOT NULL AND NOT " + valid + ")"
			}
			if err != nil {
				return nil, err
			}
			mismatch = append(mismatch, invalid)
		}
		if len(mismatch) > 0 {
			selected.contract, err = checks.statement("SELECT count_if(" + strings.Join(mismatch, " OR ") + ") FROM " + source + " b CROSS JOIN query_parameters p WHERE NOT deleted")
			if err != nil {
				return nil, err
			}
		}
	}
	if len(n.transforms) > 0 {
		// Check the entire live population, not only rows surviving predicates or
		// joins. Use a separate parameter scope because guards execute separately.
		checks := queryExpressions{prepared: map[string]*preparedQueryNode{base: selected}}
		checks.bindPreparedRoot(base, "b.j", "b.")
		var invalid []string
		for _, tr := range n.transforms {
			if p.FieldContracts.CoversTransform(p.Artifact, selected.layout, tr, col.Fields) {
				continue
			}
			_, _, bad, e := checks.keyValue("b.j", "", tr, col.Fields)
			if e != nil {
				return nil, e
			}
			invalid = append(invalid, "coalesce("+bad+",false)")
		}
		if len(invalid) > 0 {
			selected.transform, err = checks.statement("SELECT count_if(" + strings.Join(invalid, " OR ") + ") FROM " + source + " b CROSS JOIN query_parameters p WHERE NOT deleted")
			if err != nil {
				return nil, err
			}
		}
	}
	return selected, nil
}

func (q *queryExpressions) bindPreparedRoot(source, base, prefix string) {
	q.projected = nil
	p := q.prepared[source]
	if p == nil {
		return
	}
	q.projected = map[string]map[string]preparedValue{}
	values := map[string]preparedValue{}
	if p.group != nil {
		for i, f := range p.group.Fields {
			if f.Array == nil {
				values[preparedFieldKey(f)] = preparedTypedValue(prefix+p.group.Alias+"_t.", i, f)
			}
		}
	} else {
		for _, projection := range p.layout {
			values[preparedFieldKey(projection.Field())] = preparedValue{prefix + projection.Alias, "CASE " + prefix + projection.Alias + "_s WHEN 1 THEN NULL WHEN 2 THEN 'null' WHEN 3 THEN 'other' WHEN 4 THEN '" + projection.Type + "' END"}
		}
	}
	q.projected[base] = values
}

func preparedTypedValue(prefix string, index int, f queryspec.Field) preparedValue {
	return preparedValue{fmt.Sprintf("%sf%d_v", prefix, index), fmt.Sprintf("CASE %sf%d_s WHEN 1 THEN NULL WHEN 2 THEN 'null' WHEN 4 THEN '%s' END", prefix, index, f.Type)}
}

func (q *queryExpressions) preparedWitness(source string, p *preparedQueryNode, fields map[string]queryspec.Field, predicates []queryspec.Predicate, keys []string) (string, []string, []string, error) {
	q.bindPreparedRoot(source, "b.j", "b.")
	var chains [][][]string
	ids := append([]string{}, keys...)
	for _, pred := range predicates {
		ids = append(ids, pred.Field)
	}
	for _, id := range ids {
		f, ok := fields[id]
		if !ok {
			return "", nil, nil, queryspec.ErrPlan
		}
		chain, err := f.ArrayChain()
		if err != nil {
			return "", nil, nil, err
		}
		chains = append(chains, chain)
	}
	chain, err := schemacatalog.CorrelatedArrayChain(chains...)
	if err != nil {
		return "", nil, nil, queryspec.ErrPlan
	}
	from := source + " b CROSS JOIN query_parameters p"
	if len(chain) > 0 {
		if p.group == nil {
			return "", nil, nil, queryspec.ErrPlan
		}
		node, e := queryspec.TypedProjectionTree(*p.group)
		if e != nil {
			return "", nil, nil, e
		}
		parent := "b." + p.group.Alias + "_t"
		for depth, path := range chain {
			node = node.Child(path)
			if node == nil {
				return "", nil, nil, queryspec.ErrPlan
			}
			alias := fmt.Sprintf("a%d", depth)
			// UNNEST expands a ROW into its physical fields. Bind those fields
			// in the exact writer/registrar order instead of transforming every
			// array member into a second wrapper ROW. Descend only the selected
			// child chain; sibling lists remain columns, not cross products.
			columns := []string{"ordinal"}
			for _, index := range node.Fields {
				columns = append(columns, fmt.Sprintf("f%d_v", index), fmt.Sprintf("f%d_s", index))
			}
			for _, child := range node.Children {
				columns = append(columns, child.Alias)
			}
			from += " CROSS JOIN UNNEST(" + parent + "." + node.Alias + ".items) AS " + alias + "(" + strings.Join(columns, ",") + ")"
			parent = alias
			values := map[string]preparedValue{}
			for _, index := range node.Fields {
				values[preparedFieldKey(p.group.Fields[index])] = preparedTypedValue(parent+".", index, p.group.Fields[index])
			}
			// Logical member key stays private to expression lookup; it is not
			// a physical SQL column after native ROW expansion.
			q.projected[alias+".element"] = values
		}
	}
	base := func(f queryspec.Field) string {
		c, _ := f.ArrayChain()
		if len(c) == 0 {
			return "b.j"
		}
		return fmt.Sprintf("a%d.element", len(c)-1)
	}
	conditions := []string{"TRUE"}
	for _, pred := range predicates {
		f := fields[pred.Field]
		v, e := q.predicate(base(f), f, pred)
		if e != nil {
			return "", nil, nil, e
		}
		conditions = append(conditions, "("+v+")")
	}
	values := []string{}
	for _, id := range keys {
		f := fields[id]
		v, _, e := q.value(base(f), f)
		if e != nil {
			return "", nil, nil, e
		}
		values = append(values, v)
	}
	return from, conditions, values, nil
}
