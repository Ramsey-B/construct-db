package fileplane

import (
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

// Reuse the raw compiler's semantic admission, but execute string columns only.
// Neither counts nor record-ID selection reference raw. Raw hydration is a
// separately admitted phase restricted to selected IDs' pinned routing slices.
func projectedRelationalSQL(ns, tenant string, pair RoutedPublication, slices []string, c RelationalContext, proposal CollectionQueryProposal, left, right StringProjection) (statement, coverage, collection string, err error) {
	return projectedRelationalSQLSlices(ns, tenant, pair, slices, c, proposal, left, right, nil)
}

func projectedRelationalSQLSlices(ns, tenant string, pair RoutedPublication, slices []string, c RelationalContext, proposal CollectionQueryProposal, left, right StringProjection, pruned *projectedSlices) (statement, coverage, collection string, err error) {
	_, collection, err = relationalSQL(ns, tenant, pair.RawSnapshot, slices, c, proposal)
	if err != nil {
		return
	}
	if pair.ItemsSnapshot <= 0 || left.validate() != nil || right.validate() != nil ||
		left.Scope != (jsonprofile.Collection{TenantID: tenant, CollectionID: c.Relation.Left}) ||
		right.Scope != (jsonprofile.Collection{TenantID: tenant, CollectionID: c.Relation.Right}) {
		err = ErrRelational
		return
	}
	slot := func(d StringProjection, col, id string) (string, error) {
		f, e := relationField(c, col, id)
		if e != nil {
			return "", e
		}
		for i, path := range d.Paths {
			if path == f.Path {
				return fmt.Sprintf("s%d", i), nil
			}
		}
		return "", ErrRelational
	}
	lf, e := slot(left, c.Relation.Left, c.Relation.LeftField)
	if e != nil {
		err = e
		return
	}
	rf, e := slot(right, c.Relation.Right, c.Relation.RightField)
	if e != nil {
		err = e
		return
	}
	var quoted []string
	for _, s := range slices {
		quoted = append(quoted, sqlString(s))
	}
	scope := "tenant=" + sqlString(tenant) + " AND slice IN (" + strings.Join(quoted, ",") + ")"
	leftSlices, rightSlices := slices, slices
	if pruned != nil {
		allowed := map[string]bool{}
		for _, s := range slices {
			allowed[s] = true
		}
		for _, subset := range [][]string{pruned.Left, pruned.Right} {
			seen := map[string]bool{}
			for _, s := range subset {
				if !allowed[s] || seen[s] {
					err = ErrRelational
					return
				}
				seen[s] = true
			}
		}
		leftSlices, rightSlices = pruned.Left, pruned.Right
	}
	base := fmt.Sprintf("lake.%s.items FOR VERSION AS OF %d", ns, pair.ItemsSnapshot)
	source := func(d StringProjection, subset []string) string {
		filter := "false"
		if len(subset) > 0 {
			var quoted []string
			for _, s := range subset {
				quoted = append(quoted, sqlString(s))
			}
			filter = "slice IN (" + strings.Join(quoted, ",") + ")"
		}
		return "SELECT * FROM " + base + " WHERE tenant=" + sqlString(tenant) + " AND " + filter + " AND collection=" + sqlString(d.Scope.CollectionID)
	}
	// Coverage belongs to this immutable definition and snapshot. A capped or
	// drifted record blocks the answer, never disappears from an aggregate.
	coverage = "SELECT count(*) FROM " + base + " WHERE " + scope + " AND ordinal=-1 AND ("
	var invalid []string
	for _, d := range []StringProjection{left, right} {
		invalid = append(invalid, "(collection="+sqlString(d.Scope.CollectionID)+" AND (NOT complete OR projection<>"+sqlString(d.fingerprint())+"))")
	}
	coverage += strings.Join(invalid, " OR ") + ")"
	array := false
	var conditions []string
	for _, v := range proposal.Predicates {
		s, e := slot(left, c.Relation.Left, v.Field)
		if e != nil {
			err = e
			return
		}
		f, _ := relationField(c, c.Relation.Left, v.Field)
		if len(f.ArrayAncestors) > 0 {
			if f.ArrayAncestors[0] != left.Array {
				err = ErrRelational
				return
			}
			array = true
		}
		conditions = append(conditions, "l."+s+"="+sqlString(v.Value))
	}
	ordinal := "l.ordinal=-1"
	if array {
		ordinal = "l.ordinal>=0"
	}
	conditions = append(conditions, ordinal)
	filtered := "SELECT DISTINCT l.id,l." + lf + " AS join_value FROM lsrc l WHERE " + strings.Join(conditions, " AND ")
	selected := "SELECT id FROM matched"
	if strings.HasPrefix(proposal.Result, "right_") {
		selected = "SELECT r.id FROM rsrc r WHERE r.ordinal=-1 AND EXISTS (SELECT 1 FROM matched l WHERE l.join_value=r." + rf + ")"
	}
	statement = "WITH lsrc AS (" + source(left, leftSlices) + "), rsrc AS (" + source(right, rightSlices) + "), matched AS (" + filtered + "), selected AS (" + selected + ") "
	if strings.HasSuffix(proposal.Result, "_count") {
		statement += "SELECT count(*) FROM selected"
	} else {
		statement += "SELECT id FROM selected ORDER BY id LIMIT 65"
	}
	return
}
