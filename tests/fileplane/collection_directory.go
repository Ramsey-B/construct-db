package fileplane

// Reuse exact catalog membership, not sampled value/cardinality evidence. The
// caller holds the domain publication lock while capturing the bounded result.
import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"sort"

	"jsonstorage/internal/jsonprofile"
)

const directoryProbeLimit = 256

type CollectionDirectory struct {
	Version      string   `json:"version"`
	View         string   `json:"catalog_view"`
	Tenant       string   `json:"tenant"`
	Left         string   `json:"left_collection"`
	Right        string   `json:"right_collection"`
	RouteVersion int64    `json:"route_version"`
	RootRecords  [2]int64 `json:"root_records"`
	Slices       []string `json:"slices"`
	Probes       int      `json:"key_probes"`
	Nodes        int      `json:"nodes_read"`
	PrunedNodes  int      `json:"value_pruned_nodes"`
	RangeBytes   int      `json:"range_bytes_read"`
}

type directoryNode struct {
	Prefix, Slice string
	Records       int64
	Ranges        map[string]jsonprofile.StringRange
}
type directoryRead func(collection string, prefixes []string) ([]directoryNode, error)

// Missing children are absence only inside a complete parent whose exact
// record count reconciles with all 16 immediate children. A missing root,
// inconsistent counts, stale node or exceeded budget refuses the whole plan.
func walkCollectionDirectory(d *CollectionDirectory, read directoryRead, predicates ...CollectionPredicate) error {
	selected := map[string]bool{}
	fetch := func(col string, prefixes []string) ([]directoryNode, error) {
		if len(prefixes) == 0 || len(prefixes) > 16 || d.Probes+len(prefixes) > directoryProbeLimit {
			return nil, ErrRelational
		}
		d.Probes += len(prefixes)
		nodes, err := read(col, prefixes)
		if err != nil {
			return nil, err
		}
		allowed := map[string]bool{}
		seen := map[string]bool{}
		for _, p := range prefixes {
			allowed[p] = true
		}
		for _, n := range nodes {
			if !allowed[n.Prefix] || seen[n.Prefix] || n.Records < 0 {
				return nil, ErrRelational
			}
			seen[n.Prefix] = true
		}
		d.Nodes += len(nodes)
		return nodes, nil
	}
	for side, col := range []string{d.Left, d.Right} {
		roots, err := fetch(col, []string{""})
		if err != nil {
			return err
		}
		if len(roots) != 1 || roots[0].Records != d.RootRecords[side] {
			return ErrRelational
		}
		queue := roots
		for len(queue) > 0 {
			n := queue[0]
			queue = queue[1:]
			if n.Records == 0 {
				continue
			}
			// Only left-side predicates are pushed down. The right-hand join
			// collection remains complete; no inferred join-key ranges or tuples.
			mayMatch := true
			if side == 0 {
				for _, pred := range predicates {
					if bounds, ok := n.Ranges[pred.Field]; ok && !bounds.MayContain(pred.Value) {
						mayMatch = false
					}
				}
			}
			if !mayMatch {
				d.PrunedNodes++
				continue
			}
			if n.Slice != "" {
				selected[n.Slice] = true
				if len(selected) > 16 {
					return ErrRelational
				}
				continue
			}
			if len(n.Prefix) >= 64 {
				return ErrRelational
			}
			var children []string
			for _, digit := range "0123456789abcdef" {
				children = append(children, n.Prefix+string(digit))
			}
			nodes, err := fetch(col, children)
			if err != nil {
				return err
			}
			var count int64
			for _, child := range nodes {
				if child.Records > math.MaxInt64-count {
					return ErrRelational
				}
				count += child.Records
			}
			if count != n.Records {
				return ErrRelational
			}
			queue = append(queue, nodes...)
		}
	}
	for s := range selected {
		d.Slices = append(d.Slices, s)
	}
	sort.Strings(d.Slices)
	if len(d.Slices) == 0 {
		return ErrRelational
	}
	return nil
}

func pinCollectionDirectory(ctx context.Context, tx *sql.Tx, ns, reader, tenant string, c RelationalContext, coverage []ProjectionCoverage, proposal CollectionQueryProposal) (*CollectionDirectory, error) {
	d := &CollectionDirectory{Version: "collection-directory-v1", View: c.View, Tenant: tenant, Left: c.Relation.Left, Right: c.Relation.Right}
	if len(coverage) != 2 {
		return nil, ErrRelational
	}
	for i, col := range []string{d.Left, d.Right} {
		if !coverage[i].valid() || coverage[i].Tenant != tenant || coverage[i].Collection != col {
			return nil, ErrRelational
		}
		d.RootRecords[i] = coverage[i].Live
	}
	if err := tx.QueryRowContext(ctx, `SELECT route_version FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, ns, reader).Scan(&d.RouteVersion); err != nil {
		return nil, err
	}
	if d.RouteVersion <= 0 {
		return nil, ErrRelational
	}
	// Use the same semantic validator as execution before considering ranges.
	// This SQL is discarded, never submitted, and its single placeholder slice
	// does not constitute source admission.
	if _, _, err := relationalSQL(ns, tenant, 1, []string{"validation-only"}, c, proposal); err != nil {
		return nil, err
	}
	var fields []string
	for _, pred := range proposal.Predicates {
		fields = append(fields, pred.Field)
	}
	err := walkCollectionDirectory(d, func(col string, prefixes []string) ([]directoryNode, error) {
		requested := fields
		if col != d.Left {
			requested = nil
		}
		rows, err := tx.QueryContext(ctx, `SELECT n.prefix,n.status,n.summary->>'coverage_complete',n.summary->>'records_seen',n.summary->>'records_profiled',n.summary->'source'->>'tenant_id',n.summary->'source'->>'collection_id',r.slice,
    (SELECT jsonb_object_agg(k,n.string_ranges->k) FROM unnest($6::text[]) k WHERE n.string_ranges ? k)
   FROM qualification.file_catalog_nodes n LEFT JOIN LATERAL (
    SELECT slice FROM qualification.file_routes WHERE namespace=$1 AND tenant=$2 AND prefix=n.prefix AND born<=$5 AND (retired IS NULL OR retired>$5) LIMIT 2
   ) r ON true WHERE n.namespace=$1 AND n.collection_key=$3 AND n.prefix=ANY($4::text[])`, ns, tenant, catalogHash(tenant, col), prefixes, d.RouteVersion, requested)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var nodes []directoryNode
		for rows.Next() {
			var n directoryNode
			var status string
			var complete sql.NullBool
			var count, profiled sql.NullInt64
			var scopeTenant, scopeCollection, slice sql.NullString
			var ranges []byte
			if err = rows.Scan(&n.Prefix, &status, &complete, &count, &profiled, &scopeTenant, &scopeCollection, &slice, &ranges); err != nil {
				return nil, err
			}
			if status != "ready" || !complete.Valid || !complete.Bool || !count.Valid || !profiled.Valid || count.Int64 != profiled.Int64 || scopeTenant.String != tenant || scopeCollection.String != col {
				return nil, ErrRelational
			}
			n.Records, n.Slice = count.Int64, slice.String
			d.RangeBytes += len(ranges)
			if d.RangeBytes > 256<<10 {
				return nil, ErrRelational
			}
			if len(ranges) != 0 && json.Unmarshal(ranges, &n.Ranges) != nil {
				return nil, ErrRelational
			}
			nodes = append(nodes, n)
			if len(nodes) > len(prefixes) {
				return nil, ErrRelational
			}
		}
		return nodes, rows.Err()
	}, proposal.Predicates...)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(d)
	if err != nil || len(b) > 32768 {
		return nil, ErrRelational
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_reader_pins SET collection_directory=$3 WHERE namespace=$1 AND reader=$2`, ns, reader, b)
	if err = maintenanceOneRow(res, err); err != nil {
		return nil, err
	}
	return d, nil
}

func verifyCollectionDirectory(saved []byte, d *CollectionDirectory) error {
	if d == nil {
		if len(saved) != 0 {
			return ErrRelational
		}
		return nil
	}
	b, err := json.Marshal(d)
	if err != nil || len(b) > 32768 || !bytes.Equal(saved, b) {
		return ErrRelational
	}
	return nil
}
