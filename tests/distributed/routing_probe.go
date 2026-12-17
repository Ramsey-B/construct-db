package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/execution/trino"
)

type RoutingEvidence struct {
	Checks         []string        `json:"checks"`
	Samples        []RoutingSample `json:"samples"`
	SplitChildren  []shardView     `json:"split_children"`
	ScaleQualified bool            `json:"scale_qualified"`
}
type RoutingSample struct {
	PhysicalShards            int             `json:"physical_shards"`
	Parents                   int             `json:"parents"`
	DirectoryNodes            int             `json:"directory_nodes_visited"`
	UnrelatedDirectoryEntries int             `json:"unrelated_directory_entries"`
	DirectoryPlan             json.RawMessage `json:"directory_plan"`
	RawRead                   Check           `json:"raw_read"`
	ItemRead                  Check           `json:"items_read"`
	CandidateChecks           []Check         `json:"copy_on_write_candidate_checks"`
}
type routingProbe struct {
	p               *probe
	d               *routeDirectory
	next            int64
	target, deleted string
	hot             []ReceiptChange
	cold            map[string][]ReceiptChange
}

func RunRouting(ctx context.Context, endpoint, dsn string) (report Report) {
	at := time.Now()
	report = Report{Started: at.UTC().Format(time.RFC3339), Status: "failed", Fixture: fmt.Sprintf("dq_%d", at.UnixNano()), Routing: &RoutingEvidence{}}
	defer func() { report.ElapsedMS = time.Since(at).Milliseconds() }()
	c, err := trino.New(endpoint)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	defer db.Close()
	d, err := newRouteDirectory(ctx, db, report.Fixture)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	p := &probe{ctx: ctx, client: c, pg: db, dsn: dsn, report: &report}
	r := &routingProbe{p: p, d: d, next: at.UnixNano(), cold: map[string][]ReceiptChange{}}
	if err = r.execute(); err != nil {
		report.Reason = err.Error()
		return
	}
	report.Status = "capabilities_passed"
	return
}

func routingRecords(prefix, label string, count int) []ReceiptChange {
	var out []ReceiptChange
	for n := 0; len(out) < count; n++ {
		id := fmt.Sprintf("%s-%d", label, n)
		if routeMatches(prefix, routeHash("a", id)) {
			out = append(out, ReceiptChange{Tenant: "a", ID: id, Revision: 1, Body: `{"items":[{"name":"unrelated","version":"0"}]}`})
		}
	}
	return out
}
func rawValues(records []ReceiptChange) string {
	var rows []string
	for _, c := range records {
		rows = append(rows, fmt.Sprintf("('data',%s,%s,BIGINT '%d',%s)", quote(c.Tenant), quote(c.ID), c.Revision, quote(c.Body)))
	}
	return "SELECT * FROM (VALUES " + strings.Join(rows, ",") + ")"
}
func (r *routingProbe) schema() string { r.next++; return fmt.Sprintf("dq_%d_receipt", r.next) }
func (r *routingProbe) physical(schema string) *probe {
	return &probe{ctx: r.p.ctx, client: r.p.client, pg: r.p.pg, dsn: r.p.dsn, report: r.p.report, prefix: "lake." + schema}
}

func (r *routingProbe) createRaw(schema, source string) (int64, error) {
	p := r.physical(schema)
	if _, err := p.run("route_schema", "CREATE SCHEMA "+p.prefix); err != nil {
		return 0, err
	}
	if _, err := p.run("route_raw_table", "CREATE TABLE "+p.table("raw")+` (row_kind VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR) WITH(format='PARQUET',format_version=2,partitioning=ARRAY['row_kind'])`); err != nil {
		return 0, err
	}
	return p.write("route_raw_copy", "raw", "INSERT INTO "+p.table("raw")+" "+source)
}

func (r *routingProbe) finishShard(schema, prefix string, raw int64) (shardView, error) {
	p := r.physical(schema)
	v := shardView{Schema: schema, Raw: raw, SourceRaw: raw, Definition: receiptProjectionVersion}
	if _, err := p.run("route_items_table", "CREATE TABLE "+p.table("items")+` (tenant VARCHAR,id VARCHAR,revision BIGINT,ordinal BIGINT,label VARCHAR,version VARCHAR) WITH(format='PARQUET',format_version=2)`); err != nil {
		return v, err
	}
	items, err := p.write("route_items_derive", "items", "INSERT INTO "+p.table("items")+" "+receiptArrayProjection(p.table("raw"), raw, "row_kind='data'"))
	if err != nil {
		return v, err
	}
	v.Items = items
	return r.validateShard(prefix, v)
}

func (r *routingProbe) validateShard(prefix string, v shardView) (shardView, error) {
	if !receiptDomain.MatchString(v.Schema) || v.Raw <= 0 || v.Items <= 0 || v.Raw != v.SourceRaw || v.Definition != receiptProjectionVersion {
		return v, errors.New("incomplete shard candidate")
	}
	p := r.physical(v.Schema)
	expected := receiptArrayProjection(p.table("raw"), v.Raw, "row_kind='data'")
	actual := fmt.Sprintf("SELECT tenant,id,revision,ordinal,label,version FROM %s FOR VERSION AS OF %d", p.table("items"), v.Items)
	if err := p.expect("route_bounded_coverage", multisetDifference(expected, actual), `[[0]]`); err != nil {
		return v, err
	}
	predicate, err := routePredicate(prefix)
	if err != nil {
		return v, err
	}
	if err = p.expect("route_hash_coverage", fmt.Sprintf("SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data' AND NOT (%s)", p.table("raw"), v.Raw, predicate), `[[0]]`); err != nil {
		return v, err
	}
	x, err := p.run("route_size", fmt.Sprintf(`SELECT (SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE row_kind='data'),(SELECT count(*) FROM %s FOR VERSION AS OF %d)`, p.table("raw"), v.Raw, p.table("items"), v.Items))
	if err != nil {
		return v, err
	}
	if len(x.Rows) != 1 || len(x.Rows[0]) != 2 {
		return v, errors.New("invalid shard size")
	}
	if err = json.Unmarshal(x.Rows[0][0], &v.Parents); err != nil {
		return v, err
	}
	if err = json.Unmarshal(x.Rows[0][1], &v.Elements); err != nil {
		return v, err
	}
	v.RawFiles, err = p.pruningFiles("raw")
	if err != nil {
		return v, err
	}
	v.ItemFiles, err = p.pruningFiles("items")
	if err != nil {
		return v, err
	}
	return v, v.admissible()
}

func multisetDifference(expected, actual string) string {
	return `WITH expected AS (` + expected + `),actual AS (` + actual + `) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`
}

func (r *routingProbe) seed(prefix string, records []ReceiptChange) (int64, error) {
	schema := r.schema()
	raw, err := r.createRaw(schema, rawValues(records))
	if err != nil {
		return 0, err
	}
	v, err := r.finishShard(schema, prefix, raw)
	if err != nil {
		return 0, err
	}
	p := r.physical(schema)
	if err = p.expect("route_seed_oracle", multisetDifference(rawValues(records), fmt.Sprintf("SELECT row_kind,tenant,id,revision,body FROM %s FOR VERSION AS OF %d WHERE row_kind='data'", p.table("raw"), raw)), `[[0]]`); err != nil {
		return 0, err
	}
	return r.d.insert(p.ctx, p.pg, routeNode{Prefix: prefix, Kind: "leaf", View: &v})
}

// Each candidate copies only one admitted physical leaf. This intentional
// copy-on-write cost is reported, not hidden behind the small changed-key read.
func (r *routingProbe) candidate(old routeNode, changes []ReceiptChange) (routeNode, []Check, error) {
	start := len(r.p.report.Checks)
	schema := r.schema()
	raw, err := r.createRaw(schema, fmt.Sprintf("SELECT row_kind,tenant,id,revision,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data'", old.View.Schema, old.View.Raw))
	if err != nil {
		return routeNode{}, nil, err
	}
	plan := ReceiptPlan{Domain: schema, Base: raw, Token: fmt.Sprintf("%x", sha256.Sum256([]byte(schema))), Changes: changes, TargetPruning: true}
	q, err := plan.compile()
	if err != nil {
		return routeNode{}, nil, err
	}
	p := r.physical(schema)
	raw, err = p.write("route_raw_mutation", "raw", q)
	if err != nil {
		return routeNode{}, nil, err
	}
	v, err := r.finishShard(schema, old.Prefix, raw)
	n := routeNode{Prefix: old.Prefix, Kind: "leaf", View: &v, Base: old.ID}
	return n, append([]Check(nil), r.p.report.Checks[start:]...), err
}

func rightPrefixes() []string {
	prefixes := []string{"1"}
	for len(prefixes) < 15 {
		i := 0
		for j := range prefixes {
			if len(prefixes[j]) < len(prefixes[i]) {
				i = j
			}
		}
		p := prefixes[i]
		prefixes = append(append(prefixes[:i:i], prefixes[i+1:]...), p+"0", p+"1")
	}
	sort.Strings(prefixes)
	return prefixes
}

func (r *routingProbe) tree(prefix string, leaves map[string]int64) (int64, error) {
	if id, ok := leaves[prefix]; ok {
		return id, nil
	}
	found := false
	for p := range leaves {
		found = found || strings.HasPrefix(p, prefix)
	}
	if !found {
		return r.d.insert(r.p.ctx, r.p.pg, routeNode{Prefix: prefix, Kind: "empty"})
	}
	left, err := r.tree(prefix+"0", leaves)
	if err != nil {
		return 0, err
	}
	right, err := r.tree(prefix+"1", leaves)
	if err != nil {
		return 0, err
	}
	return r.d.insert(r.p.ctx, r.p.pg, routeNode{Prefix: prefix, Kind: "branch", Left: left, Right: right})
}

func (r *routingProbe) execute() error {
	p := r.p
	pass := func(s string) { p.report.Routing.Checks = append(p.report.Routing.Checks, s) }
	if err := p.expect("route_workers", `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`, `[[2]]`); err != nil {
		return err
	}
	// Pick an opaque ID whose collision in a second tenant is in the same leaf.
	for i := 0; ; i++ {
		id := fmt.Sprintf("target-%d", i)
		if routeMatches("0", routeHash("a", id)) && routeMatches("0", routeHash("b", id)) {
			r.target = id
			break
		}
	}
	r.deleted = routingRecords("0", "deleted", 1)[0].ID
	r.hot = routingRecords("0", "hot-background", 2045)
	r.hot = append(r.hot, ReceiptChange{Tenant: "a", ID: r.target, Revision: 1, Body: `{"items":[{"name":"tool","version":"1"},{"name":"tool","version":"1"},{"name":"other","version":"3"}]}`}, ReceiptChange{Tenant: "a", ID: r.deleted, Revision: 1, Body: `{"items":[{"name":"tool","version":"2"}]}`}, ReceiptChange{Tenant: "b", ID: r.target, Revision: 1, Body: `{"items":[{"name":"poison","version":"9"}]}`})
	hotID, err := r.seed("0", r.hot)
	if err != nil {
		return err
	}
	leaves := map[string]int64{"0": hotID}
	root, err := r.tree("", leaves)
	if err != nil {
		return err
	}
	if err = r.d.bootstrap(p.ctx, root); err != nil {
		return err
	}
	initialRoot := root
	missingKey := routeHash("a", routingRecords("1", "initially-absent", 1)[0].ID)
	emptyPath, err := r.d.locate(p.ctx, root, missingKey)
	if err != nil {
		return err
	}
	if emptyPath[len(emptyPath)-1].Kind != "empty" {
		return errors.New("known empty route not resolved")
	}
	prefixes := rightPrefixes()
	var finalCandidate routeNode
	for _, size := range []int{1, 4, 16} {
		if size > 1 {
			h, err := r.d.head(p.ctx)
			if err != nil {
				return err
			}
			token := fmt.Sprintf("growth-%d", size)
			if err = r.d.reserve(p.ctx, h, token, map[string]any{"kind": "fixture_growth", "physical_shards": size}); err != nil {
				return err
			}
			for _, prefix := range prefixes[:size-1] {
				if _, ok := leaves[prefix]; ok {
					continue
				}
				records := routingRecords(prefix, "cold-"+prefix, 2048)
				id, err := r.seed(prefix, records)
				if err != nil {
					return err
				}
				leaves[prefix] = id
				r.cold[prefix] = records
			}
			root, err = r.tree("", leaves)
			if err != nil {
				return err
			}
			if err = r.d.activate(p.ctx, h, token, root); err != nil {
				return err
			}
			padding := 10000
			if size == 16 {
				padding = 90000
			}
			// Synthetic unrelated catalog entries stress the same PK index, not
			// additional physical tables or a claim of 100k real shard coverage.
			if _, err = p.pg.ExecContext(p.ctx, `INSERT INTO qualification.route_nodes(domain,prefix,kind) SELECT $1,'','empty' FROM generate_series(1,$2::integer)`, p.report.Fixture+"_padding", padding); err != nil {
				return err
			}
		}
		h, err := r.d.head(p.ctx)
		if err != nil {
			return err
		}
		path, err := r.d.locate(p.ctx, h.Root, routeHash("a", r.target))
		if err != nil {
			return err
		}
		if path[len(path)-1].ID != hotID {
			return errors.New("unrelated growth changed hot leaf")
		}
		view := path[len(path)-1].View
		hp := r.physical(view.Schema)
		sample := RoutingSample{PhysicalShards: size, Parents: size * 2048, DirectoryNodes: len(path)}
		if size == 4 {
			sample.UnrelatedDirectoryEntries = 10000
		}
		if size == 16 {
			sample.UnrelatedDirectoryEntries = 100000
		}
		sample.DirectoryPlan, err = r.d.explain(p.ctx, h.Root, routeHash("a", r.target))
		if err != nil {
			return err
		}
		if err = hp.expect("route_point_raw", fmt.Sprintf("SELECT revision FROM %s FOR VERSION AS OF %d WHERE row_kind='data' AND tenant='a' AND id=%s", hp.table("raw"), view.Raw, quote(r.target)), `[[1]]`); err != nil {
			return err
		}
		sample.RawRead = p.report.Checks[len(p.report.Checks)-1]
		if err = hp.expect("route_point_items", fmt.Sprintf("SELECT count(*) FROM %s FOR VERSION AS OF %d WHERE tenant='a' AND id=%s AND label='tool' AND version='1'", hp.table("items"), view.Items, quote(r.target)), `[[2]]`); err != nil {
			return err
		}
		sample.ItemRead = p.report.Checks[len(p.report.Checks)-1]
		// Private, unactivated candidates isolate preparation cost from routing
		// growth. The final candidate is later included in an atomic two-leaf job.
		owner := routingRecords(prefixes[0], "cold-"+prefixes[0], 1)[0].ID
		body := fmt.Sprintf(`{"owner":%q,"items":[{"name":"tool","version":"3"},{"name":"tool","version":"3"}]}`, owner)
		changes := []ReceiptChange{{Tenant: "a", ID: r.target, Revision: 2, Body: body}, {Tenant: "a", ID: r.deleted, Revision: 2, Delete: true}}
		finalCandidate, sample.CandidateChecks, err = r.candidate(path[len(path)-1], changes)
		if err != nil {
			return err
		}
		p.report.Routing.Samples = append(p.report.Routing.Samples, sample)
	}
	for _, s := range p.report.Routing.Samples {
		first := p.report.Routing.Samples[0]
		if s.DirectoryNodes != first.DirectoryNodes || s.RawRead.Stats.ProcessedRows != first.RawRead.Stats.ProcessedRows || s.ItemRead.Stats.ProcessedRows != first.ItemRead.Stats.ProcessedRows {
			return errors.New("fixed-key work grew with unrelated physical shards")
		}
		for _, name := range []string{"route_raw_copy", "route_raw_mutation", "route_items_derive"} {
			var a, b int64 = -1, -1
			for _, c := range first.CandidateChecks {
				if c.Name == name {
					a = c.Stats.ProcessedRows
				}
			}
			for _, c := range s.CandidateChecks {
				if c.Name == name {
					b = c.Stats.ProcessedRows
				}
			}
			if a < 0 || b != a {
				return fmt.Errorf("candidate work grew for %s: %d != %d", name, b, a)
			}
		}
	}
	pass("fixed_key_scan_and_directory_visits_stable_across_1_4_16_shards")
	if err = r.atomicBatch(finalCandidate, prefixes[0]); err != nil {
		return err
	}
	pass("two_leaf_raw_projection_batch_activates_one_root")
	if err = r.autoSplit(); err != nil {
		return err
	}
	pass("over_budget_candidate_automatically_splits_before_publication")
	oldPath, err := r.d.locate(p.ctx, initialRoot, routeHash("a", r.target))
	if err != nil {
		return err
	}
	v := oldPath[len(oldPath)-1].View
	hp := r.physical(v.Schema)
	if err = hp.expect("route_old_root_retained", fmt.Sprintf("SELECT revision FROM %s FOR VERSION AS OF %d WHERE tenant='a' AND id=%s", hp.table("raw"), v.Raw, quote(r.target)), `[[1]]`); err != nil {
		return err
	}
	pass("old_root_and_snapshots_survive_updates_and_split")
	return r.broadQueries()
}

func (r *routingProbe) atomicBatch(hot routeNode, coldPrefix string) error {
	p := r.p
	h, err := r.d.head(p.ctx)
	if err != nil {
		return err
	}
	hotBasePath, err := r.d.locate(p.ctx, h.Root, routeHash("a", r.target))
	if err != nil {
		return err
	}
	if hot.Base != hotBasePath[len(hotBasePath)-1].ID {
		return errors.New("stale prepared shard candidate")
	}
	token := "two-leaf-batch"
	if err = r.d.reserve(p.ctx, h, token, map[string]any{"kind": "two_leaf_replace", "target": r.target, "cold_prefix": coldPrefix}); err != nil {
		return err
	}
	if err = r.d.reserve(p.ctx, h, "competing", nil); !errors.Is(err, errOwnership) {
		return errors.New("concurrent route writer admitted")
	}
	coldRecord := r.cold[coldPrefix][0]
	path, err := r.d.locate(p.ctx, h.Root, routeHash(coldRecord.Tenant, coldRecord.ID))
	if err != nil {
		return err
	}
	cold, _, err := r.candidate(path[len(path)-1], []ReceiptChange{{Tenant: "a", ID: coldRecord.ID, Revision: 2, Body: `{"items":[{"name":"tool","version":"3"}]}`}})
	if err != nil {
		return err
	}
	bad := *cold.View
	bad.Items = 0
	if _, err = r.d.insert(p.ctx, p.pg, routeNode{Prefix: coldPrefix, Kind: "leaf", View: &bad}); err == nil {
		return errors.New("partial candidate registered")
	}
	bad = *cold.View
	bad.SourceRaw++
	if _, err = r.d.insert(p.ctx, p.pg, routeNode{Prefix: coldPrefix, Kind: "leaf", View: &bad}); err == nil {
		return errors.New("wrong source candidate registered")
	}
	current, err := r.d.head(p.ctx)
	if err != nil {
		return err
	}
	if current.Root != h.Root || current.Epoch != h.Epoch {
		return errors.New("partial batch changed published view")
	}
	for _, key := range [][2]string{{"a", r.target}, {coldRecord.Tenant, coldRecord.ID}} {
		oldPath, err := r.d.locate(p.ctx, current.Root, routeHash(key[0], key[1]))
		if err != nil {
			return err
		}
		v := oldPath[len(oldPath)-1].View
		if err = p.expect("route_old_answers_during_partial_batch", fmt.Sprintf("SELECT revision FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data' AND tenant=%s AND id=%s", v.Schema, v.Raw, quote(key[0]), quote(key[1])), `[[1]]`); err != nil {
			return err
		}
	}
	coldID, err := r.d.insert(p.ctx, p.pg, cold)
	if err != nil {
		return err
	}
	root, err := r.d.replace(p.ctx, p.pg, path, coldID)
	if err != nil {
		return err
	}
	hotPath, err := r.d.locate(p.ctx, root, routeHash("a", r.target))
	if err != nil {
		return err
	}
	hotID, err := r.d.insert(p.ctx, p.pg, hot)
	if err != nil {
		return err
	}
	root, err = r.d.replace(p.ctx, p.pg, hotPath, hotID)
	if err != nil {
		return err
	}
	if err = r.d.activate(p.ctx, h, token, root); err != nil {
		return err
	}
	if err = r.d.activate(p.ctx, h, token, root); !errors.Is(err, errOwnership) {
		return errors.New("duplicate publication accepted")
	}
	if err = r.d.reserve(p.ctx, h, "stale-route", nil); !errors.Is(err, errOwnership) {
		return errors.New("stale route writer admitted")
	}
	return nil
}

func (r *routingProbe) autoSplit() error {
	p := r.p
	h, err := r.d.head(p.ctx)
	if err != nil {
		return err
	}
	token := "automatic-split"
	if err = r.d.reserve(p.ctx, h, token, map[string]string{"kind": "append_three_then_admit_or_split"}); err != nil {
		return err
	}
	path, err := r.d.locate(p.ctx, h.Root, routeHash("a", r.target))
	if err != nil {
		return err
	}
	old := path[len(path)-1]
	add := routingRecords(old.Prefix, "new-record", 3)
	candidate, _, err := r.candidate(old, add)
	if !errors.Is(err, errShardBudget) {
		return fmt.Errorf("expected automatic budget boundary: %v", err)
	}
	if _, err = r.d.insert(p.ctx, p.pg, candidate); !errors.Is(err, errShardBudget) {
		return errors.New("oversized candidate admitted")
	}
	if candidate.View.Parents != 2050 {
		return errors.New("unexpected split parent size")
	}
	var children []int64
	var rawUnion, itemsUnion []string
	for _, bit := range []string{"0", "1"} {
		prefix := old.Prefix + bit
		predicate, err := routePredicate(prefix)
		if err != nil {
			return err
		}
		schema := r.schema()
		raw, err := r.createRaw(schema, fmt.Sprintf("SELECT row_kind,tenant,id,revision,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data' AND %s", candidate.View.Schema, candidate.View.Raw, predicate))
		if err != nil {
			return err
		}
		view, err := r.finishShard(schema, prefix, raw)
		if err != nil {
			return err
		}
		id, err := r.d.insert(p.ctx, p.pg, routeNode{Prefix: prefix, Kind: "leaf", View: &view})
		if err != nil {
			return err
		}
		children = append(children, id)
		p.report.Routing.SplitChildren = append(p.report.Routing.SplitChildren, view)
		rawUnion = append(rawUnion, fmt.Sprintf("SELECT tenant,id,revision,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data'", schema, raw))
		itemsUnion = append(itemsUnion, fmt.Sprintf("SELECT tenant,id,revision,ordinal,label,version FROM lake.%s.items FOR VERSION AS OF %d", schema, view.Items))
	}
	if err = p.expect("route_split_full_raw_oracle", multisetDifference(fmt.Sprintf("SELECT tenant,id,revision,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data'", candidate.View.Schema, candidate.View.Raw), strings.Join(rawUnion, " UNION ALL ")), `[[0]]`); err != nil {
		return err
	}
	if err = p.expect("route_split_full_items_oracle", multisetDifference(receiptArrayProjection("lake."+candidate.View.Schema+".raw", candidate.View.Raw, "row_kind='data'"), strings.Join(itemsUnion, " UNION ALL ")), `[[0]]`); err != nil {
		return err
	}
	current, err := r.d.head(p.ctx)
	if err != nil || current.Root != h.Root {
		return errors.New("split became visible before both children")
	}
	branch, err := r.d.insert(p.ctx, p.pg, routeNode{Prefix: old.Prefix, Kind: "branch", Left: children[0], Right: children[1]})
	if err != nil {
		return err
	}
	root, err := r.d.replace(p.ctx, p.pg, path, branch)
	if err != nil {
		return err
	}
	if err = r.d.activate(p.ctx, h, token, root); err != nil {
		return err
	}
	if err = r.d.reserve(p.ctx, h, "stale-after-split", nil); !errors.Is(err, errOwnership) {
		return errors.New("pre-split route admitted")
	}
	deletedPath, err := r.d.locate(p.ctx, root, routeHash("a", r.deleted))
	if err != nil {
		return err
	}
	deletedView := deletedPath[len(deletedPath)-1].View
	if err = p.expect("route_deleted_key_after_split", fmt.Sprintf("SELECT count(*) FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data' AND tenant='a' AND id=%s", deletedView.Schema, deletedView.Raw, quote(r.deleted)), `[[0]]`); err != nil {
		return err
	}
	for _, c := range add {
		path, err := r.d.locate(p.ctx, root, routeHash(c.Tenant, c.ID))
		if err != nil {
			return err
		}
		v := path[len(path)-1].View
		if v == nil || v.Schema == old.View.Schema {
			return errors.New("split route unresolved")
		}
		if err = p.expect("route_new_key_after_split", fmt.Sprintf("SELECT revision FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data' AND tenant=%s AND id=%s", v.Schema, v.Raw, quote(c.Tenant), quote(c.ID)), `[[1]]`); err != nil {
			return err
		}
	}
	return nil
}

func (r *routingProbe) collect(id int64) ([]shardView, error) {
	n, err := r.d.node(r.p.ctx, r.p.pg, id)
	if err != nil {
		return nil, err
	}
	if n.Kind == "empty" {
		return nil, nil
	}
	if n.Kind == "leaf" {
		return []shardView{*n.View}, nil
	}
	l, err := r.collect(n.Left)
	if err != nil {
		return nil, err
	}
	rr, err := r.collect(n.Right)
	return append(l, rr...), err
}

func (r *routingProbe) broadQueries() error {
	p := r.p
	h, err := r.d.head(p.ctx)
	if err != nil {
		return err
	}
	leaves, err := r.collect(h.Root)
	if err != nil {
		return err
	}
	var raws, items []string
	for _, v := range leaves {
		raws = append(raws, fmt.Sprintf("SELECT tenant,id,revision,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE row_kind='data'", v.Schema, v.Raw))
		items = append(items, fmt.Sprintf("SELECT tenant,id,revision,ordinal,label,version FROM lake.%s.items FOR VERSION AS OF %d", v.Schema, v.Items))
	}
	with := `WITH raw_rows AS (` + strings.Join(raws, " UNION ALL ") + `),item_rows AS (` + strings.Join(items, " UNION ALL ") + `) `
	// All physical shards participate; this path is intentionally proportional
	// to relevant data. No application-side join or per-tenant isolation trick.
	if err = p.expect("route_cross_shard_grouped_join", with+`SELECT r.tenant,count(*) FROM raw_rows r JOIN item_rows i ON r.tenant=i.tenant AND r.id=i.id AND r.revision=i.revision WHERE i.label='tool' AND i.version='3' GROUP BY r.tenant ORDER BY r.tenant`, `[["a",3]]`); err != nil {
		return err
	}
	if err = p.expect("route_cross_shard_parent_counts", with+`SELECT tenant,count(*) FROM raw_rows GROUP BY tenant ORDER BY tenant`, `[["a",32769],["b",1]]`); err != nil {
		return err
	}
	// The owner ID points from the hot shard into a different physical shard.
	if err = p.expect("route_cross_shard_relationship", with+`SELECT count(*) FROM raw_rows a JOIN raw_rows b ON a.tenant=b.tenant AND json_extract_scalar(a.body,'$.owner')=b.id WHERE a.tenant='a' AND a.id=`+quote(r.target)+` AND a.revision=2 AND EXISTS(SELECT 1 FROM item_rows i WHERE i.tenant=b.tenant AND i.id=b.id AND i.revision=b.revision AND i.label='tool' AND i.version='3')`, `[[1]]`); err != nil {
		return err
	}
	p.report.Routing.Checks = append(p.report.Routing.Checks, "distributed_cross_shard_joins_aggregates_and_tenant_isolation")
	// Verify framing against the engine for non-ASCII and delimiter-like IDs.
	key := routeHash("ténant|", "id'\n☃")
	hashSQL := `lower(to_hex(sha256(concat(to_big_endian_64(length(to_utf8(tenant))),to_utf8(tenant),to_big_endian_64(length(to_utf8(id))),to_utf8(id)))))`
	want, _ := json.Marshal([][]string{{hex.EncodeToString(key[:])}})
	return p.expect("route_hash_unicode_framing", "SELECT "+hashSQL+" FROM (VALUES ("+quote("ténant|")+","+quote("id'\n☃")+")) r(tenant,id)", string(want))
}
