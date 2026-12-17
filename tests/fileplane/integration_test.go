package fileplane

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

type live struct {
	t      *testing.T
	ctx    context.Context
	p      *Plane
	q      *trino.Client
	checks []string
}

func (l *live) child(mode string, p Plan, stage string, epoch int64) {
	l.t.Helper()
	cmd := exec.CommandContext(l.ctx, os.Args[0], "-test.run=^TestFilePlaneCrashChild$", "-test.v")
	cmd.Env = append(os.Environ(), "FILEPLANE_CHILD="+mode)
	cmd.Stdin = strings.NewReader(mustJSON(childInput{p, stage, epoch}))
	out, err := cmd.CombinedOutput()
	if mode == "commit" {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 86 {
			l.t.Fatalf("fault child did not reach committed exit: %v %s", err, out)
		}
	} else if err != nil {
		l.t.Fatalf("fresh recovery: %v %s", err, out)
	}
}

// Pause the old writer inside its real catalog UPDATE, not before a client
// preflight. A takeover that owns the domain row wins before that UPDATE resumes.
func (l *live) fenceWaitingWriter(ns string, old *Prepared) int64 {
	l.t.Helper()
	var pid int
	l.must(old.DB.QueryRowContext(l.ctx, "SELECT pg_backend_pid()").Scan(&pid))
	tx, err := l.p.DB.BeginTx(l.ctx, nil)
	l.must(err)
	defer tx.Rollback()
	var epoch int64
	l.must(tx.QueryRowContext(l.ctx, "SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE", ns).Scan(&epoch))
	done := make(chan error, 1)
	go func() { _, err := old.Tx.Commit(l.ctx); done <- err }()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		l.must(l.p.DB.QueryRowContext(l.ctx, "SELECT coalesce(wait_event_type='Lock',false) FROM pg_stat_activity WHERE pid=$1", pid).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case err := <-done:
			l.t.Fatalf("writer did not wait at real commit: %v", err)
		case <-deadline.C:
			l.t.Fatal("writer never reached catalog lock")
		case <-tick.C:
		}
	}
	l.must(tx.QueryRowContext(l.ctx, "UPDATE qualification.file_domains SET epoch=epoch+1 WHERE namespace=$1 RETURNING epoch", ns).Scan(&epoch))
	l.must(tx.Commit())
	select {
	case err := <-done:
		if err == nil {
			l.t.Fatal("old writer committed after takeover")
		}
	case <-l.ctx.Done():
		l.t.Fatal(l.ctx.Err())
	}
	l.check("takeover_serializes_with_writer_waiting_inside_catalog_update")
	return epoch
}

func (l *live) check(name string) { l.checks = append(l.checks, name); l.t.Log("CHECK", name) }
func (l *live) must(err error) {
	l.t.Helper()
	if err != nil {
		l.t.Fatal(err)
	}
}
func (l *live) prepare(p Plan, stage string, epoch int64) *Prepared {
	l.t.Helper()
	r, err := l.p.Prepare(l.ctx, p, stage, epoch)
	l.must(err)
	l.t.Cleanup(func() { r.DB.Close() })
	return r
}
func (l *live) commit(p *Prepared) *table.Table {
	l.t.Helper()
	tbl, err := p.Tx.Commit(l.ctx)
	l.must(err)
	if p.Files.PriorDataReads() != 0 {
		l.t.Fatal("writer scanned old data files")
	}
	return tbl
}

// Repeated workloads must release each operation-bound writer pool immediately.
// Fault tests may deliberately keep a Prepared connection alive for replay/fence
// checks, so their existing commit helper retains explicit caller ownership.
func (l *live) commitAndClose(p *Prepared) {
	l.t.Helper()
	defer p.DB.Close()
	l.commit(p)
}
func (l *live) query(q string, want any) {
	l.t.Helper()
	r, err := l.q.Query(l.ctx, q)
	l.must(err)
	got, err := json.Marshal(r.Rows)
	l.must(err)
	b, err := json.Marshal(want)
	l.must(err)
	if string(got) != string(b) {
		l.t.Fatalf("wrong exact result\nSQL: %s\ngot %s\nwant %s", q, got, b)
	}
}
func (l *live) current(ns string) (raw, items int64) {
	l.must(l.p.DB.QueryRowContext(l.ctx, "SELECT coalesce(raw_snapshot,0),coalesce(items_snapshot,0) FROM qualification.file_domains WHERE namespace=$1", ns).Scan(&raw, &items))
	return
}
func (l *live) pinned(ns, stage string, id int64) string {
	return fmt.Sprintf("lake.%s.%s FOR VERSION AS OF %d", ns, stage, id)
}

// Independent exact expected-state map: source request order, not receipts,
// hashes or a latest-row window over physical Iceberg rows.
func (l *live) oracle(ns string, state map[key]Mutation) {
	rawID, itemID := l.current(ns)
	keys := make([]key, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Tenant == keys[j].Tenant {
			return keys[i].ID < keys[j].ID
		}
		return keys[i].Tenant < keys[j].Tenant
	})
	raw := make([][]any, 0)
	items := make([][]any, 0)
	for _, k := range keys {
		m := state[k]
		raw = append(raw, []any{m.Tenant, m.ID, m.Revision, m.Body})
		var d struct {
			Account, Owner string
			Items          []struct {
				Label, Version string
				Price          *json.Number
			}
		}
		l.must(json.Unmarshal([]byte(m.Body), &d))
		for i, it := range d.Items {
			var price any
			if it.Price != nil {
				price = it.Price.String()
			}
			items = append(items, []any{m.Tenant, m.ID, m.Revision, i + 1, it.Label, it.Version, price, d.Account, d.Owner})
		}
	}
	l.query("SELECT tenant,id,revision,body FROM "+l.pinned(ns, "raw", rawID)+" ORDER BY tenant,id", raw)
	l.query("SELECT tenant,id,revision,ordinal,label,version,cast(price AS varchar),account,owner FROM "+l.pinned(ns, "items", itemID)+" ORDER BY tenant,id,ordinal", items)
}
func applyState(state map[key]Mutation, p Plan) {
	for _, m := range p.Mutations {
		k := key{m.Tenant, m.ID}
		if m.Delete {
			delete(state, k)
		} else {
			state[k] = m
		}
	}
}

func TestComposeFilePlane(t *testing.T) {
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Skip("run with isolated Compose stack")
	}
	started := time.Now()
	evidence := map[string]any{"started_utc": started.UTC().Format(time.RFC3339), "scale_qualified": false, "go_iceberg": "v0.6.0"}
	defer func() {
		evidence["elapsed_ms"] = time.Since(started).Milliseconds()
		evidence["status"] = "passed"
		if t.Failed() {
			evidence["status"] = "failed"
		}
		t.Logf("EVIDENCE %s", mustJSON(evidence))
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	defer func() { evidence["checks"] = l.checks }()
	var version int
	l.must(p.DB.QueryRowContext(ctx, "SELECT version FROM qualification.bootstrap").Scan(&version))
	if version != 1 {
		t.Fatal("wrong fixture database")
	}
	l.must(p.Bootstrap(ctx))
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	evidence["namespace"] = ns
	base, err := p.Create(ctx, ns)
	l.must(err)
	seed := Plan{ns, "seed", base, []Mutation{
		{"a", "device/opaque-1", 1, `{ "account":"acct", "owner":"u1", "items":[{"label":"notepad++","version":"8.6","price":1.25},{"label":"notepad++","version":"8.6","price":1.25},{"label":"nullable","version":"x","price":null}], "unknown":{"nested":[true,"active"]} }`, false},
		{"a", "device/opaque-2", 1, `{"account":"acct","owner":"u1","items":[{"label":"expensive","version":"1","price":9007199254740993.01}]}`, false},
		{"b", "device/opaque-1", 1, `{"account":"acct","owner":"u1","items":[{"label":"notepad++","version":"8.6","price":2.50}]}`, false},
		{"a", "person/opaque-1", 1, `{"account":"acct","user_id":"u1","department":"eng","items":[]}`, false},
	}}
	for i := 0; i < 128; i++ {
		id := sha256.Sum256([]byte(fmt.Sprint(i)))
		seed.Mutations = append(seed.Mutations, Mutation{"a", fmt.Sprintf("%x", id), 1, fmt.Sprintf(`{"varied":{"n":%d,"active":true},"items":[]}`, i), false})
	}
	state := map[key]Mutation{}
	applyState(state, seed)
	r := l.prepare(seed, "raw", 1)
	l.commit(r)
	if err := p.Publish(ctx, seed, 1); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("partial publication accepted: %v", err)
	}
	if a, b := l.current(ns); a != 0 || b != 0 {
		t.Fatal("partial pair exposed")
	}
	i := l.prepare(seed, "items", 1)
	l.commit(i)
	l.must(p.Publish(ctx, seed, 1))
	l.oracle(ns, state)
	l.check("go_parquet_equality_deletes_read_by_trino_exact_raw_arrays_decimals_tenants")
	rawID, itemID := l.current(ns)
	l.query("SELECT count(DISTINCT id),count(*) FROM "+l.pinned(ns, "items", itemID)+" WHERE tenant='a' AND label='notepad++' AND version='8.6'", [][]any{{1, 2}})
	l.query("SELECT json_extract_scalar(p.body,'$.department'),count(DISTINCT i.id) FROM "+l.pinned(ns, "items", itemID)+" i JOIN "+l.pinned(ns, "raw", rawID)+" p ON p.tenant=i.tenant AND json_extract_scalar(p.body,'$.account')=i.account AND json_extract_scalar(p.body,'$.user_id')=i.owner WHERE i.tenant='a' AND i.label='notepad++' GROUP BY 1", [][]any{{"eng", 1}})
	l.check("pinned_compound_join_and_duplicate_preserving_aggregate")
	base = map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Recover(ctx, seed, stage)
		l.must(err)
		base[stage] = tbl.MetadataLocation()
	}
	change := Plan{ns, "replace-delete", base, []Mutation{
		{"a", "device/opaque-1", 2, `{"account":"acct","owner":"u1","items":[{"label":"notepad++","version":"9","price":3.50}]}`, false},
		{"a", "device/opaque-2", 2, "", true},
	}}
	l.child("commit", change, "raw", 1)
	l.oracle(ns, state) // Readers still use both OLD snapshots.
	l.check("partial_raw_commit_keeps_old_published_pair")
	l.child("commit", change, "items", 1)
	epoch, err := p.Claim(ctx, ns)
	l.must(err)
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Recover(ctx, change, stage)
		l.must(err)
		if tbl.CurrentSnapshot() == nil {
			t.Fatal("missing receipt snapshot")
		}
	}
	l.child("recover", change, "", epoch)
	applyState(state, change)
	l.oracle(ns, state)
	l.check("commit_response_lost_and_process_exit_both_stages_fresh_process_recovery_no_replay")
	l.check("exact_replacement_delete_array_shrink")
	if err := p.Publish(ctx, change, epoch); err == nil {
		t.Fatal("duplicate publish")
	}
	if err := p.Publish(ctx, seed, epoch); err == nil {
		t.Fatal("old pair republished")
	}
	l.check("duplicate_and_out_of_order_publication_refused")
	base = map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Recover(ctx, change, stage)
		l.must(err)
		base[stage] = tbl.MetadataLocation()
	}
	stalePlan := Plan{ns, "takeover", base, []Mutation{{"a", "device/opaque-1", 3, `{"items":[]}`, false}}}
	old := l.prepare(stalePlan, "raw", epoch)
	epoch = l.fenceWaitingWriter(ns, old)
	if _, err := p.Recover(ctx, stalePlan, "raw"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("uncommitted operation has receipt: %v", err)
	}
	// Unlike the earlier MERGE path, absent receipt is now retryable AFTER fencing.
	retry := l.prepare(stalePlan, "raw", epoch)
	l.commit(retry)
	ri := l.prepare(stalePlan, "items", epoch)
	l.commit(ri)
	l.must(p.Publish(ctx, stalePlan, epoch))
	applyState(state, stalePlan)
	l.oracle(ns, state)
	l.check("same_base_old_epoch_rejected_absent_receipt_safely_retried_after_fence")
	changed := stalePlan
	changed.Mutations = []Mutation{{"a", "device/opaque-1", 3, `{"items":[{"label":"forged"}]}`, false}}
	if _, err := p.Recover(ctx, changed, "raw"); err == nil {
		t.Fatal("changed operation recovered")
	}
	if _, err := p.Prepare(ctx, changed, "raw", epoch); err == nil {
		t.Fatal("changed operation prepared")
	}
	l.check("operation_payload_binding_refused")
	base = map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Recover(ctx, stalePlan, stage)
		l.must(err)
		base[stage] = tbl.MetadataLocation()
	}
	left := Plan{ns, "race-left", base, []Mutation{{"a", "race-left", 1, `{"items":[]}`, false}}}
	right := Plan{ns, "race-right", base, []Mutation{{"a", "race-right", 1, `{"items":[]}`, false}}}
	lp, rp := l.prepare(left, "raw", epoch), l.prepare(right, "raw", epoch)
	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() { defer wg.Done(); _, errs[0] = lp.Tx.Commit(ctx) }()
	go func() { defer wg.Done(); _, errs[1] = rp.Tx.Commit(ctx) }()
	wg.Wait()
	if (errs[0] == nil) == (errs[1] == nil) {
		t.Fatalf("expected one catalog winner: %v", errs)
	}
	winner, loser := left, right
	if errs[1] == nil {
		winner, loser = right, left
	}
	if _, err := p.Recover(ctx, loser, "raw"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("loser receipt: %v", err)
	}
	loserItems := l.prepare(loser, "items", epoch)
	if _, err := loserItems.Tx.Commit(ctx); err == nil {
		t.Fatal("different operation stole other stage")
	}
	l.check("competing_operation_cannot_split_raw_array_pair")
	wi := l.prepare(winner, "items", epoch)
	l.commit(wi)
	l.must(p.Publish(ctx, winner, epoch))
	applyState(state, winner)
	l.oracle(ns, state)
	l.check("concurrent_same_base_commits_exactly_one_winner_no_rebase")
	// Registered tables reject ordinary catalog updates without operation context.
	_, err = p.DB.ExecContext(ctx, "UPDATE iceberg_tables SET metadata_location=metadata_location WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name='raw'", ns)
	if err == nil {
		t.Fatal("unguarded catalog update accepted")
	}
	l.check("registered_table_update_requires_guard_context")
	for _, stage := range []string{"raw", "items"} {
		result, err := q.Query(ctx, fmt.Sprintf(`SELECT content,count(*),sum(file_size_in_bytes) FROM lake.%s."%s$files" GROUP BY content ORDER BY content`, ns, stage))
		l.must(err)
		t.Logf("FILES %s %s", stage, mustJSON(result.Rows))
		evidence[stage+"_current_files_content_count_bytes"] = result.Rows
	}
	evidence["seed_operations"] = len(seed.Mutations)
	evidence["seed_raw_staged_files"] = r.Files.Files
	evidence["seed_items_staged_files"] = i.Files.Files
	evidence["seed_raw_prior_data_file_reads"] = r.Files.PriorDataReads()
	evidence["seed_items_prior_data_file_reads"] = i.Files.PriorDataReads()
	evidence["fault_children_committed_without_returning"] = 2
	var receipts int
	l.must(p.DB.QueryRowContext(ctx, "SELECT count(*) FROM qualification.file_receipts WHERE namespace=$1", ns).Scan(&receipts))
	evidence["committed_stage_receipts"] = receipts
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}
