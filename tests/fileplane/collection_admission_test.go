package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestCollectionAdmissionDecisions(t *testing.T) {
	m := CollectionMutation{Tenant: "a", Collection: "c", ID: "id", Revision: 2, Body: ` {"n":1} `}
	d, err := decideCollectionMutation(m, nil)
	if err != nil || !d.Physical || d.PayloadRevision != 2 {
		t.Fatal(d, err)
	}
	hash, n := mutationContent(m)
	head := &CollectionHead{Key: m.key(), Revision: 2, PayloadRevision: 2, ContentHash: hash, ContentBytes: n}
	for _, rev := range []int64{2, 3, 99} {
		copy := m
		copy.Revision = rev
		d, err = decideCollectionMutation(copy, head)
		if err != nil || d.Physical || d.PayloadRevision != 2 || d.PreviousRevision != 2 {
			t.Fatal("unchanged payload rewrite", d, err)
		}
	}
	copy := m
	copy.Revision = 1
	if _, err = decideCollectionMutation(copy, head); !errors.Is(err, ErrCollectionRevision) {
		t.Fatal("stale revision", err)
	}
	copy = m
	copy.Body = `{"n":1}`
	if _, err = decideCollectionMutation(copy, head); !errors.Is(err, ErrCollectionRevision) {
		t.Fatal("equal revision body conflict")
	}
	copy.Revision = 3
	d, err = decideCollectionMutation(copy, head)
	if err != nil || !d.Physical {
		t.Fatal("format differences must remain lossless", err)
	}
	copy = m
	copy.Revision = 3
	copy.Body = ""
	copy.Delete = true
	d, err = decideCollectionMutation(copy, head)
	if err != nil || !d.Physical || d.PayloadRevision != 0 {
		t.Fatal("delete", d, err)
	}
	head = &CollectionHead{Key: m.key(), Revision: 3, Deleted: true}
	copy.Revision = 4
	d, err = decideCollectionMutation(copy, head)
	if err != nil || d.Physical {
		t.Fatal("repeated delete", err)
	}
	m.Revision = 3
	if _, err = decideCollectionMutation(m, head); !errors.Is(err, ErrCollectionRevision) {
		t.Fatal("stale resurrection")
	}
	m.Revision = 4
	d, err = decideCollectionMutation(m, head)
	if err != nil || !d.Physical || d.PayloadRevision != 4 {
		t.Fatal("resurrection", err)
	}
	head.Key.CollectionID = "different"
	if _, err = decideCollectionMutation(m, head); !errors.Is(err, ErrCollectionAdmission) {
		t.Fatal("identity collision not refused")
	}
}

func TestAdmissionCrashChild(t *testing.T) {
	if os.Getenv("FILEPLANE_ADMISSION_CHILD") != "1" {
		t.Skip("crash child only")
	}
	var plan CollectionPlan
	if err := json.NewDecoder(os.Stdin).Decode(&plan); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	if _, err = p.WriteCollection(ctx, plan, 1); err != nil {
		t.Fatal(err)
	}
	os.Exit(86)
}

func TestComposeCollectionAdmission(t *testing.T) {
	if os.Getenv("FILEPLANE_ADMISSION") != "1" {
		t.Skip("explicit collection authority qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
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
	report := map[string]any{"profile": "collection-revision-admission", "scale_qualified": false, "raw_payload_in_postgres": false, "index_batch_keys": 64, "model_calls": 0}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	_, err = p.CreateCollectionDomain(ctx, ns, []string{"a", "b"}, 0)
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "a", CollectionID: "c"}, {TenantID: "a", CollectionID: "d"}, {TenantID: "b", CollectionID: "c"}}))
	mutation := func(tenant, collection string, rev int64, body string) CollectionMutation {
		return CollectionMutation{Tenant: tenant, Collection: collection, ID: "shared", Revision: rev, Body: body, Delete: body == ""}
	}
	makePlan := func(op string, ms ...CollectionMutation) CollectionPlan {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		return CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}
	}
	write := func(plan CollectionPlan) *CollectionWriteReceipt {
		r, e := p.WriteCollection(ctx, plan, 1)
		l.must(e)
		if r.PhysicalChanges > 0 {
			_, e = p.CloseLifecycleOperation(ctx, ns, plan.Operation, 1)
			l.must(e)
		}
		return r
	}
	body := " {\n \"n\": 9007199254740993, \"items\": false } "
	m := mutation("a", "c", 1, body)
	key := m.key()
	seed := write(makePlan("seed", m, mutation("a", "d", 1, `{"other_collection":true}`), mutation("b", "c", 1, `{"other_tenant":true}`)))
	if seed.PhysicalChanges != 3 {
		t.Fatal("seed changes")
	}
	_, err = p.PinCollectionRecord(ctx, ns, "old", key)
	l.must(err)
	preparedPlan := makePlan("prepared-old", mutation("a", "c", 4, `{"must_not_commit":true}`))
	prepared, err := p.PrepareCollection(ctx, preparedPlan, "raw", 1)
	l.must(err)
	defer prepared.DB.Close()
	noopPlan := makePlan("same-body", mutation("a", "c", 2, body))
	noop := write(noopPlan)
	if noop.PhysicalChanges != 0 || !reflect.DeepEqual(noop.Source, seed.Source) {
		t.Fatal("identical body changed snapshots", noop, seed)
	}
	_, err = p.PinCollectionRecord(ctx, ns, "logical-two", key)
	l.must(err)
	noopThree := write(makePlan("same-body-again", mutation("a", "c", 3, body)))
	if noopThree.PhysicalChanges != 0 || !reflect.DeepEqual(noopThree.Source, seed.Source) {
		t.Fatal("duplicate snapshot growth")
	}
	var count int
	var profileGeneration int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_intents WHERE namespace=$1 AND operation IN ('same-body','same-body-again')`, ns).Scan(&count))
	if count != 0 {
		t.Fatal("no-op wrote file intents")
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT generation FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, routeSlice("a", "")).Scan(&profileGeneration))
	if profileGeneration != 1 {
		t.Fatal("identical payload reprofiling")
	}
	if _, e := prepared.Tx.Commit(ctx); e == nil {
		t.Fatal("stale prepared writer survived metadata-only publication")
	}
	l.check("identical_payloads_advance_logical_revision_without_files_snapshots_or_profile_jobs")
	l.check("actual_catalog_commit_fences_old_admission_even_when_iceberg_base_is_unchanged")
	read := func(reader string, logical, payload int64, want string) {
		r, e := p.ReadCollectionRecord(ctx, q, ns, reader, key)
		l.must(e)
		if r == nil || r.LogicalRevision == nil || *r.LogicalRevision != logical || r.PayloadRevision != payload || r.Body != want {
			t.Fatalf("pinned record %s mismatch: %+v", reader, r)
		}
	}
	read("old", 1, 1, body)
	read("logical-two", 2, 1, body)
	if _, e := p.ReadCollectionRecord(ctx, q, ns, "old", mutation("a", "d", 1, "null").key()); e == nil {
		t.Fatal("record pin scope escaped")
	}
	for _, bad := range []CollectionMutation{mutation("a", "c", 2, body), mutation("a", "c", 3, `{"conflict":true}`)} {
		plan := makePlan(fmt.Sprintf("bad-%d", bad.Revision), bad)
		if _, e := p.WriteCollection(ctx, plan, 1); !errors.Is(e, ErrCollectionRevision) {
			t.Fatal("revision admission", e)
		}
	}
	recovered, err := p.WriteCollection(ctx, noopPlan, 999)
	l.must(err)
	if !reflect.DeepEqual(recovered, noop) {
		t.Fatal("receipt retry changed")
	}
	wrong := noopPlan
	wrong.Mutations = []CollectionMutation{mutation("a", "c", 2, "true")}
	if _, e := p.RecoverCollectionWrite(ctx, wrong); !errors.Is(e, ErrCollectionAdmission) {
		t.Fatal("receipt digest mismatch accepted")
	}
	l.check("stale_equal_revision_conflicts_and_cross_scope_pin_reads_refused_receipts_idempotent")
	rollbackPlan := makePlan("rollback-noop", mutation("a", "c", 3, body), mutation("a", "d", 1, `{"other_collection":true}`))
	admitted, err := p.admitCollection(ctx, rollbackPlan, 1)
	l.must(err)
	admitted.Decisions[1].PreviousRevision = 987 // fail after another row can be updated
	if e := p.publishCollectionNoop(ctx, rollbackPlan, admitted, 1); !errors.Is(e, ErrCollectionAdmission) {
		t.Fatal("head CAS fault", e)
	}
	var authorityGeneration int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT generation FROM qualification.file_collection_authority WHERE namespace=$1`, ns).Scan(&authorityGeneration))
	if authorityGeneration != admitted.Generation {
		t.Fatal("failed head CAS advanced generation")
	}
	if _, e := p.RecoverCollectionWrite(ctx, rollbackPlan); e == nil {
		t.Fatal("failed head CAS published a receipt")
	}
	if write(rollbackPlan).PhysicalChanges != 0 {
		t.Fatal("rollback recovery rewrote payload")
	}
	l.check("failed_head_cas_rolls_back_authority_generation_and_receipt_together")
	// A physical split changes placement, not the authoritative identity/revision.
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	split := SplitPlan{Namespace: ns, Operation: "split", Tenant: "a", Version: 1, Base: base}
	l.must(p.StageSplit(ctx, q, split, 1))
	l.must(p.AdoptSplit(ctx, split, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, "split", 1)
	l.must(err)
	mixed := write(makePlan("mixed", mutation("a", "c", 4, body), mutation("a", "d", 2, `{"changed":2}`), mutation("b", "c", 2, `{"other_tenant":true}`)))
	if mixed.PhysicalChanges != 1 || mixed.LogicalKeys != 3 {
		t.Fatal("mixed mask", mixed)
	}
	head, err := p.ReadCollectionHead(ctx, ns, key)
	l.must(err)
	if head.Revision != 4 || head.PayloadRevision != 1 {
		t.Fatal("mixed head", head)
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT generation FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, routeSlice("b", "")).Scan(&profileGeneration))
	if profileGeneration != 1 {
		t.Fatal("unchanged tenant reprofiled")
	}
	_, err = p.PinCollectionRecord(ctx, ns, "mixed", key)
	l.must(err)
	read("mixed", 4, 1, body)
	l.check("mixed_batches_rewrite_only_changed_keys_and_keep_heads_correct_across_split")
	deleted := write(makePlan("delete", mutation("a", "c", 5, "")))
	_, err = p.PinCollectionRecord(ctx, ns, "deleted", key)
	l.must(err)
	missing, err := p.ReadCollectionRecord(ctx, q, ns, "deleted", key)
	l.must(err)
	if missing != nil {
		t.Fatal("deleted payload returned")
	}
	again := write(makePlan("delete-again", mutation("a", "c", 6, "")))
	if again.PhysicalChanges != 0 || !reflect.DeepEqual(again.Source, deleted.Source) {
		t.Fatal("repeated delete rewrote data")
	}
	if _, e := p.WriteCollection(ctx, makePlan("stale-resurrection", mutation("a", "c", 5, body)), 1); !errors.Is(e, ErrCollectionRevision) {
		t.Fatal("tombstone failed to fence resurrection", e)
	}
	write(makePlan("resurrect", mutation("a", "c", 7, body)))
	_, err = p.PinCollectionRecord(ctx, ns, "restored", key)
	l.must(err)
	read("restored", 7, 7, body)
	read("old", 1, 1, body)
	read("logical-two", 2, 1, body)
	l.check("tombstones_fence_stale_resurrection_and_old_logical_pins_survive_replacement")
	crashPlan := makePlan("crash-noop", mutation("a", "c", 8, body))
	exe, err := os.Executable()
	l.must(err)
	child := exec.CommandContext(ctx, exe, "-test.run=^TestAdmissionCrashChild$", "-test.timeout=1m")
	child.Env = append(os.Environ(), "FILEPLANE_ADMISSION_CHILD=1")
	child.Stdin = strings.NewReader(string(mustJSON(crashPlan)))
	output, e := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(e, &exit) || exit.ExitCode() != 86 {
		t.Fatalf("crash child: %v %s", e, output)
	}
	ack, err := p.RecoverCollectionWrite(ctx, crashPlan)
	l.must(err)
	if ack.PhysicalChanges != 0 {
		t.Fatal("recovery rewrote payload")
	}
	head, err = p.ReadCollectionHead(ctx, ns, key)
	l.must(err)
	if head.Revision != 8 || head.PayloadRevision != 7 {
		t.Fatal("lost-ack head", head)
	}
	l.check("real_process_exit_after_metadata_only_commit_recovers_exact_receipt")
	// Partial physical commit: takeover fences the prior owner, recovers the raw
	// receipt and finishes the other stage without double-applying head changes.
	partial := makePlan("partial", mutation("a", "c", 9, `{"after_takeover":9}`))
	prep, err := p.PrepareCollection(ctx, partial, "raw", 1)
	l.must(err)
	l.commitAndClose(prep)
	if _, e := p.WriteCollection(ctx, makePlan("overlap-noop", mutation("a", "c", 10, body)), 1); !errors.Is(e, ErrCollectionAdmission) {
		t.Fatal("metadata-only write passed an incomplete physical publication", e)
	}
	epoch, err := p.Claim(ctx, ns)
	l.must(err)
	if epoch != 2 {
		t.Fatal("epoch")
	}
	ack, err = p.WriteCollection(ctx, partial, epoch)
	l.must(err)
	if ack.PhysicalChanges != 1 {
		t.Fatal("partial outcome")
	}
	_, err = p.CloseLifecycleOperation(ctx, ns, "partial", epoch)
	l.must(err)
	head, err = p.ReadCollectionHead(ctx, ns, key)
	l.must(err)
	if head.Revision != 9 || head.PayloadRevision != 9 {
		t.Fatal("takeover head")
	}
	l.check("takeover_recovers_committed_stage_before_publishing_head_and_remaining_stage")
	for _, reader := range []string{"old", "logical-two", "mixed", "deleted", "restored"} {
		l.must(p.ReleasePin(ctx, ns, reader))
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_collection_reader_heads WHERE namespace=$1`, ns).Scan(&count))
	if count != 0 {
		t.Fatal("record pin metadata not reclaimed")
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_collection_heads WHERE namespace=$1`, ns).Scan(&count))
	if count != 3 {
		t.Fatal("head count grew with revisions", count)
	}
	report["head_rows_after_updates"] = count
	report["metadata_index_component"] = measureCollectionHeadIndex(l)
}

// Index-only component experiment, not JSON ingestion: temporary rows mimic the
// live-head metadata shape without inserting fictitious records into authority.
func measureCollectionHeadIndex(l *live) []map[string]any {
	conn, err := l.p.DB.Conn(l.ctx)
	l.must(err)
	defer conn.Close()
	_, err = conn.ExecContext(l.ctx, `CREATE TEMP TABLE collection_head_cost (LIKE qualification.file_collection_heads INCLUDING ALL)`)
	l.must(err)
	defer conn.ExecContext(context.Background(), `DROP TABLE pg_temp.collection_head_cost`)
	var out []map[string]any
	previous := 0
	for _, n := range []int{1000, 10000, 100000} {
		_, err = conn.ExecContext(l.ctx, `INSERT INTO pg_temp.collection_head_cost(namespace,key_hash,tenant,collection,record_id,revision,payload_revision,content_hash,content_bytes,deleted)
 SELECT 'probe',encode(sha256(convert_to('record-'||g::text,'UTF8')),'hex'),'tenant','collection','record-'||g::text,1,1,$3,14,false FROM generate_series($1::integer,$2::integer) g`, previous, n-1, routeHash(`{"probe":true}`))
		l.must(err)
		_, err = conn.ExecContext(l.ctx, `ANALYZE pg_temp.collection_head_cost`)
		l.must(err)
		var heap, index, total int64
		l.must(conn.QueryRowContext(l.ctx, `SELECT pg_relation_size('pg_temp.collection_head_cost'),pg_indexes_size('pg_temp.collection_head_cost'),pg_total_relation_size('pg_temp.collection_head_cost')`).Scan(&heap, &index, &total))
		probe := map[string]any{"rows": n, "heap_bytes": heap, "index_bytes": index, "total_bytes": total, "total_bytes_per_row": float64(total) / float64(n), "raw_payload_present": false}
		for _, keys := range []int{1, 64} {
			var hashes []string
			for i := 0; i < keys; i++ {
				hashes = append(hashes, routeHash(fmt.Sprintf("record-%d", i)))
			}
			var encoded []byte
			l.must(conn.QueryRowContext(l.ctx, `EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT revision,payload_revision FROM pg_temp.collection_head_cost WHERE namespace='probe' AND key_hash=ANY($1::text[])`, hashes).Scan(&encoded))
			var explain []struct {
				Plan map[string]any `json:"Plan"`
			}
			l.must(json.Unmarshal(encoded, &explain))
			if len(explain) != 1 || explain[0].Plan["Actual Rows"] != float64(keys) {
				l.t.Fatal("index probe oracle")
			}
			plan := explain[0].Plan
			probe[fmt.Sprintf("lookup_%d", keys)] = map[string]any{"node": plan["Node Type"], "rows": plan["Actual Rows"], "local_hit_blocks": plan["Local Hit Blocks"], "local_read_blocks": plan["Local Read Blocks"], "rows_removed": plan["Rows Removed by Filter"]}
		}
		out = append(out, probe)
		previous = n
	}
	l.check("metadata_only_head_index_growth_measured_separately_from_ingestion")
	return out
}
