package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestMigrationRanges(t *testing.T) {
	p := QueryDomain{"fp_1", zeroQueryKey, "g"}
	mid := "8" + strings.Repeat("0", 63)
	good := []QueryDomain{{"fp_2", zeroQueryKey, mid}, {"fp_3", mid, "g"}}
	if _, err := migrationTargets(p, good); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]QueryDomain{nil, good[:1], {{"fp_1", zeroQueryKey, mid}, {"fp_3", mid, "g"}}, {{"fp_2", zeroQueryKey, mid}, {"fp_2", mid, "g"}}, {{"fp_2", zeroQueryKey, mid}, {"fp_3", "9" + strings.Repeat("0", 63), "g"}}, {{"fp_2", zeroQueryKey, "invalid"}, {"fp_3", "invalid", "g"}}} {
		if _, err := migrationTargets(p, bad); err == nil {
			t.Fatal("bad migration ownership", bad)
		}
	}
}

func TestComposeMigrationCrashChild(t *testing.T) {
	id := os.Getenv("FILEPLANE_MIGRATION_CRASH_JOB")
	if id == "" {
		t.Skip("fault child only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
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
	_, err = p.domainMigrationStep(ctx, q, id, migrationHooks{bound: func(ctx context.Context, j *migrationJob, plans []CollectionPlan, epochs []int64) error {
		prepared, e := p.PrepareCollection(ctx, plans[0], "raw", epochs[0])
		if e != nil {
			return e
		}
		_, e = prepared.Tx.Commit(ctx)
		prepared.DB.Close()
		if e != nil {
			return e
		}
		os.Exit(73) // real raw catalog commit, no items/head publication or checkpoint acknowledgement
		return nil
	}})
	t.Fatal("fault child did not exit after raw commit", err)
}

func TestComposeDomainMigration(t *testing.T) {
	if os.Getenv("FILEPLANE_MIGRATION_TEST") != "1" {
		t.Skip("explicit migration qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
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
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	stamp := time.Now().UnixNano()
	tenant := fmt.Sprintf("migration-%d", stamp)
	space := "space-" + tenant
	id := "job-" + tenant
	source := fmt.Sprintf("fp_%d", stamp)
	mid := "8" + strings.Repeat("0", 63)
	children := []QueryDomain{{fmt.Sprintf("fp_%d", stamp+1), zeroQueryKey, mid}, {fmt.Sprintf("fp_%d", stamp+2), mid, "g"}}
	report := map[string]any{"profile": "bounded-domain-migration-v1", "scale_qualified": false, "activation_implemented": false, "model_calls": 0, "batch_records": migrationBatchRecords, "batch_bytes": migrationBatchBytes, "job": id}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	for _, ns := range []string{source, children[0].Namespace, children[1].Namespace} {
		defs := []StringProjection{{jsonprofile.Collection{TenantID: tenant, CollectionID: "objects"}, []string{`$["code"]`}, ""}, {jsonprofile.Collection{TenantID: tenant, CollectionID: "other"}, []string{`$["code"]`}, ""}}
		_, err = p.CreateProjectedCollectionDomain(ctx, ns, []string{tenant}, 0, defs)
		l.must(err)
		l.must(p.EnableLifecycle(ctx, ns))
		l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: tenant, CollectionID: "objects"}, {TenantID: tenant, CollectionID: "other"}}))
	}
	l.must(p.RegisterQuerySpace(ctx, space, tenant, []QueryDomain{{source, zeroQueryKey, "g"}}))
	want := map[jsonprofile.RecordKey]CollectionMutation{}
	write := func(op string, ms []CollectionMutation) {
		base, e := soakBases(ctx, p, source)
		l.must(e)
		r, e := p.WriteCollection(ctx, CollectionPlan{Namespace: source, Operation: op, Base: base, Mutations: ms}, 1)
		l.must(e)
		if r.PhysicalChanges > 0 {
			_, e = p.CloseLifecycleOperation(ctx, source, op, 1)
			l.must(e)
		}
		for _, m := range ms {
			want[m.key()] = m
		}
	}
	var seed []CollectionMutation
	for i := 0; i < 70; i++ {
		seed = append(seed, CollectionMutation{Tenant: tenant, Collection: "objects", ID: fmt.Sprintf("opaque/%d", i), Revision: 1, Body: fmt.Sprintf(" {\"code\":\"value-%d\",\"n\":9007199254740993,\"mixed\":[null,true,{\"x\":1}]}\n", i)})
	}
	seed = append(seed, CollectionMutation{Tenant: tenant, Collection: "other", ID: "opaque/0", Revision: 1, Body: `{"code":"other-scope"}`})
	write("seed", seed)
	l.must(p.BeginDomainMigration(ctx, id, space, source, children))
	if err = p.BeginDomainMigration(ctx, id, space, source, children); err == nil {
		t.Fatal("duplicate enrollment accepted")
	}
	for _, d := range children {
		base, e := soakBases(ctx, p, d.Namespace)
		l.must(e)
		_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: d.Namespace, Operation: "ordinary-write", Base: base, Mutations: seed[:1]}, 1)
		if !errors.Is(e, ErrCollectionAdmission) {
			t.Fatal("private target accepted ordinary write", e)
		}
	}
	owner, err := p.ResolveQueryDomain(ctx, space, seed[0].key())
	l.must(err)
	if owner != source {
		t.Fatal("private targets became routable")
	}
	l.check("fresh_targets_reserved_with_matching_projections_and_hidden_from_normal_writes_and_routing")
	// Capture a batch, interrupt before reading payloads, and mutate the source.
	stop := errors.New("qualification interruption after durable capture")
	_, err = p.domainMigrationStep(ctx, q, id, migrationHooks{captured: func(*migrationJob) error { return stop }})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	j, err := p.readMigration(ctx, id)
	l.must(err)
	if _, e := p.ActivateDomainMigration(ctx, id); !errors.Is(e, ErrMigrationNotReady) {
		t.Fatal("pending copy activated", e)
	}
	if j.Pending == nil || len(j.Pending.Entries) != 64 {
		t.Fatal("batch bound", j)
	}
	if err = p.ReleasePin(ctx, source, j.Reader); err == nil {
		t.Fatal("pending migration pin was releasable")
	}
	// An over-budget durable checkpoint must refuse before any engine call;
	// neither the cursor nor the retained source may be discarded on refusal.
	savedCheckpoint, err := json.Marshal(j.Pending)
	l.must(err)
	j.Pending.Entries[0].Head.ContentBytes = migrationBatchBytes + 1
	oversize, err := json.Marshal(j.Pending)
	l.must(err)
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET pending=$2 WHERE id=$1`, id, oversize)
	l.must(err)
	if _, err = p.DomainMigrationStep(ctx, nil, id); !errors.Is(err, ErrMigration) {
		t.Fatal("over-budget replay reached engine", err)
	}
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET pending=$2 WHERE id=$1`, id, savedCheckpoint)
	l.must(err)
	j, err = p.readMigration(ctx, id)
	l.must(err)
	l.check("over_budget_checkpoint_refuses_before_engine_without_advancing_or_releasing_source")
	changed := want[j.Pending.Entries[0].Head.Key]
	changed.Revision = 2
	changed.Body = ` {"code":"changed-during-copy"} `
	deleted := want[j.Pending.Entries[1].Head.Key]
	deleted.Revision = 2
	deleted.Delete = true
	deleted.Body = ""
	logical := want[j.Pending.Entries[2].Head.Key]
	logical.Revision = 2
	behind := func(label string) CollectionMutation {
		for n := 0; n < 10000; n++ {
			m := CollectionMutation{Tenant: tenant, Collection: "objects", ID: fmt.Sprintf("%s-%d", label, n), Revision: 1, Body: `{"code":"new-behind-cursor"}`}
			hash, _ := recordKeyHash(m.key())
			if hash < j.Pending.Entries[len(j.Pending.Entries)-1].Hash {
				return m
			}
		}
		t.Fatal("behind-cursor fixture")
		return CollectionMutation{}
	}
	insert := behind("insert")
	tombstone := behind("tombstone")
	tombstone.Revision = 3
	tombstone.Delete = true
	tombstone.Body = ""
	write("during-copy", []CollectionMutation{changed, deleted, logical, insert, tombstone})
	l.check("durable_batch_pin_preserves_old_bytes_while_replacements_deletes_logical_revisions_and_new_keys_queue")
	// An unknown read cannot be declared safe merely because it is absent from
	// engine history. A subsequently provided known-terminal ID is reconcilable.
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET read_statement=$2 WHERE id=$1`, id, "/* unknown-"+id+" */ SELECT 1")
	l.must(err)
	if _, err = p.DomainMigrationStep(ctx, q, id); !errors.Is(err, ErrMigrationUncertain) {
		t.Fatal("unknown read retried/released", err)
	}
	terminalSQL := "/* terminal-" + id + " */ SELECT 1"
	terminal, err := q.Query(ctx, terminalSQL)
	l.must(err)
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET read_statement=$2,read_id=$3 WHERE id=$1`, id, terminalSQL, terminal.ID)
	l.must(err)
	l.check("unknown_read_retains_checkpoint_and_pin_until_query_is_proven_terminal")
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestComposeMigrationCrashChild$", "-test.v")
	child.Env = append(os.Environ(), "FILEPLANE_MIGRATION_CRASH_JOB="+id)
	output, e := child.CombinedOutput()
	var exited *exec.ExitError
	if !errors.As(e, &exited) || exited.ExitCode() != 73 {
		t.Fatalf("crash child: %v %s", e, output)
	}
	j, err = p.readMigration(ctx, id)
	l.must(err)
	if len(j.Pending.Plans) != 2 {
		t.Fatal("exact target plans were not durable")
	}
	var rawReceipt string
	l.must(p.DB.QueryRowContext(ctx, `SELECT metadata_location FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2 AND stage='raw'`, j.Pending.Plans[0].Namespace, j.Pending.Plans[0].Operation).Scan(&rawReceipt))
	// Same bound operation is still forbidden to callers without the worker token.
	base := j.Pending.Plans[0].Base
	_, err = p.WriteCollection(ctx, CollectionPlan{Namespace: j.Pending.Plans[0].Namespace, Operation: j.Pending.Plans[0].Operation, Base: base, Mutations: seed[:1]}, 100)
	if !errors.Is(err, ErrCollectionAdmission) {
		t.Fatal("private pending operation admitted without permit", err)
	}
	updated := false
	_, err = p.domainMigrationStep(ctx, q, id, migrationHooks{published: func(*migrationJob, int) error {
		if !updated {
			changed.Revision = 3
			changed.Body = `{"code":"newer-than-copied-revision"}`
			write("during-ack", []CollectionMutation{changed})
			updated = true
		}
		return nil
	}})
	l.must(err)
	var recovered string
	l.must(p.DB.QueryRowContext(ctx, `SELECT metadata_location FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2 AND stage='raw'`, j.Pending.Plans[0].Namespace, j.Pending.Plans[0].Operation).Scan(&recovered))
	if recovered != rawReceipt {
		t.Fatal("committed raw stage was rewritten rather than recovered")
	}
	var queued, rev int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_domain_migration_dirty WHERE migration=$1`, id).Scan(&queued))
	hash, _ := recordKeyHash(changed.key())
	l.must(p.DB.QueryRowContext(ctx, `SELECT revision FROM qualification.file_domain_migration_dirty WHERE migration=$1 AND key_hash=$2`, id, hash).Scan(&rev))
	if queued != 5 || rev != 3 {
		t.Fatal("copy acknowledgement erased/coalescing lost newer source changes", queued, rev)
	}
	l.check("real_process_death_after_raw_commit_recovers_exact_receipt_and_acknowledges_only_copied_revisions")
	// A live process owns its job session; a second worker refuses immediately.
	conn, err := p.DB.Conn(ctx)
	l.must(err)
	_, err = conn.ExecContext(ctx, `SELECT pg_advisory_lock(hashtextextended('domain-migration:' || $1,0))`, id)
	l.must(err)
	if _, err = p.DomainMigrationStep(ctx, q, id); !errors.Is(err, ErrMigrationBusy) {
		t.Fatal("two workers entered same job", err)
	}
	_, err = conn.ExecContext(ctx, `SELECT pg_advisory_unlock(hashtextextended('domain-migration:' || $1,0))`, id)
	l.must(err)
	l.must(conn.Close())
	l.check("concurrent_worker_refuses_busy_job_without_releasing_or_replacing_its_checkpoint")
	// Actual background binary keeps polling after it drains the initial copy.
	worker := exec.CommandContext(ctx, "/migration-worker")
	worker.Env = append(os.Environ(), "FILEPLANE_MIGRATION="+id, "FILEPLANE_MIGRATION_INTERVAL=25ms")
	l.must(worker.Start())
	done := make(chan error, 1)
	go func() { done <- worker.Wait() }()
	workerStopped := false
	defer func() {
		if !workerStopped {
			_ = worker.Process.Kill()
			<-done
		}
	}()
	waitCaughtUp := func() {
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			select {
			case e := <-done:
				workerStopped = true
				t.Fatal("background worker exited", e)
			default:
			}
			s, e := p.ReadDomainMigrationStatus(ctx, id)
			l.must(e)
			if s.CaughtUp {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		s, _ := p.ReadDomainMigrationStatus(ctx, id)
		t.Fatal("catch-up deadline", s)
	}
	waitCaughtUp()
	changed.Revision = 4
	changed.Body = " {\"code\":\"after-caught-up\"}\n"
	write("after-caught-up", []CollectionMutation{changed})
	waitCaughtUp()
	l.must(worker.Process.Signal(syscall.SIGTERM))
	workerErr := <-done
	workerStopped = true
	l.must(workerErr)
	l.check("background_process_finishes_initial_copy_then_automatically_catches_new_writes_after_becoming_idle")
	var idleBefore, idleAfter int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT worker_epoch FROM qualification.file_domain_migrations WHERE id=$1`, id).Scan(&idleBefore))
	for i := 0; i < 3; i++ {
		worked, e := p.DomainMigrationStep(ctx, nil, id)
		l.must(e)
		if worked {
			t.Fatal("idle worker performed migration work")
		}
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT worker_epoch FROM qualification.file_domain_migrations WHERE id=$1`, id).Scan(&idleAfter))
	if idleBefore != idleAfter {
		t.Fatal("idle polling churned authority leases")
	}
	l.check("idle_worker_uses_read_only_status_probe_without_epoch_churn_or_engine_work")
	// Compare authoritative identity/revision/delete state and every live raw body
	// independently. No model and no test-only map activation is used here.
	var headsTotal int
	for _, d := range children {
		var n int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_collection_heads WHERE namespace=$1`, d.Namespace).Scan(&n))
		headsTotal += n
		pair, e := p.PinRoutedCurrent(ctx, d.Namespace, "migration-oracle")
		l.must(e)
		group := map[string][]string{}
		for key, m := range want {
			hash, _ := recordKeyHash(key)
			if hash < d.Lower || hash >= d.Upper {
				continue
			}
			h, e := p.ReadCollectionHead(ctx, d.Namespace, key)
			l.must(e)
			content, size := mutationContent(m)
			if h == nil || h.Revision != m.Revision || h.Deleted != m.Delete || h.ContentHash != content || h.ContentBytes != size {
				t.Fatal("target head mismatch", key, h, m.Revision)
			}
			if !m.Delete {
				group[m.Collection] = append(group[m.Collection], m.ID)
			}
		}
		for col, ids := range group {
			sort.Strings(ids)
			a := &PreparedCollectionQuery{namespace: d.Namespace, tenant: tenant, collection: col, pair: pair}
			result, _, _, e := p.hydrateCollectionIDs(ctx, q, a, ids)
			l.must(e)
			l.must(verifyHydratedIDs(result.Rows, ids))
			for _, row := range result.Rows {
				var id, body string
				l.must(json.Unmarshal(row[0], &id))
				l.must(json.Unmarshal(row[1], &body))
				key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, RecordID: id}
				if body != want[key].Body {
					t.Fatal("raw bytes changed", key)
				}
			}
		}
		l.must(p.ReleasePin(ctx, d.Namespace, "migration-oracle"))
		_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_collection_heads SET revision=revision+1 WHERE namespace=$1`, d.Namespace)
		if e == nil {
			t.Fatal("legacy head publisher bypassed private target guard")
		}
	}
	if headsTotal != len(want) {
		t.Fatal("missing or duplicate target identities", headsTotal, len(want))
	}
	s, err := p.ReadDomainMigrationStatus(ctx, id)
	l.must(err)
	if !s.CaughtUp {
		t.Fatal(s)
	}
	report["final_status"] = s
	report["record_identities"] = len(want)
	var pins, admissions int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=ANY($1::text[])`, []string{source, children[0].Namespace, children[1].Namespace}).Scan(&pins))
	if pins != 0 {
		t.Fatal("pin leak", pins)
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_collection_admissions WHERE namespace=ANY($1::text[])`, []string{children[0].Namespace, children[1].Namespace}).Scan(&admissions))
	if admissions > 10 || admissions >= len(want) {
		t.Fatal("one publication per record", admissions)
	}
	report["target_publications"] = admissions
	owner, err = p.ResolveQueryDomain(ctx, space, changed.key())
	l.must(err)
	if owner != source {
		t.Fatal("worker activated ownership without proof")
	}
	l.check("exact_raw_bodies_scoped_ids_logical_revisions_and_tombstones_match_with_batched_publications_and_no_pin_leaks")
	l.check("caught_up_is_observational_only_targets_remain_private_and_source_remains_authoritative")
	if os.Getenv("FILEPLANE_MIGRATION_ACTIVATION") == "1" {
		report["activation_implemented"] = true
		report["profile"] = "verified-domain-activation-v1"
		report["explicit_fixture_source_rebuilds"] = 1
		qualifyMigrationActivation(l, id, space, tenant, source, children, want, write)
		status, e := p.ReadDomainMigrationStatus(ctx, id)
		l.must(e)
		report["final_status"] = status
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins p JOIN qualification.file_query_claims c USING(namespace) WHERE c.space=$1`, space).Scan(&pins))
		if pins != 0 {
			t.Fatal("activation pin leak", pins)
		}
	}
}
