package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

type maintenanceChildInput struct {
	Plan  MaintenancePlan
	Epoch int64
}

func TestMaintenanceAdoptionCrashChild(t *testing.T) {
	mode := os.Getenv("FILEPLANE_MAINTENANCE_CHILD")
	if mode != "commit" && mode != "recover" {
		t.Skip("fault child only")
	}
	var in maintenanceChildInput
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	if mode == "recover" {
		publication, err := p.RecoverMaintenance(ctx, in.Plan)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("RECOVERED %s", mustJSON(publication))
		return
	}
	if err = p.AdoptMaintenance(ctx, in.Plan, in.Epoch); err != nil {
		t.Fatal(err)
	}
	os.Exit(86) // committed, before caller receives a normal acknowledgment
}

func TestMaintenancePlanBinding(t *testing.T) {
	makePlan := func() MaintenancePlan {
		return MaintenancePlan{"fp_1", "compact", "tenant'a", map[string]string{"raw": "s3://distributed-probe/warehouse/fp_1.db/raw/metadata/base.metadata.json", "items": "s3://distributed-probe/warehouse/fp_1.db/items/metadata/base.metadata.json"}}
	}
	p := makePlan()
	original, err := p.digest()
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*MaintenancePlan){func(m *MaintenancePlan) { m.Operation = "other" }, func(m *MaintenancePlan) { m.Tenant = "other" }, func(m *MaintenancePlan) { m.Base["raw"] = strings.ReplaceAll(m.Base["raw"], "base.", "other.") }} {
		m := makePlan()
		change(&m)
		hash, err := m.digest()
		if err != nil || hash == original {
			t.Fatal("maintenance binding lost", err)
		}
	}
	for _, change := range []func(*MaintenancePlan){func(m *MaintenancePlan) { m.Namespace = "other" }, func(m *MaintenancePlan) { m.Tenant = "bad\x00" }, func(m *MaintenancePlan) { m.Base["items"] = m.Base["raw"] }, func(m *MaintenancePlan) { m.Base["extra"] = "bad" }} {
		m := makePlan()
		change(&m)
		if _, err := m.digest(); err == nil {
			t.Fatal("invalid plan accepted")
		}
	}
	bounded := &maintenancePlanningIO{opens: 32}
	if _, err := bounded.Open("metadata.avro"); err == nil {
		t.Fatal("metadata budget did not reject before storage")
	}
}

func TestComposeMaintenanceAdoption(t *testing.T) {
	if os.Getenv("FILEPLANE_MAINTENANCE_ADOPTION") != "1" {
		t.Skip("explicit maintenance adoption qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("requires isolated Compose")
	}
	report := map[string]any{"profile": "maintenance-adoption", "scale_qualified": false, "automatic_maintenance": false, "retention_qualified": false, "catalog_fenced_maintenance": false}
	ctx, cancel := context.WithTimeout(context.Background(), 23*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	c, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: c}
	defer func() {
		report["checks"] = l.checks
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	l.must(p.Catalog.CreateNamespace(ctx, []string{ns}, nil))
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
	seed := []Mutation{{"target", "replace", 1, soakBody(0, "replace", "owner", 3), false}, {"target", "stay", 1, soakBody(0, "stay", "owner", 3), false}, {"target", "delete", 1, soakBody(0, "delete", "owner", 2), false}, {"other", "replace", 1, soakBody(0, "other", "owner", 1), false}}
	updates := []Mutation{{"target", "replace", 2, soakBody(1, "replace", "owner", 1), false}, {"target", "delete", 2, "", true}}
	state := map[key]Mutation{}
	applyState(state, Plan{Mutations: seed})
	applyState(state, Plan{Mutations: updates})
	bases := map[string]string{}
	snapshots := map[string]int64{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, schema(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "commit.manifest-merge.enabled": "false", "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": "8388608"}))
		l.must(err)
		tbl, err = maintenanceAppend(ctx, tbl, stage, seed, false)
		l.must(err)
		tbl, err = maintenanceAppend(ctx, tbl, stage, updates, true)
		l.must(err)
		bases[stage] = tbl.MetadataLocation()
		snapshots[stage] = tbl.CurrentSnapshot().SnapshotID
	}
	// Register only after fixture setup; all subsequent authoritative mutations
	// are fenced by the unchanged catalog trigger.
	_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_domains(namespace,epoch,raw_location,items_location,raw_snapshot,items_snapshot) VALUES($1,1,$2,$3,$4,$5)`, ns, bases["raw"], bases["items"], snapshots["raw"], snapshots["items"])
	l.must(err)
	l.oracle(ns, state)
	checkUnchanged := func(m MaintenancePlan) {
		t.Helper()
		for _, stage := range []string{"raw", "items"} {
			tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
			l.must(err)
			if tbl.MetadataLocation() != m.Base[stage] {
				t.Fatal("authoritative pointer changed")
			}
		}
		var receipts int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2`, ns, m.Operation).Scan(&receipts))
		if receipts != 0 {
			t.Fatal("uncommitted receipt survived")
		}
		l.oracle(ns, state)
	}
	m := MaintenancePlan{ns, "compact-rollback", "target", bases}
	l.must(p.StageMaintenance(ctx, c, m, 1))
	checkUnchanged(m)
	l.check("staging_does_not_publish")
	wrong := m
	wrong.Tenant = "other"
	if err = p.AdoptMaintenance(ctx, wrong, 1); err == nil {
		t.Fatal("wrong scope accepted")
	}
	l.check("changed_scope_rejected")
	// Reject mismatched engine identity, metadata base, schema and file contents.
	var candidate, queryID, originalHash string
	l.must(p.DB.QueryRowContext(ctx, `SELECT candidate,query_id,content_hash FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage='raw'`, ns, m.Operation).Scan(&candidate, &queryID, &originalHash))
	baseMeta, _, err := p.maintenanceMetadata(ctx, bases["raw"])
	l.must(err)
	nextMeta, _, err := p.maintenanceMetadata(ctx, candidate)
	l.must(err)
	if validateMaintenanceCandidate(baseMeta, nextMeta, bases["raw"], candidate, "wrong-query") == nil || validateMaintenanceCandidate(baseMeta, nextMeta, bases["raw"]+"-wrong", candidate, queryID) == nil {
		t.Fatal("candidate query/base mismatch accepted")
	}
	encoded, err := json.Marshal(nextMeta)
	l.must(err)
	var modified map[string]json.RawMessage
	l.must(json.Unmarshal(encoded, &modified))
	modified["last-column-id"] = json.RawMessage("999")
	encoded, err = json.Marshal(modified)
	l.must(err)
	changed, err := table.ParseMetadataBytes(encoded)
	l.must(err)
	if validateMaintenanceCandidate(baseMeta, changed, bases["raw"], candidate, queryID) == nil {
		t.Fatal("candidate definition change accepted")
	}
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET content_hash=$3 WHERE namespace=$1 AND operation=$2 AND stage='raw'`, ns, m.Operation, strings.Repeat("0", 64))
	l.must(err)
	if p.AdoptMaintenance(ctx, m, 1) == nil {
		t.Fatal("candidate hash mismatch accepted")
	}
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET content_hash=$3 WHERE namespace=$1 AND operation=$2 AND stage='raw'`, ns, m.Operation, originalHash)
	l.must(err)
	checkUnchanged(m)
	l.check("candidate_query_base_definition_and_content_binding")
	// Pause after the first real catalog UPDATE; concurrent readers must still
	// observe the old pair. Then abort and verify both pointers/receipts rollback.
	ready, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- p.adoptMaintenance(ctx, m, 1, func() error {
			close(ready)
			select {
			case <-release:
				return errors.New("injected after raw")
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatal("did not reach raw update", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	checkUnchanged(m)
	close(release)
	if err = <-done; err == nil {
		t.Fatal("injected rollback committed")
	}
	checkUnchanged(m)
	l.check("partial_catalog_update_invisible_and_rolled_back")
	// Test owner takeover while adoption is waiting inside its real domain lock.
	writerDB, err := sql.Open("pgx", p.DSN)
	l.must(err)
	defer writerDB.Close()
	writerDB.SetMaxOpenConns(1)
	writer := *p
	writer.DB = writerDB
	var pid int
	l.must(writerDB.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	lock, err := p.DB.BeginTx(ctx, nil)
	l.must(err)
	defer lock.Rollback()
	var epoch int64
	l.must(lock.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch))
	go func() { done <- writer.AdoptMaintenance(ctx, m, 1) }()
	waitCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		l.must(p.DB.QueryRowContext(ctx, `SELECT coalesce(wait_event_type='Lock',false) FROM pg_stat_activity WHERE pid=$1`, pid).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatal("adoption did not wait", err)
		case <-waitCtx.Done():
			t.Fatal("adoption never reached lock")
		case <-tick.C:
		}
	}
	l.must(lock.QueryRowContext(ctx, `UPDATE qualification.file_domains SET epoch=epoch+1 WHERE namespace=$1 RETURNING epoch`, ns).Scan(&epoch))
	l.must(lock.Commit())
	if err = <-done; err == nil {
		t.Fatal("stale adopter committed")
	}
	checkUnchanged(m)
	l.check("owner_takeover_fences_waiting_adoption")
	// Real replacement and delete commit after a maintenance candidate is ready.
	m2 := MaintenancePlan{ns, "compact-stale-base", "target", bases}
	l.must(p.StageMaintenance(ctx, c, m2, epoch))
	changes := []Mutation{{"target", "replace", 3, soakBody(2, "replace", "new-owner", 2), false}, {"target", "stay", 2, "", true}}
	ingest := Plan{ns, "ingest-during-maintenance", bases, changes}
	l.commit(l.prepare(ingest, "raw", epoch))
	if err = p.AdoptMaintenance(ctx, m2, epoch); err == nil {
		t.Fatal("stale maintenance resurrected replaced/deleted records")
	}
	l.commit(l.prepare(ingest, "items", epoch))
	l.must(p.Publish(ctx, ingest, epoch))
	applyState(state, ingest)
	l.oracle(ns, state)
	l.check("concurrent_replacement_and_delete_defeat_stale_base")
	newBases := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
		l.must(err)
		newBases[stage] = tbl.MetadataLocation()
	}
	// Native SQL still cannot commit directly to the guarded authoritative table.
	_, err = c.Query(ctx, fmt.Sprintf("ALTER TABLE lake.%s.raw EXECUTE optimize WHERE tenant='target'", ns))
	if err == nil {
		t.Fatal("unbound native commit bypassed guard")
	}
	l.check("direct_native_authoritative_commit_rejected")
	m3 := MaintenancePlan{ns, "compact-commit-loss", "target", newBases}
	l.must(p.StageMaintenance(ctx, c, m3, epoch))
	// New process commits the whole pair, then dies without returning success.
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMaintenanceAdoptionCrashChild$", "-test.v")
	child.Env = append(os.Environ(), "FILEPLANE_MAINTENANCE_CHILD=commit")
	child.Stdin = strings.NewReader(mustJSON(maintenanceChildInput{m3, epoch}))
	out, err := child.CombinedOutput()
	var exited *exec.ExitError
	if !errors.As(err, &exited) || exited.ExitCode() != 86 {
		t.Fatalf("commit fault child: %v %s", err, out)
	}
	fresh, err := Open(ctx, p.DSN, os.Getenv("FILEPLANE_S3"))
	l.must(err)
	defer fresh.DB.Close()
	publication, err := fresh.RecoverMaintenance(ctx, m3)
	l.must(err)
	recoveryChild := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMaintenanceAdoptionCrashChild$", "-test.v")
	recoveryChild.Env = append(os.Environ(), "FILEPLANE_MAINTENANCE_CHILD=recover")
	recoveryChild.Stdin = strings.NewReader(mustJSON(maintenanceChildInput{m3, epoch}))
	recoveredOutput, err := recoveryChild.CombinedOutput()
	if err != nil {
		t.Fatalf("fresh recovery child: %v %s", err, recoveredOutput)
	}
	matched := false
	for _, line := range strings.Split(string(recoveredOutput), "\n") {
		if at := strings.Index(line, "RECOVERED "); at >= 0 {
			var got MaintenancePublication
			l.must(json.Unmarshal([]byte(line[at+len("RECOVERED "):]), &got))
			if got != publication || matched {
				t.Fatal("fresh recovery mismatch")
			}
			matched = true
		}
	}
	if !matched {
		t.Fatal("missing fresh-process receipt recovery")
	}
	raw, item := l.current(ns)
	if raw != publication.RawSnapshot || item != publication.ItemsSnapshot {
		t.Fatal("publication pair not atomic")
	}
	if err = p.AdoptMaintenance(ctx, m3, epoch); err == nil {
		t.Fatal("duplicate adoption accepted")
	}
	l.oracle(ns, state)
	l.check("commit_ack_loss_recovers_exact_pair_in_fresh_process_state")
	for _, stage := range []string{"raw", "items"} {
		maintenanceExact(l, ns, stage, snapshots[stage], func() map[key]Mutation {
			s := map[key]Mutation{}
			applyState(s, Plan{Mutations: seed})
			applyState(s, Plan{Mutations: updates})
			return s
		}())
	}
	l.check("pre_maintenance_pinned_snapshots_preserved")
	// A late engine write to the old private alias cannot move the real catalog.
	var alias string
	l.must(p.DB.QueryRowContext(ctx, `SELECT alias FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage='raw'`, ns, m3.Operation).Scan(&alias))
	_, err = c.Query(ctx, fmt.Sprintf(`INSERT INTO lake.%s.raw VALUES ('target','late-private-write',99,'{}')`, alias))
	l.must(err)
	tbl, err := p.Catalog.LoadTable(ctx, []string{ns, "raw"})
	l.must(err)
	if tbl.MetadataLocation() != publication.RawLocation {
		t.Fatal("late alias write moved authoritative pointer")
	}
	l.oracle(ns, state)
	l.check("late_private_engine_write_isolated")
	epoch, err = p.Claim(ctx, ns)
	l.must(err)
	nextIngest := Plan{ns, "after-adoption", map[string]string{"raw": publication.RawLocation, "items": publication.ItemsLocation}, []Mutation{{"target", "replace", 4, soakBody(3, "replace", "owner", 0), false}}}
	for _, stage := range []string{"raw", "items"} {
		l.commit(l.prepare(nextIngest, stage, epoch))
	}
	l.must(p.Publish(ctx, nextIngest, epoch))
	applyState(state, nextIngest)
	l.oracle(ns, state)
	recovered, err := fresh.RecoverMaintenance(ctx, m3)
	l.must(err)
	if recovered != publication {
		t.Fatal("recovery drifted to latest")
	}
	l.check("subsequent_ingest_and_history_independent_recovery")
	report["catalog_fenced_maintenance"] = true
	report["publication"] = publication
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}
