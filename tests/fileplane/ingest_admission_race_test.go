package fileplane

import (
	"context"
	"encoding/json"
	"time"
)

// Force the READ COMMITTED statement snapshot to precede a competing admission
// commit, while the reservation is waiting for that admission's domain lock.
func qualifyIngestAdmissionRace(l *live) {
	p, ctx := l.p, l.ctx
	ns, _ := loadSeed(l, 1024)
	l.must(p.EnableIngestionMaintenance(ctx, ns))
	// Deterministic rewrite-pressure history makes this low-file-count source
	// eligible for splitting without consuming headroom needed by the writer.
	_, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET packings=4 WHERE namespace=$1`, ns)
	l.must(err)
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	plan := CollectionPlan{ns, "admitted-during-maintenance-lock-wait", base, []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: loadBody(0, 2)}}}
	digest, err := plan.digest()
	l.must(err)
	tx, err := p.DB.BeginTx(ctx, nil)
	l.must(err)
	defer tx.Rollback()
	var epoch int64
	l.must(tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch))
	raceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	type outcome struct {
		worked bool
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		worked, err := p.prepareIngestRebuild(raceCtx, ns)
		done <- outcome{worked, err}
	}()
	// Always release the row lock and drain the goroutine, including assertions.
	drained := false
	defer func() {
		tx.Rollback()
		cancel()
		if !drained {
			<-done
		}
	}()
	for {
		var waiting bool
		l.must(p.DB.QueryRowContext(raceCtx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND query=$1 AND state='active' AND wait_event_type='Lock')`, ingestReservationLockSQL).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case result := <-done:
			drained = true
			l.t.Fatal("reservation did not wait for domain lock", result)
		case <-raceCtx.Done():
			l.t.Fatal("reservation lock wait not observed", raceCtx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	// This is the same decision/insert as admission, under its already-held lock.
	heads, err := loadCollectionHeads(ctx, tx, ns, plan.Mutations)
	l.must(err)
	hash, err := recordKeyHash(plan.Mutations[0].key())
	l.must(err)
	head, ok := heads[hash]
	if !ok {
		l.t.Fatal("missing seed head")
	}
	decision, err := decideCollectionMutation(plan.Mutations[0], &head)
	l.must(err)
	data, err := json.Marshal([]collectionDecision{decision})
	l.must(err)
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_collection_admissions(namespace,operation,digest,base_generation,decisions) SELECT $1,$2,$3,generation,$4 FROM qualification.file_collection_authority WHERE namespace=$1`, ns, plan.Operation, digest, data)
	l.must(err)
	l.must(tx.Commit())
	result := <-done
	drained = true
	l.must(result.err)
	if result.worked {
		l.t.Fatal("maintenance missed the just-committed admission")
	}
	var untouched bool
	l.must(p.DB.QueryRowContext(ctx, `SELECT active_op IS NULL AND raw_location=$2 AND items_location=$3 AND NOT EXISTS(SELECT 1 FROM qualification.file_ingest_rebuilds WHERE namespace=$1) AND EXISTS(SELECT 1 FROM qualification.file_ingest_maintenance_queue WHERE namespace=$1) FROM qualification.file_domains WHERE namespace=$1`, ns, base["raw"], base["items"]).Scan(&untouched))
	if !untouched {
		l.t.Fatal("blocked reservation changed authority or lost queued work")
	}
	r, err := p.WriteCollection(ctx, plan, epoch)
	l.must(err)
	if r.PhysicalChanges != 1 || r.LogicalKeys != 1 {
		l.t.Fatal("admitted writer did not finish", r)
	}
	_, err = p.CloseLifecycleOperation(ctx, ns, plan.Operation, epoch)
	l.must(err)
	l.check("maintenance_lock_wait_rechecks_new_admission_before_reserving_and_writer_resumes_exact_plan")
}
