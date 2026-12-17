package fileplane

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

// No fixture compaction: the worker must control its own small-file growth.
// This is a bounded local capacity regression, NOT production scale approval.
func TestComposeMigrationGrowth(t *testing.T) {
	if os.Getenv("FILEPLANE_MIGRATION_GROWTH") != "1" {
		t.Skip("explicit migration growth probe")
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
	report := map[string]any{"profile": "migration-stream-profile-growth-v3", "scale_qualified": false, "model_calls": 0, "automatic_compaction": true, "streaming_profiles": true, "batch_records": migrationBatchRecords}
	var rungs []map[string]any
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["rungs"], report["checks"] = rungs, l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	for _, size := range []int{128, 256, 512, 1024, 2048, 4096} {
		stamp := time.Now().UnixNano()
		source, tenant := fmt.Sprintf("fp_%d", stamp), fmt.Sprintf("growth-%d", stamp)
		space, id := "space-"+tenant, "job-"+tenant
		mid := "8" + strings.Repeat("0", 63)
		children := []QueryDomain{{fmt.Sprintf("fp_%d", stamp+1), zeroQueryKey, mid}, {fmt.Sprintf("fp_%d", stamp+2), mid, "g"}}
		scope := jsonprofile.Collection{TenantID: tenant, CollectionID: "objects"}
		for _, ns := range []string{source, children[0].Namespace, children[1].Namespace} {
			_, err = p.CreateProjectedCollectionDomain(ctx, ns, []string{tenant}, 0, []StringProjection{{scope, []string{`$["code"]`}, ""}, {jsonprofile.Collection{TenantID: tenant, CollectionID: "other"}, []string{`$["code"]`}, ""}})
			l.must(err)
			l.must(p.EnableLifecycle(ctx, ns))
			l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{scope, {TenantID: tenant, CollectionID: "other"}}))
		}
		l.must(p.RegisterQuerySpace(ctx, space, tenant, []QueryDomain{{source, zeroQueryKey, "g"}}))
		var mutations []CollectionMutation
		var bodies int
		for i := 0; i < size; i++ {
			m := CollectionMutation{Tenant: tenant, Collection: "objects", ID: fmt.Sprintf("opaque-%d", i), Revision: 1, Body: fmt.Sprintf(` {"code":"code-%d","nested":{"value":%d},"array":[true,null,"x"]}`+"\n", i, i)}
			if size == 4096 && i == size-1 {
				// One matching relationship endpoint on the opposite child proves
				// the newly ready catalogs support an actual cross-domain join.
				m.Collection, m.Body = "other", ` {"code":"code-0"}`+"\n"
				first, _ := recordKeyHash(mutations[0].key())
				for n := 0; ; n++ {
					m.ID = fmt.Sprintf("other-%d", n)
					h, _ := recordKeyHash(m.key())
					if (h < mid) != (first < mid) {
						break
					}
				}
			}
			mutations = append(mutations, m)
			bodies += len(m.Body)
		}
		base, e := soakBases(ctx, p, source)
		l.must(e)
		_, err = p.WriteCollection(ctx, CollectionPlan{source, "seed", base, mutations}, 1)
		l.must(err)
		_, err = p.CloseLifecycleOperation(ctx, source, "seed", 1)
		l.must(err)
		l.must(p.BeginDomainMigration(ctx, id, space, source, children))
		started := time.Now()
		faulted := false
		for i := 0; i < size/64*4+8; i++ {
			status, e := p.ReadDomainMigrationStatus(ctx, id)
			l.must(e)
			if status.CaughtUp {
				break
			}
			if size == 512 && status.Compacting && !faulted {
				qualifyMigrationPackingRecovery(l, id, mutations)
				faulted = true
				continue
			}
			_, e = p.DomainMigrationStep(ctx, q, id)
			if errors.Is(e, ErrMigrationBusy) {
				time.Sleep(25 * time.Millisecond)
				continue
			}
			l.must(e)
		}
		status, e := p.ReadDomainMigrationStatus(ctx, id)
		l.must(e)
		if !status.CaughtUp {
			t.Fatal("growth did not catch up", status)
		}
		if size >= 512 && status.Compactions == 0 {
			t.Fatal("automatic packing was not exercised")
		}
		rung := map[string]any{"records": size, "raw_body_bytes": bodies, "copy_ms": time.Since(started).Milliseconds(), "batches": status.Batches, "compactions": status.Compactions, "source": source, "job": id}
		var inventories []map[string]any
		refused := false
		headCount := 0
		for _, d := range children {
			var count int
			l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_collection_heads WHERE namespace=$1`, d.Namespace).Scan(&count)) // independent test oracle only
			headCount += count
			var sample CollectionMutation
			for _, m := range mutations {
				h, _ := recordKeyHash(m.key())
				if h >= d.Lower && h < d.Upper && m.Collection == "objects" {
					sample = m
					break
				}
			}
			base, e = soakBases(ctx, p, d.Namespace)
			l.must(e)
			inv, inventoryErr := p.PartitionInventory(ctx, MaintenancePlan{d.Namespace, "growth-inventory", routeSlice(tenant, ""), base}, "raw")
			entry := map[string]any{"namespace": d.Namespace, "records": count, "observed_files": inv.Data + inv.Deletes, "observed_bytes": inv.FileBytes, "complete_inventory": inventoryErr == nil}
			pair, e := p.PinRoutedCurrent(ctx, d.Namespace, "growth-point")
			l.must(e)
			a := &PreparedCollectionQuery{namespace: d.Namespace, tenant: tenant, collection: "objects", pair: pair}
			if inventoryErr != nil {
				entry["refusal"] = inventoryErr.Error()
				// Nil engine proves admission rejects even a one-ID point read
				// before any scan rather than using LIMIT to conceal its cost.
				_, _, _, e = p.hydrateCollectionIDs(ctx, nil, a, []string{sample.ID})
				if e == nil {
					t.Fatal("over-budget child point read admitted")
				}
				refused = true
			} else {
				result, _, _, e := p.hydrateCollectionIDs(ctx, q, a, []string{sample.ID})
				l.must(e)
				l.must(verifyHydratedIDs(result.Rows, []string{sample.ID}))
				if len(result.Rows) != 1 || string(result.Rows[0][1]) != mustJSON(sample.Body) {
					t.Fatal("growth raw body oracle")
				}
			}
			l.must(p.ReleasePin(ctx, d.Namespace, "growth-point"))
			if size == 1024 || size == 4096 {
				workerCtx, stop := context.WithCancel(ctx)
				done := make(chan error, 1)
				go func() { done <- p.RunCollectionProfiler(workerCtx, q, d.Namespace, 25*time.Millisecond, nil) }()
				var card CatalogScopeCard
				for until := time.Now().Add(30 * time.Second); time.Now().Before(until); {
					page, e := p.ReadCatalog(ctx, d.Namespace, CatalogRequest{Tenant: tenant, Collections: []string{"objects"}, Limit: 16})
					if e != nil {
						stop()
						<-done
						t.Fatal(e)
					}
					card = page.Scopes[0]
					if card.Status == "ready" || card.Status == "refused" {
						break
					}
					time.Sleep(25 * time.Millisecond)
				}
				stop()
				<-done
				entry["catalog"] = card
				var objects int64
				for _, m := range mutations {
					h, _ := recordKeyHash(m.key())
					if m.Collection == "objects" && h >= d.Lower && h < d.Upper {
						objects++
					}
				}
				if card.Status != "ready" || !card.Complete || card.RecordsProfiled != objects {
					t.Fatal("streamed child catalog does not cover exact live records", card, objects)
				}
			}
			inventories = append(inventories, entry)
		}
		if headCount != size {
			t.Fatal("growth copied identity count", headCount, size)
		}
		rung["targets"], rung["point_read_refused"] = inventories, refused
		rungs = append(rungs, rung)
		if refused {
			report["first_refused_records"] = size
			report["capacity_blocker"] = "copy batches accumulate target files beyond bounded per-slice reads; autonomous packing/compaction is required"
			t.Error("automatic packing did not keep the target within the existing read budget")
			return
		}
		var pins int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=ANY($1::text[])`, []string{source, children[0].Namespace, children[1].Namespace}).Scan(&pins))
		if pins != 0 {
			t.Fatal("packing/profile pin leak", pins)
		}
		if size == 4096 {
			// Let the actual controller finish any remaining catalog roots and
			// activate; do not race cancellation of the profiler's catalog loop.
			workerCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- p.RunDomainMigrationWithActivation(workerCtx, q, id, 25*time.Millisecond, nil) }()
			activated := false
			for until := time.Now().Add(30 * time.Second); time.Now().Before(until); {
				status, e := p.ReadDomainMigrationStatus(ctx, id)
				if e != nil {
					stop()
					<-done
					t.Fatal(e)
				}
				if status.Phase == "activated" {
					activated = true
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			stop()
			<-done
			if !activated {
				t.Fatal("streamed migration controller did not activate")
			}
			_, e := p.ActivateDomainMigration(ctx, id) // receipt replay
			l.must(e)
			qualifyStreamedMigrationQueries(l, space, tenant, mutations[0], mutations[len(mutations)-1])
			l.check("4096_record_migration_has_complete_streamed_catalogs_activates_and_executes_exact_cross_child_join_and_count")
		}
		l.check(fmt.Sprintf("%d_records_copied_with_exact_sample_raw_reads_and_no_fixture_compaction", size))
	}
}

func qualifyStreamedMigrationQueries(l *live, space, tenant string, want, otherRecord CollectionMutation) {
	// Field IDs are stable across physical domains and discovered via catalogs,
	// not constructed from caller-supplied SQL or raw-document embeddings.
	owner, err := l.p.ResolveQueryDomain(l.ctx, space, want.key())
	l.must(err)
	page, err := l.p.ReadCatalog(l.ctx, owner, CatalogRequest{Tenant: tenant, Collections: []string{"objects"}, Limit: 16})
	l.must(err)
	field := ""
	for _, f := range page.Fields {
		if f.Field.Path == `$["code"]` {
			field = f.Field.ID
		}
	}
	otherOwner, err := l.p.ResolveQueryDomain(l.ctx, space, otherRecord.key())
	l.must(err)
	other, err := l.p.ReadCatalog(l.ctx, otherOwner, CatalogRequest{Tenant: tenant, Collections: []string{"other"}, Limit: 16})
	l.must(err)
	left := ""
	for _, f := range other.Fields {
		if f.Field.Path == `$["code"]` {
			left = f.Field.ID
		}
	}
	if field == "" || left == "" || owner == otherOwner {
		l.t.Fatal("missing cross-child relationship fixture")
	}
	relation := CollectionRelation{ID: "same-code", Left: "other", Right: "objects", LeftField: left, RightField: field}
	for _, kind := range []string{"right_records", "right_count"} {
		c, e := l.p.ReadQuerySpaceContext(l.ctx, space, tenant, relation)
		l.must(e)
		proposal := CollectionQueryProposal{Status: "ready", Relation: relation.ID, Result: kind, Predicates: []CollectionPredicate{{Field: left, Value: "code-0"}}}
		prepared, e := l.p.PrepareQuerySpace(l.ctx, space, tenant, "stream-growth-query", c.View, relation, proposal)
		l.must(e)
		result, e := l.p.ExecuteQuerySpace(l.ctx, l.q, prepared)
		l.must(e)
		l.must(l.p.ReleaseQuerySpace(l.ctx, prepared))
		if kind == "right_records" && (len(result.Records) != 1 || result.Records[0].ID != want.ID || result.Records[0].Body != want.Body) {
			l.t.Fatal("streamed catalog join raw oracle", result)
		}
		if kind == "right_count" && (result.Count == nil || *result.Count != 1) {
			l.t.Fatal("streamed catalog count oracle", result)
		}
	}
}
