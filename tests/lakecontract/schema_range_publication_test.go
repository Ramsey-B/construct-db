package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeRangePublication(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated metadata database")
	}
	ctx := context.Background()
	db := queueControl(t)
	namespace := fmt.Sprintf("range-publication-%d", time.Now().UnixNano())
	repo, _ := schemapg.New(db, namespace)
	if err := repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "synthetic", CollectionID: "ranges"}
	source := jsonprofile.Source{Collection: c, Slice: "current", Snapshot: "old"}
	p, _ := jsonprofile.New(source, jsonprofile.DefaultLimits())
	if err := p.Observe([]byte(`{"old":true}`)); err != nil {
		t.Fatal(err)
	}
	old, err := repo.Replace(ctx, 0, p.Summary())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = repo.RetainGeneration(ctx, c, old.Revision, time.Time{}); err != nil {
		t.Fatal(err)
	}
	source.Snapshot = "wide"
	build, err := repo.BeginRanges(ctx, old.Revision, source, jsonprofile.DefaultLimits(), schemacatalog.UnitDigest("one immutable unit"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.PublishRanges(ctx, build); !errors.Is(err, schemacatalog.ErrPending) {
		t.Fatal("unfinished build published", err)
	}
	var raw [][]byte
	for j := 0; j < 8; j++ {
		m := map[string]any{}
		for i := 0; i < 512; i++ {
			m[fmt.Sprintf("f%04d", i)] = fmt.Sprintf("key-%d", j)
		}
		b, _ := json.Marshal(m)
		raw = append(raw, b)
	}
	staged := 0
	for turn := 0; turn < 128; turn++ {
		// Recreate the repository each turn: all progress is durable, not in Go.
		repo, _ = schemapg.New(db, namespace)
		resumed, e := repo.BeginRanges(ctx, old.Revision, source, jsonprofile.DefaultLimits(), build.Inventory, 1)
		if e != nil || resumed != build {
			t.Fatal("build did not resume", e)
		}
		w, found, e := repo.NextRange(ctx, build)
		if e != nil {
			t.Fatal(e)
		}
		if !found {
			break
		}
		p, e := jsonprofile.NewRange(jsonprofile.Source{Collection: c, Slice: schemacatalog.RangeUnitSlice, Snapshot: "union:1"}, build.Limits, w.Range)
		if e != nil {
			t.Fatal(e)
		}
		for _, record := range raw {
			if e = p.Observe(record); e != nil {
				break
			}
		}
		if e != nil {
			var overflow *jsonprofile.RangeOverflow
			if !errors.As(e, &overflow) || overflow.SplitAt == "" {
				t.Fatal(e)
			}
			if e = repo.SplitRange(ctx, build, w, overflow.SplitAt); e != nil {
				t.Fatal(e)
			}
			if e = repo.SplitRange(ctx, build, w, overflow.SplitAt); !errors.Is(e, schemacatalog.ErrConflict) {
				t.Fatal("stale split succeeded", e)
			}
			continue
		}
		evidence, e := p.Evidence("")
		if e != nil {
			t.Fatal(e)
		}
		w.Unit = 1
		w.Checkpoint, e = evidence.Checkpoint()
		if e != nil {
			t.Fatal(e)
		}
		w.Evidence = w.Checkpoint.Bytes()
		bad := w
		bad.Evidence = []byte(`{"invalid":true}`)
		if e = repo.SaveRange(ctx, build, 0, bad); e == nil {
			t.Fatal("handle authorized changed checkpoint bytes")
		}
		if e = repo.SaveRange(ctx, build, 0, w); e != nil {
			t.Fatal(e)
		}
		if e = repo.SaveRange(ctx, build, 0, w); !errors.Is(e, schemacatalog.ErrConflict) {
			t.Fatal("stale checkpoint succeeded", e)
		}
		w.Revision++
		bad.Revision = w.Revision
		if e = repo.StageRange(ctx, build, bad); e == nil {
			t.Fatal("handle authorized changed staging bytes")
		}
		if e = repo.StageRange(ctx, build, w); e != nil {
			t.Fatal(e)
		}
		if e = repo.StageRange(ctx, build, w); !errors.Is(e, schemacatalog.ErrConflict) {
			t.Fatal("range staged twice", e)
		}
		staged++
		visible, e := repo.Search(ctx, c, schemacatalog.Search{Revision: old.Revision, Limit: 16})
		if e != nil || len(visible.Fields) != 2 {
			t.Fatal("partial fields became visible", e)
		}
		if staged == 1 {
			if _, e = repo.PublishRanges(ctx, build); !errors.Is(e, schemacatalog.ErrPending) {
				t.Fatal("missing ranges accepted", e)
			}
		}
	}
	if _, err = repo.PublishRanges(ctx, build); !errors.Is(err, schemacatalog.ErrPending) {
		t.Fatal("unverified population published", err)
	}
	if err = repo.VerifyRangePopulation(ctx, build, 7); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("wrong source population verified", err)
	}
	if err = repo.VerifyRangePopulation(ctx, build, int64(len(raw))); err != nil {
		t.Fatal("exact source population rejected", err)
	}
	g, err := repo.PublishRanges(ctx, build)
	if err != nil || g.Revision != old.Revision+1 || g.Profile.RecordsSeen != 8 {
		t.Fatal("complete publication", g, err)
	}
	var fields, signatures, postings int
	if err = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM json_schema.fields WHERE catalog_id=$1),(SELECT count(*) FROM json_schema.discovery_fields WHERE catalog_id=$1),(SELECT count(*) FROM json_schema.discovery_postings WHERE catalog_id=$1)`, build.ID).Scan(&fields, &signatures, &postings); err != nil || fields != 513 || signatures != 512 || postings != 4096 {
		t.Fatal("incomplete indexed publication", fields, signatures, postings, err)
	}
	if ready, e := repo.DiscoveryReady(ctx, c, g.Revision); e != nil || !ready {
		t.Fatal("discovery not atomic", e)
	}
	if _, err = repo.PublishRanges(ctx, build); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("published build was mutable", err)
	}
	if _, err = repo.Search(ctx, c, schemacatalog.Search{Revision: old.Revision, Limit: 16}); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale current generation read", err)
	}
	history, err := repo.SearchGeneration(ctx, c, schemacatalog.Search{Revision: old.Revision, Limit: 16})
	if err != nil || len(history.Fields) != 2 {
		t.Fatal("old history changed", err)
	}
	// Starting another source invalidates the prior unpublished builder, even if
	// both were based on the same visible generation.
	source.Snapshot = "superseded"
	abandoned, err := repo.BeginRanges(ctx, g.Revision, source, build.Limits, build.Inventory, 1)
	if err != nil {
		t.Fatal(err)
	}
	unfinished, found, err := repo.NextRange(ctx, abandoned)
	if err != nil || !found {
		t.Fatal("missing unfinished work", err)
	}
	if err = repo.SplitRange(ctx, abandoned, unfinished, "$"); err != nil {
		t.Fatal(err)
	}
	source.Snapshot = "newer"
	active, err := repo.BeginRanges(ctx, g.Revision, source, build.Limits, build.Inventory, 1)
	if err != nil {
		t.Fatal(err)
	}
	var inherited int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.range_work WHERE build=$1`, active.ID).Scan(&inherited); err != nil || inherited != staged+1 {
		t.Fatal("write discarded unfinished range splits", inherited, err)
	}
	if _, err = repo.PublishRanges(ctx, abandoned); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("superseded build accepted", err)
	}
	for i := 0; i < 10; i++ {
		if err = repo.PruneFieldState(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var alive int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.generations WHERE id=ANY($1)`, []int64{build.ID, active.ID}).Scan(&alive); err != nil || alive != 2 {
		t.Fatal("cleanup removed current or active build", alive, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.generations WHERE id=$1`, abandoned.ID).Scan(&alive); err != nil || alive != 0 {
		t.Fatal("superseded build not reclaimed", alive, err)
	}
	t.Logf("atomic publication: %d ranges, %d fields, %d signatures/%d postings; restart, missing-range, stale-CAS, history and cleanup guards pass", staged, fields, signatures, postings)
}

func TestLakeEmptyRangeUnitEvidence(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated metadata fixture")
	}
	ctx := context.Background()
	repo, err := schemapg.New(queueControl(t), fmt.Sprintf("empty-range-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	id := schemacatalog.UnitDigest("unit")
	source := jsonprofile.Source{Collection: c, Slice: schemacatalog.RangeUnitSlice, Snapshot: "empty"}
	state := func(raw string) schemacatalog.RangeUnit {
		p, e := jsonprofile.NewRange(source, jsonprofile.DefaultLimits(), jsonprofile.FieldRange{})
		if e != nil {
			t.Fatal(e)
		}
		if raw != "" {
			if e = p.Observe([]byte(raw)); e != nil {
				t.Fatal(e)
			}
		}
		evidence, e := p.Evidence("")
		if e != nil {
			t.Fatal(e)
		}
		checkpoint, e := evidence.Checkpoint()
		if e != nil {
			t.Fatal(e)
		}
		return schemacatalog.RangeUnit{Source: source, Evidence: checkpoint.Bytes(), Checkpoint: checkpoint, Done: true}
	}
	bad := state("")
	bad.Evidence = []byte(`{"invalid":true}`)
	if err = repo.SaveRangeUnit(ctx, id, 0, bad); err == nil {
		t.Fatal("handle authorized changed unit bytes")
	}
	if err = repo.SaveRangeUnit(ctx, id, 0, state("")); err != nil {
		t.Fatal(err)
	}
	got, err := repo.LoadEmptyRangeUnit(ctx, c, id)
	if err != nil || got.Source != source {
		t.Fatal("missing exact zero proof", err)
	}
	other := c
	other.TenantID = "other"
	if _, err = repo.LoadEmptyRangeUnit(ctx, other, id); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("cross-tenant zero proof", err)
	}
	// An updated unit may become nonempty: clear the compact marker in the same CAS.
	source.Snapshot = "new-content"
	if err = repo.SaveRangeUnit(ctx, id, got.Revision, state(`{"value":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.LoadEmptyRangeUnit(ctx, c, id); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("nonempty checkpoint entered zero-proof lookup", err)
	}
	full, err := repo.LoadRangeUnit(ctx, c, id, jsonprofile.FieldRange{})
	if err != nil || full.Source != source {
		t.Fatal("ordinary cache lost", err)
	}
	if err = repo.SaveRangeUnit(ctx, id, got.Revision, state("")); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale zero proof overwrote live contribution", err)
	}
	t.Log("compact zero-proof lookup: exact evidence, tenant isolation, source replacement and stale-CAS rejection pass")
}

func TestLakeFieldRangeHeterogeneous(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated bucket fixture")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	const col = "heterogeneous"
	var after []collectionapi.After
	for record := 0; record < 6; record++ {
		m := map[string]any{"cost": int64(record + 1)}
		for i := 0; i < 96; i++ {
			m[fmt.Sprintf("f%04d", record*96+i)] = i
		}
		raw, _ := json.Marshal(m)
		id := fmt.Sprintf("r%d", record)
		w := h.write("primary", col, id, string(raw), false)
		after = append(after, collectionapi.After{RecordID: id, OperationID: w.op})
	}
	g := h.ready("primary", col, after)
	fields := h.fields("primary", col, g)
	if len(fields) != 578 {
		t.Fatal("union lost fields", len(fields))
	}
	var cost string
	for _, field := range fields {
		if field.Path == `$["cost"]` {
			cost = field.ID
			if field.Documents != 6 {
				t.Fatal("field population", field)
			}
		}
	}
	query := func(g collectionapi.Schema, sum string, count int64) {
		q := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: col, Generation: g.Generation}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: col, Output: col, Mode: "sum", SumField: cost}, Limits: queryspec.Limits{Rows: 10, Bytes: 1048576}}
		raw := h.expect("primary", col, "POST", "/queries/execute", q, "", 200)
		var r collectionapi.Result
		if json.Unmarshal(raw, &r) != nil || r.Count != count || r.Sum == nil || *r.Sum != sum {
			t.Fatal("wrong heterogeneous sum", string(raw))
		}
	}
	query(g, "21", 6)
	w := h.write("primary", col, "r0", ` {"cost":11,"replacement":true} `, false)
	d := h.write("primary", col, "r1", "", true)
	g = h.ready("primary", col, []collectionapi.After{{RecordID: "r0", OperationID: w.op}, {RecordID: "r1", OperationID: d.op}})
	h.close()
	h.open()
	fields = h.fields("primary", col, g)
	if len(fields) != 387 {
		t.Fatal("retired fields survived replacement/delete", len(fields))
	}
	for _, field := range fields {
		if field.Path == `$["f0000"]` || field.Path == `$["f0096"]` {
			t.Fatal("ghost field", field.Path)
		}
	}
	query(g, "29", 5)
	t.Log("heterogeneous union: 578 paths -> 387 after replacement/delete; exact current sums 21 -> 29, worker restart and complete field pages pass")
}
