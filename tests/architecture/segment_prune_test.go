package architecture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

func TestSegmentReadViewScope(t *testing.T) {
	for _, unpruned := range []bool{false, true} {
		t.Run(fmt.Sprintf("unpruned=%t", unpruned), func(t *testing.T) { segmentReadViewScope(t, unpruned) })
	}
}

func segmentReadViewScope(t *testing.T, unpruned bool) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	runSQL(t, ctx, db, "ATTACH ':memory:' AS lake")
	c, x := segmentDefinition(t)
	s := segmentStore{db: db, tenant: "a", catalog: c, index: x, unpruned: unpruned}
	seed, _ := segmentSeed()
	if err := s.init(ctx, seed); err != nil {
		t.Fatal(err)
	}
	segmentTargets(t, ctx, s)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := s.readView(ctx, tx, "")
	if err != nil {
		t.Fatal(err)
	}
	q, _, err := s.prunedMemberSQL(tx, view, skewPlan(1))
	if err != nil || strings.Contains(q, "generation_key IN") == unpruned {
		t.Fatal("pruning control not isolated", err, q)
	}
	if got, err := s.queryReadView(ctx, tx, view, skewPlan(1)); err != nil || got != 64 {
		t.Fatal(got, err)
	}
	for _, fault := range []string{"tenant", "definition", "missing segment", "invalid head", "nil transaction"} {
		t.Run(fault, func(t *testing.T) {
			bad := view
			bad.states = append([]segmentState(nil), view.states...)
			switch fault {
			case "tenant":
				bad.tenant = "b"
			case "definition":
				bad.definition = "stale"
			case "missing segment":
				bad.states = bad.states[1:]
			case "invalid head":
				bad.states[0].Head = 0
			case "nil transaction":
				bad.tx = nil
			}
			if _, err := s.queryReadView(ctx, tx, bad, skewPlan(1)); !errors.Is(err, authority.ErrInvariant) {
				t.Fatal("invalid bundle used", err)
			}
		})
	}
	tx.Rollback()
	if _, err := s.queryReadView(ctx, tx, view, skewPlan(1)); err == nil {
		t.Fatal("closed transaction reused")
	}
	next, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Rollback()
	if _, err := s.queryReadView(ctx, next, view, skewPlan(1)); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("bundle crossed transaction boundary", err)
	}
}

func TestSegmentGenerationKeyIntegrity(t *testing.T) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	runSQL(t, ctx, db, "ATTACH ':memory:' AS lake")
	c, x := segmentDefinition(t)
	s := segmentStore{db: db, tenant: "a", catalog: c, index: x}
	seed, _ := segmentSeed()
	if err := s.init(ctx, seed); err != nil {
		t.Fatal(err)
	}
	r := seed[0]
	r.Data = json.RawMessage(`{"account":"a0","owner":"u7","items":[{"label":"active","state":"ready"}]}`)
	if _, err := s.put(ctx, "key-proof", r, ""); err != nil {
		t.Fatal(err)
	}
	batch := [][]selectiveDelta{{{ID: r.ID, Data: r.Data}}}
	if err := s.checkChanges(ctx, batch); err != nil {
		t.Fatal(err)
	}
	runSQL(t, ctx, db, "UPDATE lake.segment_hot_members SET generation_key='wrong'")
	if err := s.checkChanges(ctx, batch); err == nil {
		t.Fatal("corrupt derived routing key passed tuple verification")
	}
}

// Same immutable targets and fixture schema as the capacity gate, but explicit
// mixed generation/head histories. This is isolated read-cost qualification,
// not a concurrent capacity pass. No historical fixture is modified.
func TestSegmentPruningNative(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SEGMENT_PRUNE") != "1" {
		t.Skip("explicit native generation-pruning diagnostic only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("segment_prune_%d", time.Now().UnixNano())
	c, x := segmentDefinition(t)
	s := segmentStore{db: openLake(t, ctx, binding, true), tenant: "a", catalog: c, index: x, rowLimit: 16384, hotLimit: 256, parts: 64}
	segmentLoadSeed(t, ctx, s, 1000000)
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 1000000; i++ {
		o.apply(skewBase(i), 1)
	}
	wants := map[string][5]int64{"old": o.counts}
	if err := s.pin(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	ids := make([]int, 64)
	for p := range ids {
		ids[p] = -1
	}
	for i, found := 0, 0; found < 64; i++ {
		if i >= 1000000 {
			t.Fatal("fixture routing incomplete")
		}
		p := s.partFor(fmt.Sprintf("opaque/provider.[%d]", i))
		if ids[p] < 0 {
			ids[p], found = i, found+1
		}
	}
	previous := make([]*skewDocument, 64)
	for p, id := range ids {
		previous[p] = skewBase(id)
	}
	for turn := 0; turn < 2; turn++ {
		for p, id := range ids {
			o.apply(previous[p], -1)
			var d *skewDocument
			switch (p + turn) % 4 {
			case 0:
				d = &skewDocument{"a0", "u7", "ready", []skewItem{{"active", "ready"}, {"rare-42", "ready"}, {"active", "ready"}}}
			case 1:
				d = &skewDocument{"a0", "u7", "empty", []skewItem{}}
			case 3:
				d = &skewDocument{"a1", "u8", "split", []skewItem{{"active", "other"}, {"decoy", "ready"}}}
			}
			o.apply(d, 1)
			body := []byte("{}")
			if d != nil {
				body, _ = json.Marshal(d)
			}
			if _, err := s.put(ctx, fmt.Sprintf("prune-%d-%d", turn, p), segmentRecord{fmt.Sprintf("opaque/provider.[%d]", id), body, d == nil}, ""); err != nil {
				t.Fatal(err)
			}
			previous[p] = d
		}
		// 32 segments reach generation 2; then 16 reach generation 3. The
		// other segments keep their earlier generations with newer hot heads.
		for p := 0; p < 32/(turn+1); p++ {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			m, err := s.state(ctx, tx, p)
			if err == nil {
				_, err = s.rebase(ctx, tx, p, m, "")
			}
			if err == nil {
				err = tx.Commit()
			}
			tx.Rollback()
			if err != nil {
				t.Fatal(err)
			}
		}
		lease := "middle"
		if turn == 1 {
			lease = "current"
		}
		wants[lease] = o.counts
		if err := s.pin(ctx, lease); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.mergeHot(t, ctx, postgres(t), binding); err != nil {
		t.Fatal(err)
	}
	reader := openLake(t, ctx, binding, false)
	tx, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	checks, reductions := 0, 0
	for round := 0; round < 2; round++ {
		for _, lease := range []string{"old", "middle", "current"} {
			view, err := s.readView(ctx, tx, lease)
			if err != nil {
				t.Fatal(err)
			}
			for v, want := range wants[lease] {
				files := [4]int{}
				for j := 0; j < 4; j++ {
					mode := j
					if round == 1 {
						mode = 3 - j
					}
					q, args, err := s.memberSQL(lease, skewPlan(v), false)
					if mode == 3 {
						q, args, err = s.prunedMemberSQL(tx, view, skewPlan(v))
					} else if mode != 0 {
						q, args, err = s.boundMemberSQL(tx, view, skewPlan(v), mode == 2)
					}
					if err != nil {
						t.Fatal(err)
					}
					metric := rangeProfile(t, ctx, tx, func() error {
						var got int64
						if err := tx.QueryRowContext(ctx, q, args...).Scan(&got); err != nil {
							return err
						}
						if got != want {
							return fmt.Errorf("pruning answer %d want %d", got, want)
						}
						return nil
					})
					files[mode] = metric["files"].(int)
					metric["round"], metric["view"], metric["variant"], metric["mode"] = round, lease, v, []string{"catalog_join", "bound_join", "bound_pruned", "catalog_pruned"}[mode]
					scaleLog(t, "SEGMENT_PRUNE_PROFILE", metric)
					checks++
				}
				if lease == "current" && v == 0 {
					if files[2] > files[0]-32 || files[3] > files[0]-32 {
						t.Fatal("historical-file pruning not demonstrated", files)
					}
					reductions++
				}
			}
		}
	}
	scaleLog(t, "SEGMENT_PRUNE_COMPLETE", map[string]any{"binding": binding, "exact_checks": checks, "physical_reduction_checks": reductions, "generation_groups": 3, "retained_cold_generations": 112, "production_api": false})
}
