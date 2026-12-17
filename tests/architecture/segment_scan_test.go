package architecture

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

func TestSegmentUnbucketedQueries(t *testing.T) {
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
	segmentTargets(t, ctx, s)
	want := map[string]string{}
	for _, r := range seed {
		want[r.ID] = string(r.Data)
	}
	// Same bucket is not identity/equality. Both plans must reject this label
	// when asked for "active", including within a correlated array predicate.
	var collision string
	for i := 0; ; i++ {
		collision = fmt.Sprintf("collision-%d", i)
		if indexBucket(collision) == indexBucket("active") {
			break
		}
	}
	for stage := 0; stage < 2; stage++ {
		lease := fmt.Sprintf("scan-%d", stage)
		if err := s.pin(ctx, lease); err != nil {
			t.Fatal(err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		for v, n := range segmentQueryOracle(t, want) {
			for _, bucketed := range []bool{true, false} {
				q, args, err := s.memberSQL(lease, skewPlan(v), bucketed)
				if err != nil || strings.Contains(q, "sha256") != bucketed {
					t.Fatal("physical bucket selection", err, q)
				}
				var got int64
				if err := tx.QueryRowContext(ctx, q, args...).Scan(&got); err != nil || got != n {
					t.Fatal("bucket ablation changed answer", stage, v, bucketed, got, n, err)
				}
			}
		}
		tx.Rollback()
		if stage == 0 {
			for i := 0; i < 8; i++ {
				d := skewDocument{"a0", "u7", "replacement", []skewItem{{collision, "ready"}, {"active", "other"}}}
				if i%3 == 0 {
					d.Items = []skewItem{}
				}
				body, _ := json.Marshal(d)
				r := segmentRecord{ID: seed[i].ID, Data: body, Deleted: i%3 == 1}
				if _, err := s.put(ctx, fmt.Sprintf("ablation-%d", i), r, ""); err != nil {
					t.Fatal(err)
				}
				if r.Deleted {
					delete(want, r.ID)
				} else {
					want[r.ID] = string(body)
				}
			}
		}
	}
	bad := skewPlan(1)
	bad.Any[0].Where = bad.Any[0].Where[1:] // state without the required anchor
	for _, bucketed := range []bool{true, false} {
		if _, _, err := s.memberSQL("scan-1", bad, bucketed); err == nil {
			t.Fatal("unbucketed path bypassed anchor validation")
		}
	}
}

// An isolated immutable-fixture ablation, not a capacity or replacement read
// path: cold-only SQL is valid here ONLY because no hot versions/old generations
// exist. Alternate order across rounds; do not warm the offered-load benchmark.
func TestSegmentScanNative(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SEGMENT_SCAN") != "1" {
		t.Skip("explicit native scan diagnostic only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("segment_scan_%d", time.Now().UnixNano())
	c, x := segmentDefinition(t)
	s := segmentStore{db: openLake(t, ctx, binding, true), tenant: "a", catalog: c, index: x, rowLimit: 16384, hotLimit: 256, parts: 64}
	segmentLoadSeed(t, ctx, s, 1000000)
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 1000000; i++ {
		o.apply(skewBase(i), 1)
	}
	reader := openLake(t, ctx, binding, false)
	tx, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	states, err := s.currentBundle(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range states {
		if m.Generation != 1 || m.Head != 1 || m.HotRows != 0 {
			t.Fatal("cold-only diagnostic precondition", m)
		}
	}
	checks := 0
	for round := 0; round < 2; round++ {
		for v, want := range o.counts {
			for j := 0; j < 4; j++ {
				mode := j
				if round == 1 {
					mode = 3 - j
				}
				bucketed, visible := mode%2 == 0, mode < 2
				q, args, err := s.memberSQL("", skewPlan(v), bucketed)
				if !visible {
					q, args, err = x.compileUniqueMembershipAccess(c, skewPlan(v), s.tenant, "cold_members", bucketed)
					q = "WITH cold_members AS NOT MATERIALIZED (SELECT " + segmentMembershipProjection(bucketed) + " FROM lake.segment_members m) " + q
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
						return fmt.Errorf("ablation answer %d want %d", got, want)
					}
					return nil
				})
				metric["round"], metric["variant"], metric["bucketed"], metric["visibility"] = round, v, bucketed, visible
				scaleLog(t, "SEGMENT_SCAN_ABLATION", metric)
				checks++
			}
		}
	}
	scaleLog(t, "SEGMENT_SCAN_COMPLETE", map[string]any{"binding": binding, "exact_checks": checks, "cold_only_diagnostic": true, "production_api": false})
}
