package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeSchemaPopulation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, compatibility := range []bool{false, true} {
		name, count := "native", 257
		if compatibility {
			name, count = "compatibility", 4101
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			warehouse, db, store, a, c := queueFixture(t)
			c.CollectionID = "population-" + name
			if compatibility {
				createCompatibilityTable(t, warehouse, c)
			} else if err := store.EnsureCollection(ctx, c); err != nil {
				t.Fatal(err)
			}
			const baseRaw = ` {"n":1,"items":[{"v":"yes","n":1},{"v":"no","n":-1}]} `
			const tailRaw = ` {"n":1,"tail":true,"items":[{"v":"yes","n":1},{"v":"no","n":-1}]} `
			var batch []lakerecords.Write
			for i := 0; i < count; i++ {
				raw := baseRaw
				if i == count-1 {
					raw = tailRaw
				}
				batch = append(batch, newQueueWrite(t, a, c, fmt.Sprintf("r-%06d", i), raw))
				if len(batch) == 128 || i == count-1 {
					publishQueue(t, a, batch...)
					batch = nil
				}
			}
			limits := jsonprofile.DefaultLimits()
			limits.Records = 64 // Work admission, deliberately smaller than both populations.
			reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
			source, _ := lakerecords.NewSchemaSource(reader)
			snap, err := source.Open(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			original := snap.Identity()
			if err = snap.Close(); err != nil {
				t.Fatal(err)
			}
			if err = reader.Close(); err != nil {
				t.Fatal(err)
			}
			repo, _ := schemapg.New(db, warehouse)
			if err = repo.Init(ctx); err != nil {
				t.Fatal(err)
			}
			p, _ := jsonprofile.New(original, limits)
			if err = p.Observe([]byte(baseRaw)); err != nil {
				t.Fatal(err)
			}
			old := p.Summary()
			old.Complete = false
			old.Reasons = []string{"source_record_budget", "field_range_incomplete"}
			if _, err = repo.Replace(ctx, 0, old); err != nil {
				t.Fatal(err)
			}
			changed, migrated, finished := false, false, false
			maxInventoryBytes, turns := 0, 0
			for ; turns < 160; turns++ {
				reader = lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
				source, _ = lakerecords.NewSchemaSource(reader)
				repo, _ = schemapg.New(db, warehouse)
				service, e := schemacatalog.New(source, repo, limits)
				if e != nil {
					t.Fatal(e)
				}
				g, e := service.Refresh(ctx, c)
				if e != nil && !errors.Is(e, schemacatalog.ErrPending) {
					t.Fatal(e)
				}
				mutate := !compatibility && !changed && errors.Is(e, schemacatalog.ErrPending)
				if compatibility {
					inv, ie := repo.LoadInventory(ctx, c)
					if ie != nil && !errors.Is(ie, schemacatalog.ErrNotFound) {
						t.Fatal(ie)
					}
					if ie == nil {
						wire, _ := json.Marshal(inv)
						maxInventoryBytes = max(maxInventoryBytes, len(wire))
						if inv.Records > 4101 || inv.Algorithm != schemacatalog.InventoryAlgorithm {
							t.Fatal("inventory count/version", inv.Records)
						}
						if !inv.Done && inv.Records == 4096 && !changed {
							if !migrated {
								// Simulate a durable old-version completed prefix at this
								// same cut. It must restart, not authorize that prefix.
								inv.Algorithm = schemacatalog.PartitionAlgorithm + ":inventory-v1"
								inv.Done = true
								wire, _ = json.Marshal(inv)
								hash := sha256.Sum256(wire)
								if _, err = db.Exec(`UPDATE json_schema.inventories SET state=$2,checksum=$3 WHERE namespace=$1`, warehouse, wire, hex.EncodeToString(hash[:])); err != nil {
									t.Fatal(err)
								}
								migrated = true
							} else {
								mutate = true
							}
							if g.Revision != 0 {
								t.Fatal("partial inventory published")
							}
							current, ce := repo.Header(ctx, c)
							if ce != nil || current.Profile.Complete {
								t.Fatal("partial inventory replaced refusal", ce)
							}
						}
						if changed && inv.Done && (inv.Source == original || inv.Records != 4100) {
							t.Fatal("mixed source inventory", inv.Records)
						}
					}
				}
				if mutate {
					del := newQueueWrite(t, a, c, "r-000001", "")
					del.Delete = true
					publishQueue(t, a, newQueueWrite(t, a, c, "r-000000", ` {"n":9,"replacement":true,"items":[{"v":"yes","n":1},{"v":"no","n":-1}]} `), del)
					changed = true
				}
				if e == nil {
					if !changed || !g.Profile.Complete || g.Profile.RecordsSeen != int64(count-1) || g.Profile.Source == original {
						t.Fatal("incomplete/mixed population", g.Profile.RecordsSeen, g.Profile.Reasons)
					}
					fields, fe := repo.Search(ctx, c, schemacatalog.Search{Revision: g.Revision, Limit: 32})
					if fe != nil {
						t.Fatal(fe)
					}
					ids := map[string]string{}
					for _, field := range fields.Fields {
						ids[field.Path] = field.ID
					}
					cut, ce := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
					if ce != nil {
						t.Fatal(ce)
					}
					exec := func(plan lakerecords.QueryPlan, want int64, sum, raw string) {
						t.Helper()
						out, qe := reader.ExecuteInferred(ctx, cut, repo, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 8192})
						if qe != nil || !out.Complete || out.Count != want {
							t.Fatal("exact count", out, qe)
						}
						if sum != "" && (out.Sum == nil || *out.Sum != sum) {
							t.Fatal("exact sum", out.Sum)
						}
						if raw != "" && (len(out.Records) != 1 || out.Records[0].Raw != raw) {
							t.Fatal("raw bytes")
						}
					}
					plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}
					exec(plan, int64(count-1), "", "")
					plan.Mode, plan.SumField = "sum", ids[`$["n"]`]
					exec(plan, int64(count-1), fmt.Sprint(count+7), "")
					plan.Mode, plan.SumField = "count", ""
					plan.Predicates = []lakerecords.QueryPredicate{lakeEq("left", ids[`$["items"][]["v"]`], `"yes"`), lakeEq("left", ids[`$["items"][]["n"]`], `-1`)}
					exec(plan, 0, "", "")
					plan.Mode = "records"
					plan.Predicates = []lakerecords.QueryPredicate{lakeEq("left", ids[`$["tail"]`], `true`)}
					exec(plan, 1, "", tailRaw)
					if ce = reader.ReleaseCut(ctx, cut); ce != nil {
						t.Fatal(ce)
					}
					finished = true
				}
				if err = reader.Close(); err != nil {
					t.Fatal(err)
				}
				if finished {
					break
				}
			}
			if !finished || compatibility && !migrated || maxInventoryBytes > 65536 {
				t.Fatal("population gate unfinished")
			}
			t.Logf("population layout=%s seeded=%d final=%d work_limit=64 cold_turns=%d inventory_max_bytes=%d old_refusal_rebuilt=true old_inventory_rebuilt=%t exact_count_sum_array_raw=true", name, count, count-1, turns+1, maxInventoryBytes, migrated)
		})
	}
}
