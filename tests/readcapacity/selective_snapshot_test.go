package readcapacity

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Finite correctness diagnostic, not a growth benchmark. Capture once before
// derivation drains, then keep querying that SAME cut while CRUD advances heads.
func TestSelectiveSnapshotStages(t *testing.T) {
	if os.Getenv("SELECTIVE_SNAPSHOT_TEST") != "1" {
		t.Skip("explicit disposable local HTTP fixture")
	}
	path := os.Getenv("SELECTIVE_SNAPSHOT_REPORT")
	if path == "" {
		t.Fatal("report path required")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("report already exists or unavailable", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	writer := client{base: "http://127.0.0.1:19093", ctx: ctx, growth: true}
	data := fixture()
	after := map[string][]collectionapi.After{}
	if os.Getenv("SELECTIVE_SNAPSHOT_RESTORE") == "1" {
		for _, op := range []struct{ col, id, raw string }{
			{"items", "i000", item(0, 1)}, {"items", "new0", ""}, {"items", "i240", item(240, 241)},
			{"owners", "o00", `{"id":"u0","realm":"r0","team":"g0"}`}, {"groups", "g0", `{"code":"g0","active":true}`},
		} {
			ref, e := writer.write(op.col, op.id, op.raw)
			if e != nil {
				t.Fatal(e)
			}
			after[op.col] = append(after[op.col], ref)
		}
	} else {
		for _, col := range []string{"items", "owners", "groups"} {
			ids := make([]string, 0, len(data[col]))
			for id := range data[col] {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			for _, id := range ids {
				ref, err := writer.write(col, id, data[col][id])
				if err != nil {
					t.Fatal(err)
				}
				after[col] = append(after[col], ref)
				if len(after[col]) == 64 {
					deadline := time.Now().Add(30 * time.Second)
					for {
						var s collectionapi.Schema
						err = writer.call("POST", "collections/"+col+"/schema", map[string]any{"after": after[col]}, "", &s)
						if err == nil && s.Complete && s.State == "ready" {
							break
						}
						if time.Now().After(deadline) {
							t.Fatal("seed visibility", err)
						}
						time.Sleep(250 * time.Millisecond)
					}
					after[col] = after[col][len(after[col])-1:]
				}
			}
			after[col] = after[col][len(after[col])-1:]
		}
	}
	if os.Getenv("SELECTIVE_SNAPSHOT_READY") == "1" {
		for _, col := range []string{"items", "owners", "groups"} {
			if _, _, e := writer.schema(col, after[col], len(data[col])); e != nil {
				t.Fatal(e)
			}
		}
		deadline := time.Now().Add(30 * time.Second)
		for {
			b := observeBacklog(ctx, time.Now())
			if b.empty() {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("pre-capture drain", b)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	var relations []collectionapi.RelationshipVersion
	if os.Getenv("SELECTIVE_SNAPSHOT_RESTORE") == "1" {
		for _, id := range []string{"ownership", "membership"} {
			var r schemacatalog.DeclaredRelation
			if err := writer.call("GET", "relationships/"+id, nil, "", &r); err != nil {
				t.Fatal(err)
			}
			relations = append(relations, collectionapi.RelationshipVersion{ID: id, Revision: r.Revision})
		}
	}
	held, err := writer.capture(data, after, relations)
	if err != nil {
		t.Fatal(err)
	}
	type observation struct {
		Stage         string
		Reader, Count int
		Error         string          `json:",omitempty"`
		Witness       *failureWitness `json:",omitempty"`
	}
	report := struct {
		Tenant       string
		Observations []observation
	}{Tenant: os.Getenv("CAPACITY_TENANT")}
	save := func() {
		b, _ := json.MarshalIndent(report, "", "  ")
		if err := os.WriteFile(path, append(b, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
	defer save()
	wrong := false
	query := func(stage string) {
		t.Helper()
		for _, port := range []int{19093, 19094, 19095} {
			c := client{base: fmt.Sprintf("http://127.0.0.1:%d", port), ctx: ctx}
			q := held.Q
			q.Plan.Mode = "records"
			q.Plan.SumField = ""
			q.Plan.Predicates = append(append([]queryspec.Predicate(nil), q.Plan.Predicates...), *held.RecordPredicate)
			var answer collectionapi.Result
			err := c.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": held.Token, "query": q}, "", &answer)
			o := observation{Stage: stage, Reader: port, Count: int(answer.Count)}
			if err == nil {
				err = check(answer, held, "records")
			}
			if len(report.Observations) == 0 {
				o.Witness = retainFailureWitness(ctx, held, q, answer)
			}
			if err != nil {
				o.Error = err.Error()
				o.Witness = retainFailureWitness(ctx, held, q, answer)
				wrong = true
			}
			report.Observations = append(report.Observations, o)
			save()
			t.Logf("stage=%s reader=%d count=%d error=%v", stage, port, answer.Count, err)
		}
	}
	cold := os.Getenv("SELECTIVE_SNAPSHOT_COLD") == "1"
	if !cold {
		query("captured_before_drain")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		b := observeBacklog(ctx, time.Now())
		if b.empty() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("diagnostic drain", b)
		}
		time.Sleep(250 * time.Millisecond)
	}
	if cold {
		for _, port := range []int{19094, 19095} {
			c := client{base: fmt.Sprintf("http://127.0.0.1:%d", port), ctx: ctx}
			var answer collectionapi.Result
			if err := c.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": held.Token, "query": held.Q}, "", &answer); err != nil {
				t.Fatal(err)
			}
			if err := check(answer, held, "sum"); err != nil {
				t.Fatal(err)
			}
		}
		q := held.Q
		q.Plan.Mode, q.Plan.SumField = "records", ""
		q.Plan.Predicates = append(append([]queryspec.Predicate(nil), q.Plan.Predicates...), *held.RecordPredicate)
		report.Observations = append(report.Observations, observation{Stage: "captured_not_executed", Witness: retainFailureWitness(ctx, held, q, collectionapi.Result{})})
		save()
	} else {
		query("same_cut_after_drain")
	}
	ops := []struct{ col, id, raw string }{
		{"items", "i000", item(0, 1000)}, {"items", "new0", item(256, 2000)}, {"items", "i240", ""},
		{"owners", "o00", `{"id":"u0","realm":"r0","team":"g1"}`}, {"groups", "g0", `{"code":"g0","active":false}`},
	}
	if os.Getenv("SELECTIVE_SNAPSHOT_STABLE") == "1" {
		ops = nil // Isolate completed join-index coverage without advancing heads.
	}
	if os.Getenv("SELECTIVE_SNAPSHOT_CONCURRENT") == "1" {
		results := make(chan observation, 128)
		var readers sync.WaitGroup
		for lane := 0; lane < 4; lane++ {
			readers.Add(1)
			go func(lane int) {
				defer readers.Done()
				port := 19094 + lane/2
				c := client{base: fmt.Sprintf("http://127.0.0.1:%d", port), ctx: ctx}
				for turn := 0; turn < 24; turn++ {
					q := held.Q
					mode := "sum"
					if (turn+lane)%2 == 1 {
						mode = "records"
						q.Plan.Mode = mode
						q.Plan.SumField = ""
						q.Plan.Predicates = append(append([]queryspec.Predicate(nil), q.Plan.Predicates...), *held.RecordPredicate)
					}
					var answer collectionapi.Result
					e := c.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": held.Token, "query": q}, "", &answer)
					o := observation{Stage: "concurrent_" + mode, Reader: port, Count: int(answer.Count)}
					if e == nil {
						e = check(answer, held, mode)
					}
					if e != nil {
						o.Error = e.Error()
						o.Witness = retainFailureWitness(ctx, held, q, answer)
					}
					results <- o
				}
			}(lane)
		}
		for _, op := range ops {
			if _, err := writer.write(op.col, op.id, op.raw); err != nil {
				t.Fatal(err)
			}
		}
		go func() { readers.Wait(); close(results) }()
		for o := range results {
			report.Observations = append(report.Observations, o)
			save()
			if o.Error != "" {
				wrong = true
				t.Logf("stage=%s reader=%d count=%d error=%s", o.Stage, o.Reader, o.Count, o.Error)
			}
		}
	} else {
		for i, op := range ops {
			if _, err := writer.write(op.col, op.id, op.raw); err != nil {
				t.Fatal(err)
			}
			query(fmt.Sprintf("after_mutation_%d", i))
		}
	}
	query("final_retained")
	// Leave a failed snapshot under its normal five-minute retention for the
	// immediate same-cut path diagnostic; never extend or bypass production TTL.
	if wrong {
		t.Fatal("retained selective result differs; physical witness saved")
	}
	if err := writer.call("POST", "collections/items/queries/snapshots/close", map[string]string{"token": held.Token}, "", nil); err != nil {
		t.Fatal(err)
	}
}
