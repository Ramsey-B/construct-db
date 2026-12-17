package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Force eight independently captured requests to observe a cold cache before
// any may run validation. Saving once proves their misses did not cause eight
// serialized engine scans; count/source oracles still apply to every result.
type coldValidationRepo struct {
	*schemapg.Repository
	loads, saves atomic.Int32
	ready        chan struct{}
}

func (r *coldValidationRepo) LoadValidation(ctx context.Context, id schemacatalog.ValidationIdentity) (schemacatalog.ExactRelationshipEvidence, bool, error) {
	v, hit, err := r.Repository.LoadValidation(ctx, id)
	n := r.loads.Add(1)
	if n <= 8 {
		if n == 8 {
			close(r.ready)
		}
		select {
		case <-r.ready:
		case <-ctx.Done():
			return v, false, ctx.Err()
		}
	}
	return v, hit, err
}
func (r *coldValidationRepo) SaveValidation(ctx context.Context, id schemacatalog.ValidationIdentity, e schemacatalog.ExactRelationshipEvidence) error {
	r.saves.Add(1)
	return r.Repository.SaveValidation(ctx, id, e)
}

func TestLakeValidationWork(t *testing.T)          { runValidationWork(t, false) }
func TestLakeValidationWorkProjected(t *testing.T) { runValidationWork(t, true) }
func runValidationWork(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		a, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	scopes := []schemacatalog.IdentityScope{{ID: "owners", Tenant: "acceptance-primary", Members: []schemacatalog.IdentityMember{{Collection: "items", Path: []string{"owner"}, Type: "string"}, {Collection: "people", Path: []string{"id"}, Type: "string"}}}}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, automaticScopes: scopes}
	h.open()
	defer h.close()
	gens := map[string]collectionapi.Schema{}
	ids := map[string]string{}
	for _, col := range []string{"items", "people"} {
		path := "owner"
		if col == "people" {
			path = "id"
		}
		after := []collectionapi.After{}
		for i := 0; i < 8; i++ {
			id := fmt.Sprint(i)
			m := h.write("primary", col, id, fmt.Sprintf(`{"%s":"key%d"}`, path, i), false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		gens[col] = h.ready("primary", col, after)
		for _, f := range h.fields("primary", col, gens[col]) {
			if f.Path == `$["`+path+`"]` {
				ids[col] = f.ID
			}
		}
	}
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "items", Generation: gens["items"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "people", Generation: gens["people"].Generation}, Pairs: []schemacatalog.RelationPair{{Left: ids["items"], Right: ids["people"], Type: "string"}}}
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	cold := &coldValidationRepo{Repository: repo, ready: make(chan struct{})}
	ports, err := lakerecords.NewCollectionAPI(a, h.r, cold)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, e := ports.ValidateRelationship(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "items"}, collectionapi.RelationshipValidationRequest{Definition: d})
			if e != nil || !v.Complete || v.Evidence.JoinPairs != "8" || v.LeftSource != gens["items"].Source || v.RightSource != gens["people"].Source {
				t.Errorf("coalesced oracle: %+v %v", v, e)
			}
		}()
	}
	wg.Wait()
	if cold.saves.Load() != 1 {
		t.Fatalf("cold scans = %d, want 1", cold.saves.Load())
	}
	t.Log("eight forced concurrent cold misses: one validation scan/save")
	q := collectionapi.AutomaticQuery{Definition: d, Plan: queryspec.Plan{Collection: "items", Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
	query := func(status int) collectionapi.AutomaticResult {
		t.Helper()
		b := h.expect("primary", "items", "POST", "/queries/automatic", q, "", status)
		var out collectionapi.AutomaticResult
		if status == 200 && (json.Unmarshal(b, &out) != nil || out.Result.Count != 8 || out.Validation.Cache != "hit") {
			t.Fatal("warm query oracle", string(b))
		}
		return out
	}
	query(200) // enroll demand on the serving instance, without scanning again
	mutate := func(raw string) {
		m := h.write("primary", "people", "0", raw, false)
		g := h.ready("primary", "people", []collectionapi.After{{RecordID: "0", OperationID: m.op}})
		q.Definition.Right.Generation = g.Generation
		// No validation/query request while waiting: only the automatic worker
		// can produce this new-source evidence. Metadata polling is read-only.
		deadline := time.Now().Add(16 * time.Second)
		for {
			var found bool
			err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM json_schema.validation_cache WHERE namespace=$1 AND tenant=$2 AND convert_from(identity,'UTF8')::jsonb->'Identity'->>'right_source'=$3)`, warehouse, "acceptance-primary", g.Source).Scan(&found)
			if err != nil {
				t.Fatal(err)
			}
			if found {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("automatic warmup did not populate changed-source evidence")
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	mutate(`{"id":"key0","changed":true}`)
	query(200)
	mutate(`{"id":"key1"}`) // duplicate target must never become permission
	query(409)
	mutate(`{"id":"key0"}`)
	query(200)
	h.close()
	h.open() // durable evidence survives losing the process-local warm working set
	query(200)
	t.Log("automatic mutation/duplicate/restoration prewarming and restart oracles passed")
}
