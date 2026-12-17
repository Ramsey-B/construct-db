package lakecontract

import (
	"context"
	"fmt"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLakeValidationCacheBounds(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	db := queueControl(t)
	ns := fmt.Sprintf("validation-cache-%d", time.Now().UnixNano())
	r, _ := schemapg.New(db, ns)
	if e := r.Init(ctx); e != nil {
		t.Fatal(e)
	}
	pop := schemacatalog.ExactKeyPopulation{Records: 8, KeyedRecords: 8, DistinctKeys: 8, MaxMultiplicity: 1, MatchedRecords: 8}
	evidence := schemacatalog.ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: pop, Right: pop, MatchedDistinctKeys: 8, JoinPairs: "8", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 1}
	id := schemacatalog.ValidationIdentity{Tenant: "t", LeftCollection: "a", RightCollection: "b", LeftSource: "l", RightSource: "r", Bindings: []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"key"}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}}}}
	var wg sync.WaitGroup
	errs := make(chan error, 600)
	for worker := 0; worker < 6; worker++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				v := id
				v.LeftSource = fmt.Sprintf("source-%d-%d", w, i)
				errs <- r.SaveValidation(ctx, v, evidence)
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	var n int
	if e := db.QueryRow(`SELECT count(*) FROM json_schema.validation_cache WHERE namespace=$1`, ns).Scan(&n); e != nil || n > 256 || n < 1 {
		t.Fatal(n, e)
	}
	if e := r.SaveValidation(ctx, id, evidence); e != nil {
		t.Fatal(e)
	}
	oversize := id
	oversize.LeftSource = strings.Repeat("x", 61000)
	if e := r.SaveValidation(ctx, oversize, evidence); e != nil {
		t.Fatal("cache capacity narrowed semantics", e)
	}
	if _, hit, e := r.LoadValidation(ctx, oversize); e != nil || hit {
		t.Fatal("oversize cache should bypass", hit, e)
	}
	if e, hit, err := r.LoadValidation(ctx, id); err != nil || !hit || e.JoinPairs != "8" {
		t.Fatal(e, hit, err)
	}
	other, _ := schemapg.New(db, ns+"-other")
	if _, hit, e := other.LoadValidation(ctx, id); e != nil || hit {
		t.Fatal("namespace leakage", hit, e)
	}
	for _, change := range []func(*schemacatalog.ValidationIdentity){func(v *schemacatalog.ValidationIdentity) { v.Tenant = "other" }, func(v *schemacatalog.ValidationIdentity) { v.RightSource = "new" }, func(v *schemacatalog.ValidationIdentity) { v.LeftCollection = "other" }, func(v *schemacatalog.ValidationIdentity) {
		v.Bindings = []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"other"}, Type: "string"}, Right: v.Bindings[0].Right}}
	}} {
		v := id
		change(&v)
		if _, hit, e := r.LoadValidation(ctx, v); e != nil || hit {
			t.Fatal("identity alias", hit, e)
		}
	}
	// Failed meaning CAS must not leave a new pair fence behind.
	d := schemacatalog.DeclaredRelation{ID: "decl", State: "draft", Actor: "fixture", Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "a", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "b", Generation: 1}, Pairs: []schemacatalog.RelationPair{{Left: "x", Right: "y", Type: "string"}}}}
	if _, e := r.SaveRelation(ctx, "t", 0, d); e != nil {
		t.Fatal(e)
	}
	d.Definition.Right.Collection = "never_committed"
	if _, e := r.SaveRelation(ctx, "t", 99, d); e != schemacatalog.ErrConflict {
		t.Fatal(e)
	}
	if yes, e := r.HasDeclaration(ctx, "t", "a", "never_committed"); e != nil || yes {
		t.Fatal("failed CAS fenced a pair", yes, e)
	}
	if _, e := r.SaveRelation(ctx, "t", 1, d); e != nil {
		t.Fatal(e)
	}
	for _, pair := range [][2]string{{"a", "b"}, {"b", "a"}, {"a", "never_committed"}} {
		if yes, e := r.HasDeclaration(ctx, "t", pair[0], pair[1]); e != nil || !yes {
			t.Fatal("lost historical fence", pair, yes, e)
		}
	}
	if yes, e := r.HasDeclaration(ctx, "other", "a", "b"); e != nil || yes {
		t.Fatal("tenant fence leak", yes, e)
	}
	t.Logf("600 concurrent cache versions occupy %d/256 slots; source/binding/scope isolation and atomic historical declaration fences pass", n)
}
