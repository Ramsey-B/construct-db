package readcapacity

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

// Diagnostic for the retained 16x seed whose original ownership approval failed.
// No record writes, worker resets, ingestion bypass or benchmark-result reuse.
// This verifies recovery and exact answers, not a fresh capacity measurement.
func TestRetainedSeedApprovalRecovery(t *testing.T) {
	if os.Getenv("READ_CAPACITY_APPROVAL_RECOVERY") != "1" {
		t.Skip("requires the retained 16x seed with a draft ownership declaration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c := client{base: "http://127.0.0.1:19093", ctx: ctx, growth: true}
	var relation schemacatalog.DeclaredRelation
	if err := c.call("GET", "relationships/ownership", nil, "", &relation); err != nil {
		t.Fatal(err)
	}
	if relation.State != "draft" {
		t.Fatal("expected the retained failed draft, not a previously approved relation")
	}
	d := growthFixture(16)
	// Catalog generations may have been superseded since the failed run. This
	// explicit client refresh updates only generation numbers, after checking
	// the original key IDs. It is not hidden approval retry or a benchmark pass.
	if os.Getenv("READ_CAPACITY_APPROVAL_REFRESH") == "1" {
		left, lf, err := c.schema("items", nil, len(d["items"]))
		if err != nil {
			t.Fatal(err)
		}
		right, rf, err := c.schema("owners", nil, len(d["owners"]))
		if err != nil {
			t.Fatal(err)
		}
		want := []schemacatalog.RelationPair{
			{Left: lf[`$["links"][]["principal"]`], Right: rf[`$["id"]`], Type: "string"},
			{Left: lf[`$["links"][]["realm"]`], Right: rf[`$["realm"]`], Type: "string"},
		}
		if relation.Definition.KeyMode != schemacatalog.ElementTupleV1 || !reflect.DeepEqual(relation.Definition.Pairs, want) {
			t.Fatal("retained declaration differs from the seed fixture")
		}
		definition := relation.Definition
		t.Logf("explicit schema refresh generations=%d/%d -> %d/%d", definition.Left.Generation, definition.Right.Generation, left.Generation, right.Generation)
		definition.Left.Generation, definition.Right.Generation = left.Generation, right.Generation
		if err := c.call("PUT", "relationships/ownership", schemacatalog.RelationWrite{ExpectedRevision: relation.Revision, Definition: definition}, "", &relation); err != nil {
			t.Fatal(err)
		}
	}
	before := relation.Definition
	if err := c.call("POST", "relationships/ownership/approve", schemacatalog.RevisionRequest{ExpectedRevision: relation.Revision}, "", &relation); err != nil {
		t.Fatal(err)
	}
	if relation.State != "approved" || !reflect.DeepEqual(relation.Definition, before) {
		t.Fatal("approval did not preserve the failed declaration")
	}
	t.Logf("unchanged ownership approved left_generation=%d right_generation=%d", before.Left.Generation, before.Right.Generation)
	relations := []collectionapi.RelationshipVersion{{ID: "ownership", Revision: relation.Revision}}
	oschema, ofields, err := c.schema("owners", nil, len(d["owners"]))
	if err != nil {
		t.Fatal(err)
	}
	gschema, gfields, err := c.schema("groups", nil, len(d["groups"]))
	if err != nil {
		t.Fatal(err)
	}
	definition := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: "owners", Generation: oschema.Generation},
		Right: schemacatalog.RelationEndpoint{Collection: "groups", Generation: gschema.Generation},
		Pairs: []schemacatalog.RelationPair{{Left: ofields[`$["team"]`], Right: gfields[`$["code"]`], Type: "string"}},
	}
	if err = c.call("PUT", "relationships/membership", schemacatalog.RelationWrite{Definition: definition}, "", &relation); err != nil {
		t.Fatal(err)
	}
	if err = c.call("POST", "relationships/membership/approve", schemacatalog.RevisionRequest{ExpectedRevision: relation.Revision}, "", &relation); err != nil {
		t.Fatal(err)
	}
	relations = append(relations, collectionapi.RelationshipVersion{ID: "membership", Revision: relation.Revision})
	cut, err := c.capture(d, nil, relations)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.call("POST", "collections/items/queries/snapshots/close", map[string]any{"token": cut.Token}, "", nil); err != nil {
			t.Error("close diagnostic snapshot", err)
		}
	}()
	for reader := 0; reader < 2; reader++ {
		client := client{base: fmt.Sprintf("http://127.0.0.1:%d", 19094+reader), ctx: ctx}
		for _, mode := range []string{"sum", "records"} {
			q := cut.Q
			q.Plan.Mode = mode
			if mode == "records" {
				q.Plan.SumField = ""
				q.Plan.Predicates = append(q.Plan.Predicates[:len(q.Plan.Predicates):len(q.Plan.Predicates)], *cut.RecordPredicate)
			}
			var answer collectionapi.Result
			started := time.Now()
			if err = client.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": cut.Token, "query": q}, "", &answer); err != nil {
				t.Fatal(err)
			}
			if err = check(answer, cut, mode); err != nil {
				t.Fatal(err)
			}
			t.Logf("reader=%d mode=%s count=%d exact=true elapsed_ms=%d", reader+1, mode, answer.Count, time.Since(started).Milliseconds())
		}
	}
}
