package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeRelationshipValidation(t *testing.T) {
	runRelationshipValidation(t, false)
}
func TestLakeRelationshipValidationProjected(t *testing.T) {
	runRelationshipValidation(t, true)
}
func runRelationshipValidation(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var e error
		store, e = store.WithScalarProjections(16)
		if e != nil {
			t.Fatal(e)
		}
		a, e = lakerecords.NewAdmission(db, store, warehouse)
		if e != nil {
			t.Fatal(e)
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	gens := map[string]collectionapi.Schema{}
	fields := map[string]map[string]string{}
	put := func(col, id, raw string, del bool) {
		t.Helper()
		m := h.write("primary", col, id, raw, del)
		gens[col] = h.ready("primary", col, []collectionapi.After{{RecordID: id, OperationID: m.op}})
	}
	for _, col := range []string{"alpha", "omega"} {
		after := []collectionapi.After{}
		for i := 0; i < 8; i++ {
			id := fmt.Sprintf("r%d", i)
			m := h.write("primary", col, id, fmt.Sprintf(`{"key":"v%d","account":"A","tags":["v%d"]}`, i, i), false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		for id, raw := range map[string]string{"dup": `{"key":"v0","account":"B"}`, "null": `{"key":null,"account":"A"}`, "missing": `{"account":"A"}`} {
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		gens[col] = h.ready("primary", col, after)
		fields[col] = map[string]string{}
		for _, f := range h.fields("primary", col, gens[col]) {
			fields[col][f.Path] = f.ID
		}
	}
	put("alpha", "dup2", `{"key":"v0","account":"A"}`, false)
	put("alpha", "unmatched", `{"key":"v9","account":"A"}`, false)
	put("omega", "unmatched", `{"key":"v8","account":"A"}`, false)
	// Retrieve the candidate from automatic evidence, without a declaration.
	b := h.expect("primary", "alpha", "POST", "/fields/"+fields["alpha"][`$["key"]`]+"/relationships/search", schemacatalog.RelationshipSearch{Generation: gens["alpha"].Generation, Limit: 32}, "", 200)
	var proposals schemacatalog.RelationshipPage
	if json.Unmarshal(b, &proposals) != nil {
		t.Fatal(string(b))
	}
	var pair schemacatalog.RelationPair
	for _, c := range proposals.Candidates {
		if c.Right.Collection == "omega" && c.Right.FieldID == fields["omega"][`$["key"]`] {
			pair = schemacatalog.RelationPair{Left: c.Left.FieldID, Right: c.Right.FieldID, Type: "string"}
		}
	}
	if pair.Left == "" {
		t.Fatal("automatic discovery lost scalar pair", string(b))
	}
	request := func() collectionapi.RelationshipValidationRequest {
		return collectionapi.RelationshipValidationRequest{Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "alpha", Generation: gens["alpha"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "omega", Generation: gens["omega"].Generation}, Pairs: []schemacatalog.RelationPair{pair}}}
	}
	validate := func(in collectionapi.RelationshipValidationRequest, status int) collectionapi.RelationshipValidation {
		t.Helper()
		b := h.expect("primary", "alpha", "POST", "/relationships/validate", in, "", status)
		var out collectionapi.RelationshipValidation
		if status == 200 && (json.Unmarshal(b, &out) != nil || !out.Complete || out.LeftSource != gens["alpha"].Source || out.RightSource != gens["omega"].Source || out.Assessment.Executable || out.Assessment.SemanticStatus != "scope_and_meaning_unverified") {
			t.Fatal(string(b))
		}
		return out
	}
	want := schemacatalog.ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: schemacatalog.ExactKeyPopulation{Records: 13, KeyedRecords: 11, DistinctKeys: 9, DuplicateKeys: 1, MaxMultiplicity: 3, MatchedRecords: 10}, Right: schemacatalog.ExactKeyPopulation{Records: 12, KeyedRecords: 10, DistinctKeys: 9, DuplicateKeys: 1, MaxMultiplicity: 2, MatchedRecords: 9}, MatchedDistinctKeys: 8, JoinPairs: "13", MaxMatchesPerLeft: 2, MaxMatchesPerRight: 3}
	want.MaxKeyJoinPairs = "6"                                                                                                // v0 occurs three times on the left, twice on the right.
	want.KnownNoise = &schemacatalog.RelationshipNoiseCounts{Version: schemacatalog.RelationshipNoiseVersion, JoinPairs: "0"} // v0..v9 contain no known placeholders.
	check := func() {
		t.Helper()
		out := validate(request(), 200)
		if !reflect.DeepEqual(out.Evidence, want) || out.Assessment.LeftToRight || out.Assessment.RightToLeft {
			t.Fatal("independent key-count oracle", out, want)
		}
	}
	check()
	h.close()
	h.open()
	check()
	// Account tuple separates collisions without ambiguous string concatenation.
	compound := request()
	compound.Definition.Pairs = append(compound.Definition.Pairs, schemacatalog.RelationPair{Left: fields["alpha"][`$["account"]`], Right: fields["omega"][`$["account"]`], Type: "string"})
	out := validate(compound, 200)
	if out.Evidence.JoinPairs != "10" || out.Evidence.MatchedDistinctKeys != 9 || out.Evidence.Right.DuplicateKeys != 0 {
		t.Fatal("compound account isolation", out)
	}
	// A literal registered transform is measured by identical executable semantics.
	transformed := request()
	transformed.Definition.Pairs[0].Left = ""
	transformed.Definition.Pairs[0].Right = ""
	tr := func(field string) *schemacatalog.KeyTransform {
		return &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{field}, Separator: ":", Prefix: "literal'--:"}
	}
	transformed.Definition.Pairs[0].LeftTransform = tr(pair.Left)
	transformed.Definition.Pairs[0].RightTransform = tr(pair.Right)
	transformedWant := want
	transformedWant.KnownNoise = nil // Constructed-key noise classification is deliberately unsupported.
	if out := validate(transformed, 200); !reflect.DeepEqual(out.Evidence, transformedWant) {
		t.Fatal("constructed-key evidence diverged", out)
	}
	array := request()
	array.Definition.Pairs[0].Left = fields["alpha"][`$["tags"][]`]
	validate(array, 422)
	h.expect("other", "alpha", "POST", "/relationships/validate", request(), "", 404)
	old := request()
	put("omega", "dup", "", true)
	validate(old, 409)
	put("omega", "unmatched", "", true)
	if validate(request(), 200).Assessment.LeftToRight {
		t.Fatal("unmatched source accepted")
	}
	put("alpha", "unmatched", "", true)
	out = validate(request(), 200)
	if !out.Assessment.LeftToRight || out.Assessment.RightToLeft || out.Evidence.JoinPairs != "10" || out.Evidence.Left.MatchedRecords != 10 {
		t.Fatal("clean many-to-one structural policy", out)
	}
	// Match discovery's source+generation identity. A different input revision
	// deliberately supersedes a candidate, including its trusted semantic hint.
	inputRevision := fmt.Sprintf("%s:%d|%s:%d", gens["alpha"].Source, gens["alpha"].Generation, gens["omega"].Source, gens["omega"].Generation)
	candidate, err := h.ports.ScheduleAutomaticRelationship(context.Background(), "acceptance-primary", inputRevision, schemacatalog.AutomaticRelationshipEvidence{
		Kind: schemacatalog.AutomaticDirect, SemanticStatus: "compatible", Definition: request().Definition,
	})
	if err != nil {
		t.Fatal(err)
	}
	handlers, err := lakerecords.AutomaticRelationshipHandlers(h.ports, h.repo)
	if err != nil {
		t.Fatal(err)
	}
	runner := backgroundwork.Runner{
		Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10},
		Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: time.Second,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: time.Second, MaxBackoff: time.Minute,
	}
	verified := false
	for step := 0; step < 64; step++ {
		if err = runner.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		authorized, e := h.repo.GetRelations(context.Background(), "acceptance-primary", []string{candidate.ID})
		// Candidates are intentionally invisible to executable-relation lookup
		// until their validation job completes; another group may run first.
		if errors.Is(e, schemacatalog.ErrNotFound) {
			continue
		}
		if e != nil {
			t.Fatal(e)
		}
		if len(authorized) == 1 && authorized[0].State == schemacatalog.AutomaticVerifiedState {
			verified = true
			break
		}
	}
	if !verified {
		t.Fatal("exact candidate was not system verified within 64 bounded worker steps")
	}
	put("omega", "r0", `{"key":123,"account":"A"}`, false)
	validate(request(), 422)
	put("omega", "r0", `{"key":"v0","account":"A"}`, false)
	if !validate(request(), 200).Assessment.LeftToRight {
		t.Fatal("replacement did not restore evidence")
	}
	put("alpha", "dup2", `{"key":"bad:value","account":"A"}`, false)
	transformed.Definition.Left.Generation = gens["alpha"].Generation
	transformed.Definition.Right.Generation = gens["omega"].Generation
	validate(transformed, 422)
	t.Logf("exact discovered relationship validation: scalar/compound/constructed counts, NULL/missing, duplicate fanout, scope collisions, stale generations, drift, invalid transforms, replace/delete and restart; warehouse=%s", warehouse)
}
