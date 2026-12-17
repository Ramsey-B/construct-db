package fileplane

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

// Frozen before either scripted or hosted results. This is an untuned challenge
// baseline authored in this repository, not an independently collected holdout.
//
//go:embed testdata/discovery_pressure_v1.json
var pressureFixtureBytes []byte

const pressureFixtureDigest = "de4a7fd6a6dcd8feea65bc0c7a368e6291b8d80f4a146b5315b8f67fcc8835a0"

type pressureRecord struct {
	Collection string          `json:"collection"`
	ID         string          `json:"id"`
	Body       json.RawMessage `json:"body"`
}
type pressureRelationship struct {
	ID          string `json:"id"`
	Left        string `json:"left"`
	Right       string `json:"right"`
	LeftPath    string `json:"left_path"`
	RightPath   string `json:"right_path"`
	Description string `json:"description"`
}
type pressureCase struct {
	ID         string   `json:"id"`
	Question   string   `json:"question"`
	Hints      []string `json:"hints"` // scripted baseline only, never sent to hosted provider
	Relation   string   `json:"relation"`
	Result     string   `json:"result"`
	Predicates []struct {
		Path  string `json:"path"`
		Value string `json:"value"`
	} `json:"predicates"`
	Count  *int64                `json:"count"`
	IDs    []string              `json:"ids"`
	Refuse bool                  `json:"refuse"`
	Extra  *pressureRelationship `json:"extra_relationship"`
}
type pressureFixture struct {
	Version       string                 `json:"version"`
	Rungs         []int                  `json:"rungs"`
	Records       []pressureRecord       `json:"records"`
	Relationships []pressureRelationship `json:"relationships"`
	Cases         []pressureCase         `json:"cases"`
}

func loadPressureFixture(t *testing.T) pressureFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(pressureFixtureBytes)) != pressureFixtureDigest {
		t.Fatal("frozen challenge changed: version a new suite instead")
	}
	var f pressureFixture
	if err := json.Unmarshal(pressureFixtureBytes, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// Infer field identifiers from the static fixture, independently of retrieval.
// Questions, predicate paths, output IDs/counts and raw bytes are fixed oracles.
func pressureFields(t *testing.T, f pressureFixture) map[string]map[string]string {
	t.Helper()
	profiles := map[string]*jsonprofile.Profiler{}
	for _, rec := range f.Records {
		if profiles[rec.Collection] == nil {
			p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: rec.Collection}, Slice: "oracle", Snapshot: "frozen"}, catalogLimits())
			if err != nil {
				t.Fatal(err)
			}
			profiles[rec.Collection] = p
		}
		if err := profiles[rec.Collection].Observe(rec.Body); err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]map[string]string{}
	for col, p := range profiles {
		out[col] = map[string]string{}
		for _, field := range p.Summary().Fields {
			out[col][field.Path] = field.ID
		}
	}
	return out
}

func pressureRelation(t *testing.T, fields map[string]map[string]string, r pressureRelationship) CollectionRelation {
	t.Helper()
	left, right := fields[r.Left][r.LeftPath], fields[r.Right][r.RightPath]
	if left == "" || right == "" {
		t.Fatal("bad frozen relationship", r.ID)
	}
	return CollectionRelation{ID: r.ID, Left: r.Left, Right: r.Right, LeftField: left, RightField: right, Description: r.Description}
}

func pressureGolden(t *testing.T, fields map[string]map[string]string, relations []CollectionRelation, tc pressureCase) CollectionQueryProposal {
	t.Helper()
	if tc.Refuse {
		return CollectionQueryProposal{Status: "abstained"}
	}
	var left string
	for _, r := range relations {
		if r.ID == tc.Relation {
			left = r.Left
		}
	}
	if left == "" {
		t.Fatal("bad frozen relation id", tc.ID)
	}
	q := CollectionQueryProposal{Status: "ready", Relation: tc.Relation, Result: tc.Result}
	for _, pred := range tc.Predicates {
		id := fields[left][pred.Path]
		if id == "" {
			t.Fatal("bad frozen path", tc.ID, pred.Path)
		}
		q.Predicates = append(q.Predicates, CollectionPredicate{Field: id, Value: pred.Value})
	}
	return q
}

func pressurePlansEqual(a, b CollectionQueryProposal) bool {
	normalize := func(q CollectionQueryProposal) CollectionQueryProposal {
		q.Predicates = append([]CollectionPredicate(nil), q.Predicates...)
		sort.Slice(q.Predicates, func(i, j int) bool { return q.Predicates[i].Field < q.Predicates[j].Field })
		return q
	}
	return reflect.DeepEqual(normalize(a), normalize(b))
}

var errPressureCallBudget = errors.New("pressure suite hosted call budget exhausted")

// Refusing a supported question never earns a pass. An invalid proposal or
// infrastructure error is not an appropriate semantic refusal either.
func pressureOutcome(refuse, planned, planMatch, resultMatch bool, err error) string {
	if errors.Is(err, errPressureCallBudget) {
		return "not_run_budget"
	}
	if err != nil && !errors.Is(err, ErrDiscoveryAmbiguous) && !errors.Is(err, ErrDiscoveryBudget) && !errors.Is(err, ErrCatalogSearchBroad) {
		return "error"
	}
	if err != nil || !planned {
		if refuse {
			return "correct_refusal"
		}
		return "supported_question_refused"
	}
	if refuse || !planMatch {
		return "incorrect_accepted_plan"
	}
	if !resultMatch {
		return "incorrect_result"
	}
	return "correct_answer"
}

func pressureResultMatches(tc pressureCase, relation CollectionRelation, out CollectionQueryResult, raw map[string]string) bool {
	col := relation.Left
	if tc.Result == "right_count" || tc.Result == "right_records" {
		col = relation.Right
	}
	if !out.Complete || out.Collection != col {
		return false
	}
	if tc.Count != nil {
		return out.Count != nil && *out.Count == *tc.Count && len(out.Records) == 0
	}
	if out.Count != nil || len(out.Records) != len(tc.IDs) {
		return false
	}
	var ids []string
	for _, rec := range out.Records {
		body, ok := raw[col+"/"+rec.ID]
		if !ok || rec.Body != body {
			return false
		}
		ids = append(ids, rec.ID)
	}
	want := append([]string(nil), tc.IDs...)
	sort.Strings(ids)
	sort.Strings(want)
	return reflect.DeepEqual(ids, want)
}

func TestDiscoveryPressureFixtureAndScoring(t *testing.T) {
	f := loadPressureFixture(t)
	if f.Version != "discovery-pressure-v1" || len(f.Cases) != 8 || !reflect.DeepEqual(f.Rungs, []int{0, 32, 128}) {
		t.Fatal("suite shape")
	}
	fields := pressureFields(t, f)
	var relations []CollectionRelation
	for _, r := range f.Relationships {
		relations = append(relations, pressureRelation(t, fields, r))
	}
	seen := map[string]bool{}
	for _, tc := range f.Cases {
		if seen[tc.ID] || tc.Question == "" {
			t.Fatal("bad case", tc.ID)
		}
		seen[tc.ID] = true
		_ = pressureGolden(t, fields, relations, tc)
		if tc.Extra != nil {
			_ = pressureRelation(t, fields, *tc.Extra)
		}
	}
	for _, tc := range []struct {
		refuse, planned, planMatch, resultMatch bool
		err                                     error
		want                                    string
	}{
		{false, true, true, true, nil, "correct_answer"},
		{true, false, false, false, nil, "correct_refusal"},
		{false, false, false, false, nil, "supported_question_refused"},
		{true, true, true, true, nil, "incorrect_accepted_plan"},
		{false, true, false, true, nil, "incorrect_accepted_plan"},
		{false, true, true, false, nil, "incorrect_result"},
		{true, false, false, false, ErrDiscoveryAmbiguous, "correct_refusal"},
		{false, false, false, false, ErrDiscoveryAmbiguous, "supported_question_refused"},
		{true, false, false, false, ErrRelational, "error"},
		{true, false, false, false, errPressureCallBudget, "not_run_budget"},
	} {
		if got := pressureOutcome(tc.refuse, tc.planned, tc.planMatch, tc.resultMatch, tc.err); got != tc.want {
			t.Fatal(got, tc.want)
		}
	}
	// Correct IDs with invented/reformatted bodies, duplicated IDs, or wrong
	// collection cannot earn a result pass.
	tc := f.Cases[1]
	r := relations[0]
	raw := map[string]string{"c102/k1": " {\"id\":\"k1\"}\n"}
	out := CollectionQueryResult{Collection: "c102", Complete: true, Records: []CollectionQueryRecord{{ID: "k1", Body: raw["c102/k1"]}}}
	if !pressureResultMatches(tc, r, out, raw) {
		t.Fatal("correct raw result refused")
	}
	out.Records[0].Body = `{"id":"k1"}`
	if pressureResultMatches(tc, r, out, raw) {
		t.Fatal("raw bytes not checked")
	}
}
