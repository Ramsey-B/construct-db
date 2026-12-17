package planner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

type integrationPack struct {
	Version       string            `json:"version"`
	ID            string            `json:"id"`
	Split         string            `json:"split"`
	SourceURLs    []string          `json:"source_urls"`
	ReferenceDate string            `json:"reference_date"`
	Description   string            `json:"description"`
	Records       []json.RawMessage `json:"records"`
	Cases         []struct {
		ID         string `json:"id"`
		Family     string `json:"family"`
		Tier       int    `json:"tier"`
		Question   string `json:"question"`
		Expected   *Query `json:"expected,omitempty"`
		Count      *int64 `json:"count,omitempty"`
		Abstention string `json:"abstention,omitempty"`
	} `json:"cases"`
}

func decodeIntegrationPack(raw []byte) (integrationPack, error) {
	var p integrationPack
	if len(raw) > 1024*1024 {
		return p, fmt.Errorf("fixture exceeds 1 MiB")
	}
	if _, err := records.CanonicalJSON(raw); err != nil {
		return p, fmt.Errorf("invalid fixture JSON")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return p, fmt.Errorf("invalid fixture contract")
	}
	if p.Version != "integration-pack-v1" || p.ID == "" || (p.Split != "development" && p.Split != "holdout") || len(p.Records) == 0 || len(p.Records) > 100 || len(p.Cases) == 0 || len(p.Cases) > 100 || len(p.SourceURLs) == 0 || p.ReferenceDate == "" {
		return p, fmt.Errorf("incomplete fixture metadata")
	}
	seen := map[string]bool{}
	for _, c := range p.Cases {
		if c.ID == "" || seen[c.ID] || c.Family == "" || c.Tier < 1 || c.Tier > 5 || strings.TrimSpace(c.Question) == "" || len(c.Question) > 2048 {
			return p, fmt.Errorf("invalid or duplicate fixture case")
		}
		seen[c.ID] = true
		if c.Expected != nil {
			if c.Count == nil || *c.Count < 0 || c.Abstention != "" || c.Expected.Records || c.Expected.Aggregate == nil || (c.Expected.Aggregate.Op != "record_count" && c.Expected.Aggregate.Op != "element_count") {
				return p, fmt.Errorf("count case needs one supported count query")
			}
		} else {
			if c.Count != nil {
				return p, fmt.Errorf("abstention cannot have a count")
			}
			switch c.Abstention {
			case "ambiguous_request", "unsupported_request", "insufficient_context":
			default:
				return p, fmt.Errorf("case requires explicit abstention")
			}
		}
	}
	return p, nil
}

// Fixture queries use canonical JSON paths in field_id slots. Resolve them
// against the inferred catalog, never hard-code vendor logic into the planner.
func bindFixtureQuery(q Query, paths map[string]string) (Query, error) {
	raw, _ := json.Marshal(q)
	var out Query
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, err
	}
	bind := func(id *string) error {
		if *id == "" {
			return nil
		}
		f, ok := paths[*id]
		if !ok || f == "" {
			return fmt.Errorf("missing or ambiguous fixture path %s", *id)
		}
		*id = f
		return nil
	}
	var walk func(*records.Predicate) error
	walk = func(p *records.Predicate) error {
		if p == nil {
			return nil
		}
		if err := bind(&p.FieldID); err != nil {
			return err
		}
		for _, list := range [][]*records.Predicate{p.And, p.Or} {
			for _, child := range list {
				if err := walk(child); err != nil {
					return err
				}
			}
		}
		if err := walk(p.Not); err != nil {
			return err
		}
		for _, a := range []*records.ArrayPredicate{p.ArrayAny, p.ArrayNone} {
			if a != nil {
				if err := bind(&a.ArrayFieldID); err != nil {
					return err
				}
				if err := walk(a.Where); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(out.Where); err != nil {
		return out, err
	}
	if a := out.Aggregate; a != nil {
		if err := bind(&a.ArrayFieldID); err != nil {
			return out, err
		}
		if err := bind(&a.GroupFieldID); err != nil {
			return out, err
		}
		if err := walk(a.Where); err != nil {
			return out, err
		}
	}
	return out, nil
}

func integrationEvaluationFixture(t *testing.T, split string) (*records.Store, []EvaluationCase, []Candidate, []integrationPack) {
	t.Helper()
	if split != "development" && split != "holdout" {
		t.Fatal("PLANNER_EVAL_SPLIT must be development or holdout")
	}
	files, err := filepath.Glob(filepath.Join("testdata", "integrations-v1", split, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatal("no integration packs for selected split; independent holdout is not populated yet")
	}
	s, err := records.Open(filepath.Join(t.TempDir(), "catalog.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	var cases []EvaluationCase
	var fields []Candidate
	var packs []integrationPack
	seen := map[string]bool{}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		p, err := decodeIntegrationPack(raw)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if p.Split != split || seen[p.ID] {
			t.Fatal("fixture split mismatch or duplicate pack ID")
		}
		seen[p.ID] = true
		tenant := "fixture-" + p.ID
		inputs := []records.Input{}
		for i, raw := range p.Records {
			inputs = append(inputs, records.Input{RecordID: fmt.Sprintf("%s-%d", p.ID, i), Data: raw})
		}
		if _, err := s.Write(context.Background(), tenant, inputs, false, ""); err != nil {
			t.Fatal(err)
		}
		cat, err := s.SearchFields(context.Background(), records.CatalogRequest{TenantID: tenant, Limit: 200})
		if err != nil || cat.HasMore {
			t.Fatal("fixture catalog must be complete", err)
		}
		in, err := makeContext(Request{TenantID: tenant, Question: "fixture inventory"}, cat)
		if err != nil || in.Truncated {
			t.Fatal("fixture context too large", err)
		}
		paths := map[string]string{}
		for _, f := range in.Fields {
			if _, exists := paths[f.Path]; exists {
				paths[f.Path] = ""
			} else {
				paths[f.Path] = f.FieldID
			}
		}
		for _, c := range p.Cases {
			item := EvaluationCase{ID: p.ID + "/" + c.ID, Request: Request{TenantID: tenant, Question: c.Question}, ExpectedCount: c.Count, Abstention: c.Abstention, Pack: p.ID, Family: p.ID + "/" + c.Family, Tier: c.Tier, Split: split}
			if c.Expected != nil {
				bound, err := bindFixtureQuery(*c.Expected, paths)
				if err != nil {
					t.Fatalf("%s: %v", item.ID, err)
				}
				item.Expected = &bound
			}
			cases = append(cases, item)
		}
		fields = append(fields, in.Fields...)
		packs = append(packs, p)
	}
	return s, cases, fields, packs
}

func TestIntegrationEvaluationGoldens(t *testing.T) {
	s, cases, _, packs := integrationEvaluationFixture(t, "development")
	if len(packs) < 5 {
		t.Fatal("missing an integration reference pack")
	}
	for _, c := range cases {
		if c.Expected == nil {
			continue
		}
		q := *c.Expected
		out, err := s.ExecuteQuery(context.Background(), records.Plan{PlanVersion: 1, TenantID: c.Request.TenantID, Where: q.Where, Aggregate: q.Aggregate})
		if err != nil || out.Count == nil || *out.Count != *c.ExpectedCount {
			t.Fatalf("%s: golden count mismatch %v", c.ID, err)
		}
		result, err := New(s, providerFunc(func(context.Context, Context) ([]byte, error) { return queryProposal(q), nil })).Plan(context.Background(), c.Request)
		if err != nil || result.Validation == nil {
			t.Fatalf("%s: golden planner preflight failed %v", c.ID, err)
		}
	}
}

func TestEvaluationNormalizationBoundaries(t *testing.T) {
	s := fixture(t)
	cat, err := s.SearchFields(context.Background(), records.CatalogRequest{TenantID: "tenant"})
	if err != nil {
		t.Fatal(err)
	}
	in, _ := makeContext(request(), cat)
	same, independent := pair(in, false), pair(in, true)
	before, _ := json.Marshal(same)
	wrapped := Query{Where: &records.Predicate{And: []*records.Predicate{same.Where}}, Aggregate: same.Aggregate}
	if normalizedQuery(same) != normalizedQuery(wrapped) || normalizedQuery(same) == normalizedQuery(independent) {
		t.Fatal("normalization changed array semantics")
	}
	flipped := pair(in, false)
	operands := flipped.Where.ArrayAny.Where.And
	operands[0], operands[1] = operands[1], operands[0]
	if normalizedQuery(same) != normalizedQuery(flipped) {
		t.Fatal("commutative order not normalized")
	}
	after, _ := json.Marshal(same)
	if !bytes.Equal(before, after) {
		t.Fatal("normalization mutated golden query")
	}
	decimal := Query{Where: &records.Predicate{FieldID: "f", Op: "eq", Value: json.RawMessage(`0.123456789123456781`)}}
	other := Query{Where: &records.Predicate{FieldID: "f", Op: "eq", Value: json.RawMessage(`0.123456789123456782`)}}
	if normalizedQuery(decimal) == normalizedQuery(other) {
		t.Fatal("exact numeric values collapsed")
	}
}

func TestIntegrationPackValidation(t *testing.T) {
	raw, err := os.ReadFile("testdata/integrations-v1/development/intune.json")
	if err != nil {
		t.Fatal(err)
	}
	p, err := decodeIntegrationPack(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*integrationPack){
		func(p *integrationPack) { p.Version = "future" },
		func(p *integrationPack) { p.Split = "typo" },
		func(p *integrationPack) { p.Cases[1].ID = p.Cases[0].ID },
		func(p *integrationPack) { p.Cases[0].Count = nil },
		func(p *integrationPack) { p.Cases[0].Tier = 0 },
		func(p *integrationPack) { p.Cases[0].Abstention = "unsupported_request" },
	} {
		copy, err := decodeIntegrationPack(raw)
		if err != nil {
			t.Fatal(err)
		}
		mutate(&copy)
		encoded, _ := json.Marshal(copy)
		if _, err := decodeIntegrationPack(encoded); err == nil {
			t.Fatal("invalid fixture accepted")
		}
	}
	if _, err := decodeIntegrationPack(append([]byte(`{"unknown":true,`), raw[1:]...)); err == nil {
		t.Fatal("unknown fixture property accepted")
	}
	if _, err := decodeIntegrationPack([]byte(`{"id":"a","id":"b"}`)); err == nil {
		t.Fatal("duplicate JSON keys accepted")
	}
	if _, err := bindFixtureQuery(*p.Cases[0].Expected, map[string]string{}); err == nil {
		t.Fatal("missing path silently bound")
	}
	if _, err := bindFixtureQuery(*p.Cases[0].Expected, map[string]string{`$["isEncrypted"]`: ""}); err == nil {
		t.Fatal("ambiguous path silently bound")
	}
}
