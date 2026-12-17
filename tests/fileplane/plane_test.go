package fileplane

import (
	"encoding/json"
	"strings"
	"testing"
)

func unitPlan() Plan {
	return Plan{"fp_1", "op", map[string]string{"raw": "raw-base", "items": "items-base"}, []Mutation{{"a", "opaque", 1, `{"items":[{"price":9007199254740993.01}]}`, false}}}
}

func TestOptionalArrayStringsPreserveNullAndEmpty(t *testing.T) {
	p := unitPlan()
	p.Mutations[0].Body = `{"items":[{}, {"label":null,"version":null}, {"label":"","version":""}, {"label":"tool","version":"1"}]}`
	_, _, rows, err := p.rows()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{0, 1} {
		if rows[i]["label"] != nil || rows[i]["version"] != nil {
			t.Fatal("absent/null string became empty", rows[i])
		}
	}
	if rows[2]["label"] != "" || rows[2]["version"] != "" || rows[3]["label"] != "tool" || rows[3]["version"] != "1" {
		t.Fatal("explicit string changed")
	}
	r, err := record(schema("items"), rows)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() {
		t.Fatal("missing nullable projection")
	}
}

func TestPlanBindingAndBudgets(t *testing.T) {
	p := unitPlan()
	h, err := p.digest()
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Plan){func(p *Plan) { p.Operation = "other" }, func(p *Plan) { p.Base["items"] = "other" }, func(p *Plan) { p.Mutations[0].Revision++ }, func(p *Plan) { p.Mutations[0].Body = `{"items":[]}` }} {
		q := unitPlan()
		change(&q)
		other, err := q.digest()
		if err != nil || h == other {
			t.Fatalf("binding failure %s %v", other, err)
		}
	}
	for _, body := range []string{`{"items":[{"price":0.001}]}`, `{"items":[{"price":1e30}]}`, `{"items":[{"price":12345678901234567890123456789.01}]}`, "bad", `{"large":"` + strings.Repeat("x", 4<<20) + `"}`} {
		p := unitPlan()
		p.Mutations[0].Body = body
		if _, err := p.digest(); err == nil {
			t.Fatal("accepted invalid/budget/rounding input")
		}
	}
	for _, stage := range []string{"raw", "items"} {
		_, raw, items, err := p.rows()
		if err != nil {
			t.Fatal(err)
		}
		rows := raw
		if stage == "items" {
			rows = items
		}
		r, err := record(schema(stage), rows)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Next() {
			t.Fatal("no Arrow record")
		}
		r.Release()
	}
}

func TestReplacementOrderAndTenantIdentity(t *testing.T) {
	p := unitPlan()
	p.Mutations = []Mutation{
		{"a", "same", 1, `{"items":[{"label":"old"}]}`, false},
		{"b", "same", 1, `{"items":[{"label":"other"}]}`, false},
		{"a", "same", 2, "", true},
		{"a", "same", 3, `{ "items": [{"label":"duplicate"},{"label":"duplicate"}] }`, false},
	}
	keys, raw, items, err := p.rows()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || len(raw) != 2 || len(items) != 3 || raw[0]["body"] != p.Mutations[3].Body || items[1]["ordinal"] != 2 {
		t.Fatal("replacement/tenant/ordinal/raw bytes lost")
	}
	b, _ := json.Marshal(items)
	if strings.Contains(string(b), "old") {
		t.Fatal("obsolete array element survived")
	}
	p.Mutations = append(p.Mutations, Mutation{"a", "same", 3, `{}`, false})
	if _, _, _, err := p.rows(); err == nil {
		t.Fatal("non-increasing revision accepted")
	}
}
