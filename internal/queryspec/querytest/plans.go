package querytest

import (
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"strings"
)

// RecoverPlanRecords leaves all queried values unchanged while introducing
// unrelated duplicate keys at object roots and inside correlated array members.
// Callers must label these profiles incomplete with duplicate_object_keys.
func RecoverPlanRecords(records map[string]map[string]string) {
	for _, collection := range records {
		for id, raw := range collection {
			raw = strings.ReplaceAll(raw, `{"user":`, `{"_noise":1,"_noise":2,"user":`)
			last := strings.LastIndex(raw, "}")
			collection[id] = raw[:last] + `,"_noise":1,"_noise":2` + raw[last:]
		}
	}
}

// Fixed expectations are independent of either SQL compiler. The same fixture
// exercises both dialects; these names/records are never imported by production.
type PlanCase struct {
	Name  string
	Plan  queryspec.Plan
	Count int64
	Sum   string
	IDs   []string
}

func PlanFixture() (queryspec.Catalog, map[string]map[string]string, []PlanCase) {
	scalar := func(path, typ string) queryspec.Field { return queryspec.Field{Path: []string{path}, Type: typ} }
	member := func(path, typ string) queryspec.Field {
		return queryspec.Field{Array: []string{"links"}, Path: []string{path}, Type: typ}
	}
	cat := queryspec.Catalog{Tenant: "tenant", Collections: map[string]queryspec.Collection{
		"assets": {ValidateTypes: true, Fields: map[string]queryspec.Field{"user": member("user", "string"), "realm": member("realm", "string"), "enabled": member("enabled", "boolean"), "team": member("team", "string"), "cost": scalar("cost", "integer"), "label": scalar("label", "string"), "prefix": scalar("prefix", "string"), "suffix": scalar("suffix", "string"), "name": scalar("name", "string")}},
		"people": {ValidateTypes: true, Fields: map[string]queryspec.Field{"principal": scalar("principal", "string"), "realm": scalar("realm", "string"), "team": scalar("team", "string")}},
		"teams":  {ValidateTypes: true, Fields: map[string]queryspec.Field{"code": scalar("code", "string"), "active": scalar("active", "boolean"), "constructed": scalar("constructed", "string")}},
	}, Relations: map[string]queryspec.Relation{
		"ownership":  {Left: "assets", Right: "people", KeyMode: schemacatalog.ElementTupleV1, Pairs: []queryspec.Pair{{Left: "user", Right: "principal"}, {Left: "realm", Right: "realm"}}},
		"membership": {Left: "people", Right: "teams", Pairs: []queryspec.Pair{{Left: "team", Right: "code"}}},
		"asset_team": {Left: "assets", Right: "teams", KeyMode: schemacatalog.ElementTupleV1, Pairs: []queryspec.Pair{{Left: "team", Right: "code"}}},
		"segments":   {Left: "assets", Right: "teams", Pairs: []queryspec.Pair{{LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{"prefix", "suffix"}, Separator: ":"}, Right: "constructed"}}},
		"prefix":     {Left: "assets", Right: "teams", Pairs: []queryspec.Pair{{LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"name"}, Separator: "-"}, Right: "code"}}},
	}}
	records := map[string]map[string]string{
		"assets": {
			"a1": `{ "cost":9007199254740993, "label":"A", "prefix":"p", "suffix":"one", "name":"g1-host", "links":[{"user":"u1","realm":"r1","enabled":true,"team":"g1"},{"user":"u1","realm":"r1","enabled":true,"team":"g1"}] }`,
			"a2": `{"cost":100,"label":"B","links":[{"user":"u1","realm":"r1","enabled":false,"team":"g2"},{"user":"u2","realm":"r1","enabled":true,"team":"g1"}]}`,
			"a3": `{"cost":200,"label":"C","links":[{"user":"u1","realm":"r2","enabled":true,"team":"g1"}]}`,
			"a4": `{"cost":300,"label":"D","links":[{"user":"u3","realm":"r1","enabled":true,"team":"g2"}]}`,
			"a5": `{"cost":7,"label":null,"links":[{"user":"u1","realm":"r1","enabled":true,"team":"g1"}]}`,
			"a6": `{"cost":9,"links":[{"user":"u1","realm":"r1","enabled":true,"team":"g1"}]}`,
		},
		"people": {"p1": `{"principal":"u1","realm":"r1","team":"g1"}`, "p2": `{"principal":"u2","realm":"r1","team":"g2"}`, "p3": `{"principal":"u3","realm":"r1","team":"g2"}`},
		"teams":  {"t1": `{"code":"g1","active":true,"constructed":"p:one"}`, "t2": `{"code":"g2","active":false}`},
	}
	pred := func(side, field, value string) queryspec.Predicate {
		return queryspec.Predicate{Side: side, Field: field, Op: "eq", Value: []byte(value)}
	}
	base := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "assets", Output: "assets", Mode: "count", Relations: []string{"ownership", "membership"}, Predicates: []queryspec.Predicate{pred("assets", "enabled", "true"), pred("teams", "active", "true")}}
	cases := []PlanCase{{Name: "compound-multihop-count", Plan: base, Count: 3}}
	p := base
	p.Mode = "sum"
	p.SumField = "cost"
	cases = append(cases, PlanCase{Name: "compound-multihop-sum", Plan: p, Count: 3, Sum: "9007199254741009"})
	p.Mode = "records"
	p.SumField = ""
	cases = append(cases, PlanCase{Name: "compound-multihop-raw", Plan: p, Count: 3, IDs: []string{"a1", "a5", "a6"}})
	p = base
	p.Mode = "sum"
	p.SumField = "cost"
	p.GroupBy = []string{"label"}
	cases = append(cases, PlanCase{Name: "missing-null-value-groups", Plan: p, Count: 3, Sum: "9007199254741009"})
	p = base
	p.Predicates = []queryspec.Predicate{pred("assets", "enabled", "true")}
	p.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{pred("teams", "active", "true")}}, {Predicates: []queryspec.Predicate{pred("teams", "code", `"g1"`)}}}
	cases = append(cases, PlanCase{Name: "overlapping-or-no-double-count", Plan: p, Count: 3})
	p = base
	p.Relations = []string{"ownership", "asset_team"}
	p.Predicates = []queryspec.Predicate{pred("people", "principal", `"u1"`), pred("teams", "active", "true")}
	cases = append(cases, PlanCase{Name: "branched-same-member", Plan: p, Count: 3})
	p = base
	p.Predicates = []queryspec.Predicate{pred("people", "principal", `"absent"`)}
	cases = append(cases, PlanCase{Name: "empty-join", Plan: p, Count: 0})
	p = base
	p.Relations = []string{"segments"}
	p.Predicates = nil
	cases = append(cases, PlanCase{Name: "constructed-segments", Plan: p, Count: 1})
	p = base
	p.Relations = []string{"prefix"}
	p.Predicates = nil
	cases = append(cases, PlanCase{Name: "constructed-prefix", Plan: p, Count: 1})
	p = queryspec.Plan{Relation: "ownership", Output: "right", Mode: "count", Predicates: []queryspec.Predicate{pred("left", "enabled", "true")}}
	cases = append(cases, PlanCase{Name: "legacy-right-parent-output", Plan: p, Count: 3})
	p = base
	p.Predicates = []queryspec.Predicate{pred("people", "principal", `"absent"`)}
	p.Mode, p.SumField = "sum", "cost"
	cases = append(cases, PlanCase{Name: "empty-sum", Plan: p})
	p.GroupBy = []string{"label"}
	cases = append(cases, PlanCase{Name: "empty-groups", Plan: p})
	p.Mode, p.SumField, p.GroupBy = "records", "", nil
	cases = append(cases, PlanCase{Name: "empty-records", Plan: p})
	p = queryspec.Plan{Collection: "assets", Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: "cost", Op: "gt", Value: []byte("100")}}}
	cases = append(cases, PlanCase{Name: "legacy-single-collection", Plan: p, Count: 3})
	return cat, records, cases
}
