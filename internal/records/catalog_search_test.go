package records

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func searchField(id string, keys ...string) Field {
	f := Field{FieldID: id, CohortID: "cohort", RecordCount: 1, Types: map[string]int64{"string": 1}}
	for _, k := range keys {
		f.Segments = append(f.Segments, Segment{Key: k})
	}
	f.Path = logicalPath(f.Segments)
	return f
}

func TestLexicalTokensAndBM25(t *testing.T) {
	for text, want := range map[string][]string{
		"displayName":            {"display", "name", "displayname"},
		"HTTPStatus IPv4Address": {"http", "status", "httpstatus", "i", "pv", "4", "address", "ipv4address"},
		"user_principal-name":    {"user", "principal", "name"},
		"État设备/名":               {"état设备", "名"},
		"~/*":                    nil,
	} {
		if got := lexicalTokens(text); !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: %v != %v", text, got, want)
		}
	}
	fields := []Field{searchField("a", "alpha", "beta"), searchField("b", "alpha", "beta", "beta"), searchField("c", "gamma")}
	ranked, err := rankFields(context.Background(), fields, "alpha beta unknown")
	if err != nil || len(ranked) != 2 {
		t.Fatal(ranked, err)
	}
	// Independently calculate document a's two equal term contributions. Lengths
	// include the observed string type: 3,4,2; df(alpha)=df(beta)=2.
	want := 2 * math.Log(1+(3-2+.5)/(2+.5))
	for _, r := range ranked {
		if r.field.FieldID == "a" && math.Abs(r.match.Score-want) > 1e-12 {
			t.Fatalf("BM25 score %v != %v", r.match.Score, want)
		}
	}
	a, _ := rankFields(context.Background(), fields, "alpha beta")
	b, _ := rankFields(context.Background(), fields, "beta alpha alpha")
	if !reflect.DeepEqual(a, b) {
		t.Fatal("query term order/repetition changed ranking")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := rankFields(ctx, fields, "alpha"); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestFieldRetrievalEvaluation(t *testing.T) {
	// Small integration-shaped lexical fixture, not a held-out planner accuracy
	// benchmark. Compare primary hits before structural expansion.
	paths := [][]string{
		{"devices", "hostName"}, {"devices", "osVersion"}, {"devices", "lastSeenAt"},
		{"users", "displayName"}, {"users", "userPrincipalName"}, {"users", "accountEnabled"},
		{"policies", "policyName"}, {"policies", "lastModifiedTime"},
		{"devices", "networkInterfaces", "ipAddress"}, {"devices", "networkInterfaces", "macAddress"},
		{"groups", "members", "userId"}, {"groups", "groupType"},
		{"devices", "serial_number"}, {"devices", "HTTPStatus"},
	}
	var fields []Field
	for i, p := range paths {
		fields = append(fields, searchField(fmt.Sprint(i), p...))
	}
	questions := []struct {
		query string
		id    int
	}{
		{"host name", 0}, {"device os version", 1}, {"last seen", 2}, {"display name", 3},
		{"user principal name", 4}, {"account enabled", 5}, {"policy name", 6}, {"last modified time", 7},
		{"network interfaces ip address", 8}, {"network interfaces mac address", 9},
		{"members user id", 10}, {"group type", 11}, {"serial number", 12}, {"http status", 13},
		{"hostName", 0}, {"displayName", 3}, {"serial_number", 12}, {"HTTPStatus", 13},
	}
	legacyHits := 0
	for _, q := range questions {
		ranked, err := rankFields(context.Background(), fields, q.query)
		if err != nil || len(ranked) == 0 || ranked[0].field.FieldID != fmt.Sprint(q.id) {
			t.Fatalf("%q wrong first hit: %+v %v", q.query, ranked, err)
		}
		var legacy []Field
		for _, f := range fields {
			if strings.Contains(strings.ToLower(f.Path), strings.ToLower(q.query)) {
				legacy = append(legacy, f)
			}
		}
		sort.Slice(legacy, func(i, j int) bool { return legacy[i].Path < legacy[j].Path })
		if len(legacy) > 0 && legacy[0].FieldID == fmt.Sprint(q.id) {
			legacyHits++
		}
	}
	t.Logf("fixture primary top-1: lexical %d/%d; legacy substring %d/%d", len(questions), len(questions), legacyHits, len(questions))
	// Synonyms and business meaning must not be invented.
	if r, _ := rankFields(context.Background(), fields, "quarantined endpoints"); len(r) != 0 {
		t.Fatal(r)
	}
	for _, kind := range []string{"exact_id", "exact_path", "exact_key", "substring"} {
		query := map[string]string{"exact_id": "3", "exact_path": fields[3].Path, "exact_key": "displayName", "substring": "isplay"}[kind]
		r, _ := rankFields(context.Background(), fields, query)
		if len(r) == 0 || r[0].field.FieldID != "3" || r[0].match.Kind != kind {
			t.Fatal(kind, r)
		}
	}
}

func TestFieldRetrievalMutationIsolationAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	put(t, s, "t", "r", `{"groups":[{"displayName":"private-value","role":"Admin"}],"accountEnabled":true}`)
	put(t, s, "other", "r", `{"foreignOnly":true}`)
	search := func(query string) Catalog {
		t.Helper()
		out, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t", Query: query, Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	a := search("display name")
	if a.RetrievalVersion != retrievalVersion || len(a.Matches) != 1 || len(a.Fields) != 4 || a.Matches[0].Kind != "bm25" {
		t.Fatal(a)
	}
	for _, f := range a.Fields {
		if f.FieldID == a.Matches[0].FieldID && f.Path != `$["groups"][*]["displayName"]` {
			t.Fatal(f)
		}
	}
	if len(search("private-value").Fields) != 0 || len(search("foreignOnly").Fields) != 0 {
		t.Fatal("values/foreign tenant leaked")
	}
	boolean := search("boolean")
	if len(boolean.Matches) != 1 || boolean.Fields[0].Path != `$["accountEnabled"]` {
		t.Fatal(boolean)
	}
	// Another tenant changes neither this tenant's IDF nor tie ordering.
	put(t, s, "other", "r2", `{"groups":[{"displayName":1}]}`)
	if b := search("display name"); !reflect.DeepEqual(a, b) {
		t.Fatal("cross-tenant ranking drift", a, b)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if b := search("display name"); !reflect.DeepEqual(a, b) {
		t.Fatal("restart changed ranking", a, b)
	}
	put(t, s, "t", "r", `{"deviceName":"new"}`)
	if len(search("display name").Matches) != 1 { // name still matches deviceName lexically.
		t.Fatal("replacement lost current field")
	}
	for _, f := range search("display name").Fields {
		if f.Path == `$["groups"][*]["displayName"]` {
			t.Fatal("stale card")
		}
	}
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "r"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	if b := search("device name"); len(b.Fields) != 0 || b.SnapshotID == a.SnapshotID {
		t.Fatal(b)
	}
}

func TestFieldRetrievalBoundsAndAncestry(t *testing.T) {
	parent := searchField("parent", "groups")
	parent.Types = map[string]int64{"array": 1}
	fields := []Field{parent}
	for i := 0; i < 210; i++ {
		key := fmt.Sprintf("displayName%03d%s", i, strings.Repeat("x", 1500))
		f := searchField(fmt.Sprintf("child%03d", i))
		f.Segments = []Segment{{Key: "groups"}, {Array: true}, {Key: key}}
		f.Path = logicalPath(f.Segments)
		f.ParentArrayID = "parent"
		f.ArrayDepth = 1
		fields = append(fields, f)
	}
	out, err := retrieveFields(context.Background(), Catalog{Fields: fields, SnapshotID: "1", CatalogVersion: "fields-v2:1"}, "display name", 200)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(out)
	if len(raw) > maxCatalogResponseBytes || !out.HasMore || len(out.Fields) >= 200 || len(out.Matches) == 0 {
		t.Fatalf("budget: %d bytes, %d cards, %v", len(raw), len(out.Fields), out.HasMore)
	}
	selected := map[string]bool{}
	for _, f := range out.Fields {
		selected[f.FieldID] = true
	}
	for _, m := range out.Matches {
		if !selected[m.FieldID] {
			t.Fatal("missing primary card")
		}
	}
	for _, f := range out.Fields {
		if f.ParentArrayID != "" && !selected[f.ParentArrayID] {
			t.Fatal("lost ancestry")
		}
	}
	// Missing/cyclic ancestry must never expose a context-free child or loop.
	broken := fields[1]
	broken.ParentArrayID = "absent"
	for _, p := range []string{"absent", broken.FieldID} {
		broken.ParentArrayID = p
		out, err = retrieveFields(context.Background(), Catalog{Fields: []Field{broken}}, "display name", 1)
		if err != nil || len(out.Fields) != 0 || !out.HasMore {
			t.Fatal(out, err)
		}
	}
	// Equal scores and coverage use stable field IDs even when input order changes.
	a := searchField("a", "name")
	b := searchField("b", "name")
	x, _ := rankFields(context.Background(), []Field{b, a}, "name")
	y, _ := rankFields(context.Background(), []Field{a, b}, "name")
	if !reflect.DeepEqual(x, y) || x[0].field.FieldID != "a" {
		t.Fatal("unstable ties")
	}
}

func BenchmarkCatalogRetrieval(b *testing.B) {
	for _, size := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			fields := make([]Field, 0, size)
			for i := 0; i < size; i++ {
				fields = append(fields, searchField(fmt.Sprintf("%064d", i), "devices", fmt.Sprintf("source%d", i), "displayName"))
			}
			catalog := Catalog{Fields: fields, SnapshotID: "1", CatalogVersion: "fields-v2:1"}
			b.ReportAllocs()
			b.ResetTimer()
			var out Catalog
			for i := 0; i < b.N; i++ {
				var err error
				out, err = retrieveFields(context.Background(), catalog, "device display name", 20)
				if err != nil || len(out.Matches) != 20 {
					b.Fatal(out, err)
				}
			}
			b.StopTimer()
			raw, _ := json.Marshal(out)
			b.ReportMetric(float64(len(raw)), "response-B/op")
		})
	}
}
