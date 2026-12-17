package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Metadata-only population: qualifies catalog paging/search, not bucket ingestion
// or model recall at 1,000 collections. The separate HTTP test uses actual writes.
func TestLakeCollectionCatalogNavigation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("collection-navigation-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	type entry struct{ id, path string }
	want := []entry{}
	seed := func(r *schemapg.Repository, tenant, id, field string, revision int64) {
		t.Helper()
		p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: id}, Slice: "current", Snapshot: fmt.Sprint(revision)}, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(map[string]string{field: "private-value"})
		if err := p.Observe(b); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Replace(ctx, revision, p.SummaryWithExamples()); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 1000; i++ {
		id, field := fmt.Sprintf("source-%04d", i), "quantity"
		if i%17 == 0 {
			field = "installationVersion"
		}
		seed(repo, "primary", id, field, 0)
		want = append(want, entry{id, field})
	}
	for _, id := range []string{"A/Ü", "Z", "literal%_\\", "äpfel"} {
		seed(repo, "primary", id, "literal%_\\", 0)
		want = append(want, entry{id, "literal%_\\"})
	}
	sort.Slice(want, func(i, j int) bool { return want[i].id < want[j].id })
	tree, err := repo.Children(ctx, jsonprofile.Collection{TenantID: "primary", CollectionID: "source-0000"}, schemacatalog.ChildSearch{Revision: 1, Parent: "$", Limit: 10})
	if err != nil || tree.NextPath != "" || len(tree.Nodes) != 1 || tree.Nodes[0].Path != `$["installationVersion"]` || tree.Nodes[0].Types["string"] != 1 {
		t.Fatalf("root field tree: page=%+v err=%v", tree, err)
	}
	seed(repo, "other", "other-only", "installationVersion", 0)
	other, err := schemapg.New(db, namespace+"-other")
	if err != nil {
		t.Fatal(err)
	}
	seed(other, "primary", "namespace-only", "installationVersion", 0)
	// Prose discovery must use explicit scopes, not all-tenant descriptions,
	// relation documents, deleted notes, unpublished IDs or another tenant.
	note := func(r *schemapg.Repository, tenant, id string, cols []string, text string, deleted bool) {
		t.Helper()
		if _, err := r.SaveDescription(ctx, tenant, 0, schemacatalog.Description{ID: id, Scope: schemacatalog.DescriptionScope{Collections: cols}, Text: text, Deleted: deleted, Actor: "user"}); err != nil {
			t.Fatal(err)
		}
	}
	note(repo, "primary", "subset", []string{"source-0000", "source-0001"}, "Dissolved oxygen %_\\ concentration", false)
	note(repo, "primary", "duplicate", []string{"source-0000"}, "Dissolved oxygen", false)
	note(repo, "primary", "tenant", nil, "Dissolved oxygen", false)
	note(repo, "primary", "deleted", []string{"source-0002"}, "Dissolved oxygen", true)
	note(repo, "primary", "unpublished", []string{"not-published"}, "Dissolved oxygen", false)
	note(repo, "primary", "device-purpose", []string{"source-0999"}, "Managed employee laptops and desktops with endpoint security compliance", false)
	note(repo, "other", "foreign", []string{"source-0003"}, "Dissolved oxygen", false)
	note(other, "primary", "foreign", []string{"source-0004"}, "Dissolved oxygen", false)
	var semantic []metanav.Document
	cursor := metanav.DocumentCursor{}
	for pages := 0; ; pages++ {
		if pages > 20 {
			t.Fatal("semantic document paging did not terminate")
		}
		page, err := repo.SemanticDocuments(ctx, "primary", cursor, 100)
		if err != nil {
			t.Fatal(err)
		}
		semantic = append(semantic, page.Documents...)
		if page.Next.Empty() {
			break
		}
		cursor = page.Next
	}
	structural, described := 0, 0
	for _, document := range semantic {
		if document.Kind == metanav.StructuralDocument {
			structural++
		}
		if document.DescriptionID != "" {
			described++
		}
	}
	if structural != len(want) || described != 4 || len(semantic) != len(want)+4 {
		t.Fatalf("semantic documents=%d structural=%d described=%d", len(semantic), structural, described)
	}
	for _, document := range semantic {
		if !document.Semantic || document.Digest == "" || document.Tenant != "primary" ||
			document.Collection == "not-published" {
			t.Fatalf("invalid semantic document: %+v", document)
		}
		if document.Kind == metanav.DescriptionDocument && (document.DescriptionID == "" || document.SourceRevision < 1) {
			t.Fatalf("invalid description document: %+v", document)
		}
	}
	for _, tc := range []struct {
		name  string
		terms []string
		want  string
	}{
		{name: "natural device concept", terms: []string{"managed", "laptops", "compliance"}, want: "source-0999"},
		{name: "exact identity wins", terms: []string{"source-0999"}, want: "source-0999"},
		{name: "field path tokens", terms: []string{"installation", "version"}, want: "source-0000"},
	} {
		page, err := repo.NavigationCandidates(ctx, "primary", schemacatalog.NavigationSearch{Terms: tc.terms, Limit: 20})
		if err != nil || len(page.Cards) == 0 || page.Cards[0].Collection != tc.want || page.Coverage != "published_schemas_only" || page.SemanticCoverage != "unavailable" {
			t.Fatalf("%s: page=%+v err=%v", tc.name, page, err)
		}
		b, _ := json.Marshal(page)
		if strings.Contains(string(b), "private-value") || strings.Contains(string(b), "endpoint security compliance") {
			t.Fatalf("%s leaked values/prose: %s", tc.name, b)
		}
	}
	for _, tc := range []struct {
		q    schemacatalog.CollectionSearch
		want []string
	}{
		{schemacatalog.CollectionSearch{Limit: 1, DescriptionText: "OXYGEN"}, []string{"source-0000", "source-0001"}},
		{schemacatalog.CollectionSearch{Limit: 1, DescriptionText: `%_\`}, []string{"source-0000", "source-0001"}},
		{schemacatalog.CollectionSearch{Limit: 1, DescriptionText: "oxygen", FieldText: "installation"}, []string{"source-0000"}},
		{schemacatalog.CollectionSearch{Limit: 1, DescriptionText: "oxygen", Text: "0001"}, []string{"source-0001"}},
		{schemacatalog.CollectionSearch{Limit: 1, DescriptionText: "private-value"}, nil},
	} {
		var got []string
		for pages := 0; ; pages++ {
			if pages > 3 {
				t.Fatal("description paging did not terminate")
			}
			page, err := repo.Collections(ctx, "primary", tc.q)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range page.Collections {
				got = append(got, c.Collection)
			}
			if page.NextCollection == "" {
				break
			}
			tc.q.AfterCollection = page.NextCollection
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatal("description scope oracle", tc.q, got, tc.want)
		}
	}
	for _, search := range []schemacatalog.CollectionSearch{
		{Limit: 37}, {Limit: 11, Text: "SOURCE-09"}, {Limit: 7, FieldText: "VERSION"},
		{Limit: 3, Text: "source-0", FieldText: "version"}, {Limit: 1, Text: "%_\\"},
		{Limit: 2, FieldText: "%_"}, {Limit: 2, FieldText: `\\`}, {Limit: 1, Text: "ÄPFEL"},
		{Limit: 2, Text: "absent"},
		{Limit: 1, ExactCollection: "source-0999"}, {Limit: 1, ExactCollection: "A/Ü"},
		{Limit: 1, ExactCollection: "literal%_\\"}, {Limit: 1, ExactCollection: "SOURCE-0999"},
		{Limit: 1, ExactCollection: "other-only"}, {Limit: 1, ExactCollection: "namespace-only"},
	} {
		var expected, actual []string
		for _, e := range want {
			// Paths JSON-escape literal field names; search uses encoded paths.
			key, _ := json.Marshal(e.path)
			path := "$[" + string(key) + "]"
			if (search.ExactCollection == "" || search.ExactCollection == e.id) && strings.Contains(strings.ToLower(e.id), strings.ToLower(search.Text)) && strings.Contains(strings.ToLower(path), strings.ToLower(search.FieldText)) {
				expected = append(expected, e.id)
			}
		}
		pages := 0
		for {
			page, err := repo.Collections(ctx, "primary", search)
			if err != nil {
				t.Fatal(err)
			}
			pages++
			if pages > 100 || len(page.Collections) > search.Limit || page.Coverage != "published_schemas_only" || page.Freshness != "unchecked" {
				t.Fatal("page bounds/coverage", page)
			}
			b, _ := json.Marshal(page)
			if strings.Contains(string(b), "private-value") || strings.Contains(string(b), "snapshot") {
				t.Fatal("value/source leak", string(b))
			}
			for _, c := range page.Collections {
				if c.Generation != 1 || c.Collection <= search.AfterCollection {
					t.Fatal("invalid generation/cursor", c)
				}
				actual = append(actual, c.Collection)
			}
			if page.NextCollection == "" {
				break
			}
			if len(page.Collections) != search.Limit || page.NextCollection != page.Collections[len(page.Collections)-1].Collection {
				t.Fatal("invalid continuation", page)
			}
			search.AfterCollection = page.NextCollection
		}
		if !reflect.DeepEqual(expected, actual) {
			t.Fatal("search/page oracle mismatch", search, expected, actual)
		}
	}
	// Current metadata semantics: no snapshots promised between pages. A changed
	// entry returns its newer generation, and field replacement drops old matches.
	seed(repo, "primary", "source-0000", "replacement", 1)
	page, err := repo.Collections(ctx, "primary", schemacatalog.CollectionSearch{Limit: 1, Text: "source-0000", FieldText: "replacement"})
	if err != nil || len(page.Collections) != 1 || page.Collections[0].Generation != 2 {
		t.Fatal(page, err)
	}
	page, err = repo.Collections(ctx, "primary", schemacatalog.CollectionSearch{Limit: 1, Text: "source-0000", FieldText: "installation"})
	if err != nil || len(page.Collections) != 0 {
		t.Fatal("stale field index", page, err)
	}
	page, err = repo.Collections(ctx, "other", schemacatalog.CollectionSearch{Limit: 100})
	if err != nil || len(page.Collections) != 1 || page.Collections[0].Collection != "other-only" {
		t.Fatal("tenant isolation", page, err)
	}
	page, err = other.Collections(ctx, "primary", schemacatalog.CollectionSearch{Limit: 100})
	if err != nil || len(page.Collections) != 1 || page.Collections[0].Collection != "namespace-only" {
		t.Fatal("namespace isolation", page, err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := repo.Collections(canceled, "primary", schemacatalog.CollectionSearch{Limit: 1}); err == nil {
		t.Fatal("cancellation ignored")
	}
	t.Log("1004 published, nonempty inferred schemas: complete paged inventory, name/path filters, literal escaping, isolation and replacement; metadata-only population")
}

func TestLakeCollectionNavigationHTTP(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	for _, col := range []string{"fleet", "orders", "unknown-shape"} {
		raw := `{"quantity":7}`
		if col == "fleet" {
			raw = ` {"software":[{"name":"editor","version":"2"}]} `
		}
		m := h.write("primary", col, "r1", raw, false)
		h.ready("primary", col, []collectionapi.After{{RecordID: "r1", OperationID: m.op}})
	}
	search := func(token string, in schemacatalog.CollectionSearch) schemacatalog.CollectionPage {
		t.Helper()
		b := h.metadata(token, "POST", "collections/search", in, 200)
		var page schemacatalog.CollectionPage
		if json.Unmarshal(b, &page) != nil {
			t.Fatal(string(b))
		}
		return page
	}
	var ids []string
	for in := (schemacatalog.CollectionSearch{Limit: 1}); ; {
		page := search("primary", in)
		for _, c := range page.Collections {
			ids = append(ids, c.Collection)
		}
		if page.NextCollection == "" {
			break
		}
		if len(ids) > 3 {
			t.Fatal("nonterminating page")
		}
		in.AfterCollection = page.NextCollection
	}
	if !reflect.DeepEqual(ids, []string{"fleet", "orders", "unknown-shape"}) {
		t.Fatal(ids)
	}
	page := search("primary", schemacatalog.CollectionSearch{Limit: 2, FieldText: "software"})
	if len(page.Collections) != 1 || page.Collections[0].Collection != "fleet" {
		t.Fatal(page)
	}
	if other := search("other", schemacatalog.CollectionSearch{Limit: 2}); len(other.Collections) != 0 {
		t.Fatal("tenant leak", other)
	}
	for _, tc := range []struct {
		token, id string
		count     int
	}{
		{"primary", "fleet", 1}, {"other", "fleet", 0}, {"primary", "Fleet", 0}, {"primary", "fle", 0},
	} {
		got := search(tc.token, schemacatalog.CollectionSearch{Limit: 1, ExactCollection: tc.id})
		if len(got.Collections) != tc.count || got.NextCollection != "" || (tc.count == 1 && got.Collections[0].Collection != tc.id) {
			t.Fatal("exact API identity/isolation", tc, got)
		}
	}
	// Discovery doesn't assert readiness. Resolve current schema and field IDs,
	// then execute through the normal bucket path with no hand-authored schema.
	g := h.ready("primary", page.Collections[0].Collection, nil)
	fields := h.fields("primary", "fleet", g)
	plan := queryspec.Plan{Collection: "fleet", Output: "left", Mode: "records"}
	for _, f := range fields {
		if f.Path == `$["software"][]["name"]` {
			plan.Predicates = []queryspec.Predicate{{Side: "left", Field: f.ID, Op: "eq", Value: json.RawMessage(`"editor"`)}}
		}
	}
	if len(plan.Predicates) != 1 {
		t.Fatal("inferred field missing")
	}
	b := h.expect("primary", "fleet", "POST", "/queries/execute", collectionapi.Query{Generation: g.Generation, Plan: plan, Limits: queryspec.Limits{Rows: 10, Bytes: 10000}}, "", 200)
	var result collectionapi.Result
	if json.Unmarshal(b, &result) != nil || result.Count != 1 || len(result.Records) != 1 || result.Records[0].Raw != ` {"software":[{"name":"editor","version":"2"}]} ` {
		t.Fatal(string(b))
	}
	h.close()
	h.open()
	if got := search("primary", schemacatalog.CollectionSearch{Limit: 2, FieldText: "software"}); !reflect.DeepEqual(page, got) {
		t.Fatal("restart changed navigation", got)
	}
	m := h.write("primary", "fleet", "r1", `{"retired":true}`, false)
	h.ready("primary", "fleet", []collectionapi.After{{RecordID: "r1", OperationID: m.op}})
	if got := search("primary", schemacatalog.CollectionSearch{Limit: 2, FieldText: "software"}); len(got.Collections) != 0 {
		t.Fatal("removed field still discoverable", got)
	}
}
