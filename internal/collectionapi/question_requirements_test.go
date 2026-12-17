package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type atomicNavigationProbe struct {
	single, batch int
}

func (p *atomicNavigationProbe) NavigationCandidates(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
	p.single++
	return schemacatalog.NavigationPage{}, errors.New("single navigation read used")
}

func (p *atomicNavigationProbe) NavigationCandidatesBatch(_ context.Context, _ string, searches []schemacatalog.NavigationSearch) ([]schemacatalog.NavigationPage, error) {
	p.batch++
	pages := make([]schemacatalog.NavigationPage, len(searches))
	for i := range pages {
		pages[i] = schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable",
			Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}}}
	}
	return pages, nil
}

func TestRequirementNavigationUsesAtomicBatchWhenAvailable(t *testing.T) {
	probe := &atomicNavigationProbe{}
	n := newLiteralRequirementNavigation("Return original things where active is true")
	page, err := n.retrieve(context.Background(), probe, "tenant")
	if err != nil || len(page.Cards) != 1 || page.Cards[0].Generation != 7 || probe.batch != 1 || probe.single != 0 || len(n.Pages) != len(n.Searches) {
		t.Fatal(page, err, probe.batch, probe.single, len(n.Pages), len(n.Searches))
	}
	known := map[string]int64{"things": 7}
	if err := n.checkRetrieval(context.Background(), probe, "tenant", known); err != nil || probe.batch != 2 || probe.single != 0 {
		t.Fatal(err, probe.batch, probe.single)
	}
}

func TestLiteralRequirementNavigationPreservesVocabularyWithinBounds(t *testing.T) {
	for _, count := range []int{1, 7, 8, 9, 32, 63, 64} {
		words := []string{}
		for i := 0; i < count; i++ {
			words = append(words, fmt.Sprintf("vocabulary%d", i))
		}
		n := newLiteralRequirementNavigation(strings.Join(words, " "))
		if n == nil || len(n.Searches) > 9 || len(n.Requirements) != 0 {
			t.Fatal("literal retrieval invented roles or exceeded search bound", count, n)
		}
		found := map[string]bool{}
		for _, q := range n.Searches {
			if err := q.Validate(); err != nil || len(q.Terms) > 8 || q.Limit != discoveryPreparationCandidates {
				t.Fatal(q, err)
			}
			for _, word := range q.Terms {
				found[word] = true
			}
		}
		for _, word := range words {
			if !found[word] {
				t.Fatal("question tail silently lost", count, word)
			}
		}
	}
	words := []string{}
	for i := 0; i < 65; i++ {
		words = append(words, fmt.Sprintf("vocabulary%d", i))
	}
	if newLiteralRequirementNavigation(strings.Join(words, " ")) != nil || newLiteralRequirementNavigation("how many?") != nil {
		t.Fatal("unusable literal retrieval must keep model fallback")
	}
	n := newLiteralRequirementNavigation("alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima mike november oscar papa")
	terms := n.relationshipTerms()
	if len(terms) != 8 || !slices.Contains(terms, "oscar") {
		t.Fatal("relationship relevance budget dropped the question tail", terms)
	}
}

func TestDominantMeasuredAssociationPageStopsOnlyOnComparableEvidence(t *testing.T) {
	page := func() []schemacatalog.DeclaredRelation {
		out := make([]schemacatalog.DeclaredRelation, 8)
		for i := range out {
			r := pathRelation()
			r.ID = fmt.Sprintf("auto.%064x", i+1)
			r.State = schemacatalog.AutomaticInferredState
			r.Definition.Description = "assets installed software inventory vulnerabilities"
			score := 0.36
			if i == 0 {
				score = 0.95
			}
			r.Inference = &schemacatalog.InferredSupport{
				Policy: "diagnostic", PolicyDigest: strings.Repeat("a", 64), Version: schemacatalog.InferredRelationshipVersion,
				Score: score, MinimumScore: 0.3, Meaning: "statistical_association_not_identity_guarantee",
				Features:    schemacatalog.InferredFeatures{Version: schemacatalog.InferredRelationshipVersion, Values: [4]float64{0, score, score, 0}, KeyType: "string", MatchedKeys: 10},
				Measurement: schemacatalog.RelationshipMeasurement{LeftSource: "left", RightSource: "right"},
			}
			out[i] = r
		}
		return out
	}
	terms := []string{"installed", "inventory", "vulnerabilities"}
	if !dominantMeasuredAssociationPage(page(), terms) {
		t.Fatal("comparable lexical evidence did not preserve its stronger measured tier")
	}
	mixed := page()
	mixed[1].Definition.Description = "unrelated"
	if dominantMeasuredAssociationPage(mixed, terms) {
		t.Fatal("mixed lexical evidence suppressed continuation")
	}
	flat := page()
	for i := range flat {
		flat[i].Inference.Score = 0.36
	}
	if dominantMeasuredAssociationPage(flat, terms) {
		t.Fatal("flat association evidence suppressed continuation")
	}
	explicit := page()
	explicit[0].State = "approved"
	if dominantMeasuredAssociationPage(explicit, terms) {
		t.Fatal("mixed authority evidence suppressed continuation")
	}
}

func TestRequirementsReserveRetrievalForEveryEntity(t *testing.T) {
	n := newRequirementNavigation(&RetrievalIntent{
		RequiredEntities:  []string{"technicians", "certified machines", "queued work orders"},
		SourceExclusions:  []string{"planned materials"},
		PredicateConcepts: []string{"active authorization"},
	})
	reader := navigationReaderFunc(func(_ context.Context, _ string, q schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		page := schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable"}
		for i := 0; i < 20; i++ {
			id := fmt.Sprintf("%s-%d", q.Terms[0], i)
			page.Cards = append(page.Cards, schemacatalog.CollectionCard{Collection: id, Generation: 1,
				Matches: []schemacatalog.NavigationMatch{{Kind: "field", Path: q.Terms[0]}}})
		}
		return page, nil
	})
	page, err := n.retrieve(context.Background(), reader, "tenant")
	if err != nil || len(page.Cards) != 20 || len(n.Searches) != 4 {
		t.Fatal(page, err)
	}
	for _, want := range []string{"technician-0", "certified-0", "queued-0"} {
		found := false
		for _, card := range page.Cards {
			found = found || card.Collection == want
		}
		if !found {
			t.Fatal("one entity crowded out another", page.Cards)
		}
	}
	raw, _ := json.Marshal(n.Searches)
	if strings.Contains(string(raw), "planned") || strings.Contains(string(raw), "material") {
		t.Fatal("excluded sources used as positive retrieval", string(raw))
	}
	known := map[string]int64{}
	for _, card := range page.Cards {
		known[card.Collection] = card.Generation
	}
	if err := n.checkRetrieval(context.Background(), reader, "tenant", known); err != nil {
		t.Fatal(err)
	}
}

type requirementTestCatalog struct {
	*questionPorts
	generation int64
}

type requirementIDCatalog struct {
	*requirementTestCatalog
	requested      []string
	lookups        int
	currentLookups int
}

type requirementGraphMeaning struct {
	pagedMeaning
	calls atomic.Int64
}

func (m *requirementGraphMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.calls.Add(1)
	page := schemacatalog.RelationPage{}
	for i := 0; i < 8; i++ {
		r := pathRelation()
		r.ID = fmt.Sprintf("%s-edge%d", q.Collection, i)
		r.Definition.Left.Collection, r.Definition.Right.Collection = q.Collection, "neighbor"
		page.Relations = append(page.Relations, r)
	}
	return page, nil
}

func (m *requirementGraphMeaning) Relation(_ context.Context, _ string, id string) (schemacatalog.DeclaredRelation, error) {
	r := pathRelation()
	r.ID = id
	r.Definition.Left.Collection, r.Definition.Right.Collection = strings.Split(id, "-edge")[0], "neighbor"
	return r, nil
}

func TestRequirementGraphBoundsAttemptsAndEdgesWithoutDisplacingShapes(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	meaning := &requirementGraphMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	s.options.Meaning = meaning
	n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"objects"}})
	known := map[string]int64{"neighbor": 7}
	cards := []schemacatalog.CollectionCard{}
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("shape%d", i)
		known[id] = 7
		cards = append(cards, schemacatalog.CollectionCard{Collection: id, Generation: 7})
		n.Overviews[id] = requirementOverview{Collection: id, Fields: []requirementField{{Path: id, Types: []string{"string"}}}}
	}
	accepted, edges := 0, 0
	err := n.warmGraph(context.Background(), s, "tenant", known, cards, func(in discoveryInspection, _ bool) error {
		accepted++
		edges += len(in.Relations)
		if len(in.Relations) != 4 || !in.MoreRelations {
			t.Fatal("dense roots did not share the bounded edge budget", in.Collection, len(in.Relations), in.MoreRelations)
		}
		replayed, err := s.replayDiscoveryInspection(context.Background(), "tenant", in)
		if err != nil || !reflect.DeepEqual(replayed, in) {
			t.Fatal("budgeted subset cannot replay its observed evidence", err, replayed, in)
		}
		return nil
	})
	if err != nil || meaning.calls.Load() != 8 || accepted != 8 || edges != 32 || !n.Warmed {
		t.Fatal(err, meaning.calls.Load(), accepted, edges)
	}
	for i, card := range cards {
		if n.Priority[i] != card.Collection {
			t.Fatal("neighbor fan-out displaced distinct candidate shapes", n.Priority)
		}
	}
}

type highDegreeRelevantMeaning struct {
	pagedMeaning
	sawRelevantTerms atomic.Bool
}

func (m *highDegreeRelevantMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	root := q.Collection
	edges := []schemacatalog.DeclaredRelation{}
	for i := 0; i < 16; i++ {
		r := pathRelation()
		r.ID = fmt.Sprintf("a-%s-noise-%02d", root, i)
		r.Definition.Left.Collection, r.Definition.Right.Collection = root, fmt.Sprintf("%s-noise-%02d", root, i)
		edges = append(edges, r)
	}
	target := pathRelation()
	switch root {
	case "assets":
		target.ID = "z-installed-software"
		target.Definition.Left.Collection, target.Definition.Right.Collection = "assets", "package_inventory"
		target.Definition.Description = "Installed software package observations"
		target.Bindings[0].Left.Path = []string{"installedSoftwareName"}
	case "vulnerabilities":
		target.ID = "z-package-vulnerabilities"
		target.Definition.Left.Collection, target.Definition.Right.Collection = "package_inventory", "vulnerabilities"
		target.Definition.Description = "Software package vulnerability observations"
		target.Bindings[0].Left.Path = []string{"packageCPE"}
	default:
		return schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}, nil
	}
	edges = append(edges, target)

	ordered := []schemacatalog.DeclaredRelation{}
	seen := map[string]bool{}
	for _, term := range q.RelevantTerms {
		if strings.EqualFold(term, "software") || strings.EqualFold(term, "package") || strings.EqualFold(term, "packages") {
			m.sawRelevantTerms.Store(true)
			ordered = append(ordered, target)
			seen[target.ID] = true
			break
		}
	}
	for _, edge := range edges {
		if !seen[edge.ID] {
			ordered = append(ordered, edge)
		}
	}
	excluded := map[string]bool{}
	for _, id := range q.ExcludedIDs {
		excluded[id] = true
	}
	remaining := ordered[:0:0]
	for _, edge := range ordered {
		if !excluded[edge.ID] {
			remaining = append(remaining, edge)
		}
	}
	ordered = remaining
	page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	page.Relations = append(page.Relations, ordered[:min(q.Limit, len(ordered))]...)
	if len(ordered) > q.Limit {
		page.NextID = page.Relations[len(page.Relations)-1].ID
	}
	return page, nil
}

type continuedRelevantMeaning struct {
	pagedMeaning
	calls atomic.Int64
}

func (m *continuedRelevantMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.calls.Add(1)
	excluded := map[string]bool{}
	for _, id := range q.ExcludedIDs {
		excluded[id] = true
	}
	remaining := []schemacatalog.DeclaredRelation{}
	for i := 0; i < 13; i++ {
		r := pathRelation()
		r.ID = fmt.Sprintf("software-edge-%02d", i)
		r.Definition.Left.Collection = "assets"
		r.Definition.Right.Collection = fmt.Sprintf("decoy-%02d", i)
		r.Definition.Description = "Software observations"
		if i == 12 {
			r.ID = "software-required-late"
			r.Definition.Right.Collection = "package_inventory"
			r.Definition.Description = "Installed software package inventory"
		}
		if !excluded[r.ID] {
			remaining = append(remaining, r)
		}
	}
	page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	page.Relations = append(page.Relations, remaining[:min(q.Limit, len(remaining))]...)
	if len(remaining) > q.Limit {
		page.NextID = page.Relations[len(page.Relations)-1].ID
	}
	return page, nil
}

func (m *continuedRelevantMeaning) Relation(_ context.Context, _ string, id string) (schemacatalog.DeclaredRelation, error) {
	page, _ := m.Relations(context.Background(), "tenant", schemacatalog.RelationSearch{Collection: "assets", Limit: 100})
	for _, relation := range page.Relations {
		if relation.ID == id {
			return relation, nil
		}
	}
	return schemacatalog.DeclaredRelation{}, ErrMissing
}

func TestRequirementGraphContinuesPastFirstRelevantAdjacencyPage(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	meaning := &continuedRelevantMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	s.options.Meaning = meaning
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	n := newLiteralRequirementNavigation("Which assets have installed software packages?")
	n.Overviews["assets"] = requirementOverview{Collection: "assets", Fields: []requirementField{{Path: `$["assetId"]`, Types: []string{"string"}}}}
	found, edges := false, 0
	err := n.warmGraph(context.Background(), s, "tenant", map[string]int64{"assets": 7}, []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}}, func(in discoveryInspection, _ bool) error {
		edges += len(in.Relations)
		for _, edge := range in.Relations {
			found = found || edge.ID == "software-required-late"
		}
		return nil
	})
	if err != nil || meaning.calls.Load() != 2 || edges != 8 || !found {
		t.Fatal("bounded continuation did not expose the required late relationship", err, meaning.calls.Load(), edges, found)
	}
}

type continuedSharedMeaning struct {
	pagedMeaning
	calls atomic.Int64
}

type deepContinuedMeaning struct {
	pagedMeaning
	calls atomic.Int64
}

func (m *deepContinuedMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.calls.Add(1)
	excluded := map[string]bool{}
	for _, id := range q.ExcludedIDs {
		excluded[id] = true
	}
	remaining := []schemacatalog.DeclaredRelation{}
	for i := 0; i < 61; i++ {
		r := pathRelation()
		r.ID = fmt.Sprintf("software-noise-%02d", i)
		r.Definition.Left.Collection, r.Definition.Right.Collection = "assets", fmt.Sprintf("noise-%02d", i)
		r.Definition.Description = "software observation"
		if !excluded[r.ID] {
			remaining = append(remaining, r)
		}
	}
	target := pathRelation()
	target.ID = "required-eighth-page"
	target.Definition.Left.Collection, target.Definition.Right.Collection = "assets", "package_inventory"
	target.Definition.Description = "installed software package inventory"
	if !excluded[target.ID] {
		remaining = append(remaining, target)
	}
	page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	page.Relations = append(page.Relations, remaining[:min(q.Limit, len(remaining))]...)
	if len(remaining) > q.Limit {
		page.NextID = page.Relations[len(page.Relations)-1].ID
	}
	return page, nil
}

func TestRequirementGraphUsesSharedPageBudgetForDeepNarrowAdjacency(t *testing.T) {
	for roots, want := range map[int]int{0: 2, 1: 8, 2: 8, 3: 5, 4: 4, 5: 3, 6: 2, 8: 2} {
		if got := requirementRelationPagesForRoots(roots); got != want || roots > 0 && got*roots > requirementRelationPageReads {
			t.Fatal("unbounded relationship page allocation", roots, got, want)
		}
	}
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	meaning := &deepContinuedMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	s.options.Meaning = meaning
	var collectionReads atomic.Int64
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		collectionReads.Add(1)
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	n := newLiteralRequirementNavigation("Which assets have installed software packages?")
	n.Overviews["assets"] = requirementOverview{Collection: "assets", Fields: []requirementField{{Path: `$["assetId"]`, Types: []string{"string"}}}}
	found := false
	err := n.warmGraph(context.Background(), s, "tenant", map[string]int64{"assets": 7}, []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}}, func(in discoveryInspection, _ bool) error {
		if len(in.Relations) != 8 || !in.MoreRelations {
			t.Fatal("deep continuation enlarged or misreported the working set", len(in.Relations), in.MoreRelations)
		}
		for _, edge := range in.Relations {
			found = found || edge.ID == "required-eighth-page"
		}
		return nil
	})
	if err != nil || meaning.calls.Load() != 8 || collectionReads.Load() != 8 || !found {
		t.Fatal("fixed metadata budget did not recover the eighth-page edge without over-hydration", err, meaning.calls.Load(), collectionReads.Load(), found)
	}
}

func (m *continuedSharedMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.calls.Add(1)
	if q.Collection != "assets" && q.Collection != "vulnerabilities" {
		return schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}, nil
	}
	excluded := map[string]bool{}
	for _, id := range q.ExcludedIDs {
		excluded[id] = true
	}
	remaining := []schemacatalog.DeclaredRelation{}
	for i := 0; i < 12; i++ {
		r := pathRelation()
		r.ID = fmt.Sprintf("a-%s-relevant-%02d", q.Collection, i)
		r.Definition.Left.Collection, r.Definition.Right.Collection = q.Collection, fmt.Sprintf("%s-noise-%02d", q.Collection, i)
		r.Definition.Description = "assets installed software packages affected by critical vulnerabilities"
		if !excluded[r.ID] {
			remaining = append(remaining, r)
		}
	}
	target := pathRelation()
	target.ID = "z-installed-software"
	target.Definition.Left.Collection, target.Definition.Right.Collection = "assets", "package_inventory"
	if q.Collection == "vulnerabilities" {
		target.ID = "z-package-vulnerabilities"
		target.Definition.Left.Collection, target.Definition.Right.Collection = "vulnerabilities", "package_inventory"
	}
	target.Definition.Description = "assets installed software packages affected by critical vulnerabilities"
	if !excluded[target.ID] {
		remaining = append(remaining, target)
	}
	page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	page.Relations = append(page.Relations, remaining[:min(q.Limit, len(remaining))]...)
	if len(remaining) > q.Limit {
		page.NextID = page.Relations[len(page.Relations)-1].ID
	}
	return page, nil
}

func TestRequirementGraphPromotesSharedBridgeFromContinuationPages(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	meaning := &continuedSharedMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	s.options.Meaning = meaning
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	n := newLiteralRequirementNavigation("Which assets have installed software packages affected by critical vulnerabilities?")
	known := map[string]int64{"assets": 7, "vulnerabilities": 7}
	cards := []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}, {Collection: "vulnerabilities", Generation: 7}}
	n.Pages = []schemacatalog.NavigationPage{{Cards: []schemacatalog.CollectionCard{cards[0]}}, {Cards: []schemacatalog.CollectionCard{cards[1]}}}
	for _, root := range []string{"assets", "vulnerabilities"} {
		n.Overviews[root] = requirementOverview{Collection: root, Fields: []requirementField{{Path: `$["id"]`, Types: []string{"string"}}}}
	}
	edges := []discoveryInspectionEdge{}
	err := n.warmGraph(context.Background(), s, "tenant", known, cards, func(in discoveryInspection, _ bool) error {
		if len(in.Relations) != 8 || !in.MoreRelations {
			t.Fatal("continuation changed the fixed per-root working set", in.Collection, len(in.Relations), in.MoreRelations)
		}
		for _, relation := range in.Relations {
			edges = append(edges, discoveryInspectionEdge{ID: relation.ID, Left: relation.Definition.Left.Collection, Right: relation.Definition.Right.Collection, Bindings: relation.Bindings, Description: relation.Definition.Description})
		}
		return nil
	})
	n.Overviews["package_inventory"] = requirementOverview{Collection: "package_inventory", Fields: []requirementField{{Path: `$["package"]`, Types: []string{"string"}}}}
	paths := requirementPathCards(n.Question, nil, edges, n.Priority, n.Overviews)
	found := false
	for _, card := range paths {
		if len(card.Alternatives) == 1 && len(card.Alternatives[0]) == 2 {
			ids := []string{card.Alternatives[0][0].ID, card.Alternatives[0][1].ID}
			found = slices.Contains(ids, "z-installed-software") && slices.Contains(ids, "z-package-vulnerabilities")
		}
	}
	if err != nil || meaning.calls.Load() != 4 || !found {
		t.Fatal("complete shared path was not recovered from continuation pages", err, meaning.calls.Load(), edges, paths)
	}
}

func (m *highDegreeRelevantMeaning) Relation(ctx context.Context, tenant, id string) (schemacatalog.DeclaredRelation, error) {
	for _, root := range []string{"assets", "vulnerabilities"} {
		page, err := m.Relations(ctx, tenant, schemacatalog.RelationSearch{Collection: root, State: "approved", Limit: 100})
		if err != nil {
			return schemacatalog.DeclaredRelation{}, err
		}
		for _, relation := range page.Relations {
			if relation.ID == id {
				return relation, nil
			}
		}
	}
	return schemacatalog.DeclaredRelation{}, ErrMissing
}

func TestRequirementGraphRetrievesRelevantEdgeBeyondOrdinaryFirstPage(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	meaning := &highDegreeRelevantMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	s.options.Meaning = meaning
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})

	ordinary, err := meaning.Relations(context.Background(), "tenant", schemacatalog.RelationSearch{Collection: "assets", State: "approved", Limit: 8})
	if err != nil || ordinary.NextID == "" {
		t.Fatal("fixture is not a paged high-degree neighborhood", err, ordinary)
	}
	for _, edge := range ordinary.Relations {
		if edge.ID == "z-installed-software" {
			t.Fatal("target unexpectedly appeared on ordinary first page")
		}
	}

	n := newLiteralRequirementNavigation("Which assets have the requested software package installed?")
	n.Overviews["assets"] = requirementOverview{Collection: "assets", Fields: []requirementField{{Path: `$["assetId"]`, Types: []string{"string"}}}}
	known := map[string]int64{"assets": 7}
	found := false
	err = n.warmGraph(context.Background(), s, "tenant", known, []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}}, func(in discoveryInspection, _ bool) error {
		for _, edge := range in.Relations {
			found = found || edge.ID == "z-installed-software"
		}
		if !in.MoreRelations {
			t.Fatal("relevance page was mistaken for complete adjacency")
		}
		return nil
	})
	if err != nil || !meaning.sawRelevantTerms.Load() || !found {
		t.Fatal("late relevant edge was not exposed", err, meaning.sawRelevantTerms.Load(), found)
	}
}

func TestRequirementGraphFormsRelevantTwoHopPathAcrossDenseRoots(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	meaning := &highDegreeRelevantMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	s.options.Meaning = meaning
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})

	n := newLiteralRequirementNavigation("Which vulnerabilities affect installed software packages on assets?")
	n.Pages = []schemacatalog.NavigationPage{{Cards: []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}}}, {Cards: []schemacatalog.CollectionCard{{Collection: "vulnerabilities", Generation: 7}}}}
	for _, root := range []string{"assets", "vulnerabilities"} {
		n.Overviews[root] = requirementOverview{Collection: root, Fields: []requirementField{{Path: `$["id"]`, Types: []string{"string"}}}}
	}
	known := map[string]int64{"assets": 7, "vulnerabilities": 7}
	inspections := []discoveryInspection{}
	err := n.warmGraph(context.Background(), s, "tenant", known, []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}, {Collection: "vulnerabilities", Generation: 7}}, func(in discoveryInspection, _ bool) error {
		inspections = append(inspections, in)
		for _, entry := range in.RelatedCollections {
			known[entry.Collection] = entry.Generation
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	n.Overviews["package_inventory"] = requirementOverview{Collection: "package_inventory", Fields: []requirementField{{Path: `$["packageCPE"]`, Types: []string{"string"}}}}
	edges := []discoveryInspectionEdge{}
	for _, inspection := range inspections {
		for _, relation := range inspection.Relations {
			edges = append(edges, discoveryInspectionEdge{ID: relation.ID, Left: relation.Definition.Left.Collection, Right: relation.Definition.Right.Collection, Bindings: relation.Bindings, Description: relation.Definition.Description})
		}
	}
	cards := requirementPathCards("Which vulnerabilities affect installed software packages on assets?", nil, edges, n.Priority, n.Overviews)
	found := false
	for _, card := range cards {
		collections := map[string]bool{}
		for _, collection := range card.Collections {
			collections[collection.Collection] = true
		}
		if collections["assets"] && collections["package_inventory"] && collections["vulnerabilities"] && len(card.Alternatives) == 1 && len(card.Alternatives[0]) == 2 {
			found = true
		}
	}
	if !meaning.sawRelevantTerms.Load() || !found {
		t.Fatal("dense roots did not expose their shared two-hop path", meaning.sawRelevantTerms.Load(), edges, n.Priority, cards)
	}
}

func TestQuestionHTTPRepeatedlyExecutesDenseTwoHopPathWithoutScope(t *testing.T) {
	ports, _ := questionFixture(t)
	meaning := &highDegreeRelevantMeaning{pagedMeaning: pagedMeaning{revision: 1}}
	calls := 0
	s := questionServer(t, ports, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		text := string(body)
		for _, required := range []string{"candidate_paths", "assets", "package_inventory", "vulnerabilities", "Installed software package observations", "Software package vulnerability observations", `"id":"edge0"`, `"id":"edge8"`} {
			if !strings.Contains(text, required) {
				t.Fatalf("HTTP question dispatch omitted dense two-hop evidence %q: %s", required, text)
			}
		}
		plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "assets", Output: "assets", Mode: "count", Relations: []string{"edge0", "edge8"}})
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"assets", "package_inventory", "vulnerabilities"}, Plan: plan}), nil
	}))
	s.options.Meaning = meaning
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		return schemacatalog.NavigationPage{Cards: []schemacatalog.CollectionCard{{Collection: "assets", Generation: 7}, {Collection: "vulnerabilities", Generation: 7}}, Coverage: "published_schemas_only", SemanticCoverage: "unavailable"}, nil
	})
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	body := `{"question":"How many assets have installed software packages affected by vulnerabilities?","discover":true,"limits":{"rows":100,"bytes":100000}}`
	for i := 0; i < 2; i++ {
		w := request(s, "POST", "/v2/questions", body, nil)
		var out QuestionResult
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		if w.Code != 200 || out.Status != "answered" || out.Result == nil || out.Result.Count != 42 || ports.executions != i+1 || len(out.ExecutedQueries) != 1 ||
			!reflect.DeepEqual(out.ExecutedQueries[0].Plan.Relations, []string{"z-installed-software", "z-package-vulnerabilities"}) || len(out.SelectedRelationships) != 2 {
			t.Fatal("repeated HTTP navigation did not hydrate and execute the same two-hop query", i, w.Code, w.Body.String(), ports.executions)
		}
	}
	if calls != 2 {
		t.Fatal("unexpected model calls for repeated bounded navigation", calls)
	}
}

func TestRequirementGraphDiversifiesPeersWithoutDiscardingAlternativeKeys(t *testing.T) {
	var edges []QuestionRelation
	for i, peer := range []string{"a", "a", "a", "b", "c"} {
		r := questionRelation(pathRelation())
		r.ID = fmt.Sprint(i)
		r.Definition.Left.Collection, r.Definition.Right.Collection = "root", peer
		edges = append(edges, r)
	}
	got := diverseRequirementEdges("root", edges)
	for i, index := range []int{0, 3, 4, 1, 2} {
		if !reflect.DeepEqual(got[i], edges[index]) {
			t.Fatal("changed or lost an observed binding", got)
		}
	}
}

func TestRequirementGraphRootsReserveOutputAlternativesBeforeLateDistractors(t *testing.T) {
	overviews := map[string]requirementOverview{}
	card := func(id, path string) schemacatalog.CollectionCard {
		overviews[id] = requirementOverview{Collection: id, Fields: []requirementField{{Path: path, Types: []string{"string"}}}}
		return schemacatalog.CollectionCard{Collection: id, Generation: 1}
	}
	primary := card("applicants", `$["employeeName"]`)
	archive := card("archive", `$["formerEmployeeName"]`)
	overviews["archive"] = requirementOverview{Collection: "archive", Fields: []requirementField{{Path: `$["formerEmployeeName"]`, Types: []string{"string"}}, {Path: `$["archivedAt"]`, Types: []string{"string"}}}}
	alternative := card("employees", `$["subjectKey"]`)
	pages := []schemacatalog.NavigationPage{{Cards: []schemacatalog.CollectionCard{primary, archive, alternative}}}
	merged := []schemacatalog.CollectionCard{primary}
	for i := 0; i < 12; i++ {
		c := card(fmt.Sprintf("noise%d", i), fmt.Sprintf(`$["noise%d"]`, i))
		pages = append(pages, schemacatalog.NavigationPage{Cards: []schemacatalog.CollectionCard{c}})
		merged = append(merged, c)
	}
	merged = append(merged, alternative)
	roots := requirementGraphRoots("return current employee records, not the former employee archive", nil, pages, merged, overviews, 8)
	if len(roots) != 8 || roots[0] != "applicants" || roots[1] != "employees" {
		t.Fatal("output-source alternative was crowded out", roots)
	}
}

func TestRelationshipTermsPreferRareObservedFieldVocabulary(t *testing.T) {
	n := newLiteralRequirementNavigation("Return current employee records for assigned endpoints in observed inventory with InkEdit recorded present in observed installs, not planned sources")
	if n == nil {
		t.Fatal("literal navigation missing")
	}
	n.Overviews = map[string]requirementOverview{
		"employees": {Collection: "employees", Fields: []requirementField{{Path: `$["employeeName"]`, Types: []string{"string"}}, {Path: `$["subjectKey"]`, Types: []string{"string"}}}},
		"inventory": {Collection: "inventory", Fields: []requirementField{{Path: `$["assignedTo"]`, Types: []string{"string"}}, {Path: `$["assetTag"]`, Types: []string{"string"}}}},
		"installs":  {Collection: "installs", Fields: []requirementField{{Path: `$["observedInstalls"][]["endpointKey"]`, Types: []string{"string"}}, {Path: `$["observedInstalls"][]["present"]`, Types: []string{"boolean"}}}},
		"planned":   {Collection: "planned", Fields: []requirementField{{Path: `$["plannedInstalls"][]["endpointKey"]`, Types: []string{"string"}}}},
	}
	terms := n.relationshipTerms()
	joined := " " + strings.Join(terms, " ") + " "
	for _, want := range []string{" employee ", " assigned ", " observed ", " install "} {
		if !strings.Contains(joined, want) {
			t.Fatal("relationship vocabulary omitted grounded role", want, terms)
		}
	}
	if slices.Contains(terms, "source") {
		t.Fatal("generic ungrounded term displaced relationship evidence", terms)
	}
}

type blockingRequirementMeaning struct {
	pagedMeaning
	started chan struct{}
	active  atomic.Int64
}

func (m *blockingRequirementMeaning) Relations(ctx context.Context, _ string, _ schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.active.Add(1)
	defer m.active.Add(-1)
	m.started <- struct{}{}
	<-ctx.Done()
	return schemacatalog.RelationPage{}, ctx.Err()
}

func TestRequirementGraphParallelReadsBoundedAndDrained(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	m := &blockingRequirementMeaning{pagedMeaning: pagedMeaning{revision: 1}, started: make(chan struct{}, 8)}
	s.options.Meaning = m
	n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"objects"}})
	known := map[string]int64{}
	var cards []schemacatalog.CollectionCard
	for i := 0; i < 8; i++ {
		id := fmt.Sprint(i)
		known[id] = 7
		cards = append(cards, schemacatalog.CollectionCard{Collection: id, Generation: 7})
		n.Overviews[id] = requirementOverview{Collection: id, Fields: []requirementField{{Path: id}}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- n.warmGraph(ctx, s, "tenant", known, cards, func(discoveryInspection, bool) error {
			t.Error("accepted failed staging")
			return nil
		})
	}()
	for i := 0; i < 4; i++ {
		select {
		case <-m.started:
		case <-time.After(time.Second):
			t.Fatal("independent roots did not overlap")
		}
	}
	if m.active.Load() != 4 {
		t.Fatal("metadata concurrency cap", m.active.Load())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil || m.active.Load() != 0 {
			t.Fatal("read leaked past cancellation", err, m.active.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("read cancellation did not drain")
	}
}

func TestRequirementFusionCannotCrowdOutNecessaryConceptRoot(t *testing.T) {
	pages := []schemacatalog.NavigationPage{}
	for i := 0; i < 6; i++ {
		page := schemacatalog.NavigationPage{Coverage: "published_schemas_only"}
		page.Cards = append(page.Cards, schemacatalog.CollectionCard{Collection: fmt.Sprintf("root%d", i), Generation: 1})
		for j := 0; j < 19; j++ {
			page.Cards = append(page.Cards, schemacatalog.CollectionCard{Collection: fmt.Sprintf("broad%02d", j), Generation: 1})
		}
		pages = append(pages, page)
	}
	out, err := mergeRequirementCandidates(pages)
	if err != nil || len(out.Cards) != 20 {
		t.Fatal(err, out)
	}
	for i := 0; i < 6; i++ {
		if out.Cards[i].Collection != fmt.Sprintf("root%d", i) {
			t.Fatal("broad repeated matches displaced a required concept", out.Cards)
		}
	}
}

func (c *requirementTestCatalog) Schema(ctx context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	header, err := c.questionPorts.Schema(ctx, col, after)
	header.Generation = c.generation
	return header, err
}

func (c *requirementTestCatalog) Fields(ctx context.Context, col jsonprofile.Collection, search FieldSearch) (FieldPage, error) {
	page, err := c.questionPorts.Fields(ctx, col, search)
	page.Generation = c.generation
	return page, err
}

func (c *requirementIDCatalog) FieldsByID(_ context.Context, _ jsonprofile.Collection, generation int64, ids []string) (FieldPage, error) {
	c.lookups++
	c.requested = append([]string(nil), ids...)
	wanted := map[string]bool{}
	for _, id := range ids {
		wanted[id] = true
	}
	page := FieldPage{Generation: generation, Source: "private-snapshot", CoverageComplete: true}
	for _, field := range c.questionPorts.page.Fields {
		if wanted[field.ID] {
			field.Examples = nil
			field.Domain = nil
			page.Fields = append(page.Fields, field)
		}
	}
	if len(page.Fields) != len(ids) {
		return FieldPage{}, ErrConflict
	}
	return page, nil
}

func (c *requirementIDCatalog) CurrentFieldsByID(ctx context.Context, col jsonprofile.Collection, ids []string) (FieldPage, error) {
	c.currentLookups++
	return c.FieldsByID(ctx, col, c.generation, ids)
}

func TestRequirementOverviewHydratesSemanticStructuralFieldIDs(t *testing.T) {
	ports, targetID := questionFixture(t)
	s := questionServer(t, ports, nil)
	catalog := &requirementIDCatalog{requirementTestCatalog: &requirementTestCatalog{questionPorts: ports, generation: 7}}
	s.catalog = catalog
	n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"things"}})
	n.Pages = []schemacatalog.NavigationPage{{Coverage: "published_schemas_only", SemanticCoverage: "ready",
		Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7, Matches: []schemacatalog.NavigationMatch{{
			Kind: "semantic", Text: "large exact measurement", FieldIDs: []string{targetID},
		}}}}}}
	if err := n.stage(context.Background(), s, "tenant", map[string]int64{"things": 7}); err != nil {
		t.Fatal(err)
	}
	overview := n.Overviews["things"]
	if catalog.lookups != 1 || !reflect.DeepEqual(catalog.requested, []string{targetID}) ||
		len(overview.Fields) != 1 || overview.Fields[0].Path != `$["n"]` || !overview.MoreFields {
		t.Fatalf("semantic field hydration failed: lookups=%d requested=%v overview=%+v", catalog.lookups, catalog.requested, overview)
	}
	meta := discoveryContext{Question: "large exact measurement", Candidates: n.Pages[0].Cards}
	body, _ := n.wire(meta, map[string]int64{"things": 7}, discoverySchema(map[string]int64{"things": 7}, nil, nil))
	if strings.Contains(string(body), targetID) {
		t.Fatal("stable field identity leaked into scope-selection wire")
	}
}

func TestRequirementOverviewRevalidatesMeaningfulFieldChanges(t *testing.T) {
	for _, change := range []string{"none", "add", "type", "remove"} {
		t.Run(change, func(t *testing.T) {
			ports, _ := questionFixture(t)
			s := questionServer(t, ports, nil)
			catalog := &requirementIDCatalog{requirementTestCatalog: &requirementTestCatalog{questionPorts: ports, generation: 7}}
			s.catalog = catalog
			n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"things"}})
			if err := n.stage(context.Background(), s, "tenant", map[string]int64{"things": 7}); err != nil {
				t.Fatal(err)
			}
			catalog.generation = 8
			switch change {
			case "add":
				ports.page.Fields = append(ports.page.Fields, jsonprofile.Field{ID: strings.Repeat("f", 64), Path: `$["__loadEpoch"]`, Types: map[string]int64{"integer": 1}})
			case "type":
				ports.page.Fields[0].Types = map[string]int64{"string": 1, "boolean": 1}
			case "remove":
				ports.page.Fields = ports.page.Fields[1:]
			}
			known := map[string]int64{"things": 7}
			err := n.checkOverviews(context.Background(), s, "tenant", known)
			unsafe := change == "type" || change == "remove"
			if unsafe && !errors.Is(err, errQuestionSchemaChanged) || !unsafe && err != nil {
				t.Fatal("changed field contract accepted or compatible publication rejected", err)
			}
			if !unsafe && known["things"] != 8 {
				t.Fatal("compatible current generation was not adopted", known)
			}
			if catalog.currentLookups != 1 {
				t.Fatal("overview revalidation did not use one atomic current-field read", catalog.currentLookups)
			}
		})
	}
}

func TestRequirementWorkingSetCanStageNewlyDiscoveredPopulation(t *testing.T) {
	ports, _ := questionFixture(t)
	s := questionServer(t, ports, nil)
	n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"things"}})
	known := map[string]int64{}
	for i := 0; i < 20; i++ {
		known[fmt.Sprintf("a%02d", i)] = 7
	}
	if err := n.stage(context.Background(), s, "tenant", known); err != nil {
		t.Fatal(err)
	}
	known["newly_found"] = 7
	n.focus("newly_found")
	if err := n.stage(context.Background(), s, "tenant", known); err != nil {
		t.Fatal(err)
	}
	if len(n.Overviews) != 20 || n.Overviews["newly_found"].Collection == "" ||
		len(n.Reads) != 21 || n.Observed["a19"].Collection == "" {
		t.Fatal("working-set movement lost new population or old guarded evidence")
	}
}

func TestRequirementWireBoundsDefinitionsWithoutHidingCollections(t *testing.T) {
	n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"objects"}})
	known := map[string]int64{}
	meta := discoveryContext{Version: discoveryVersion, Question: "objects"}
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("a%02d", i)
		known[id] = 1
		o := requirementOverview{Collection: id}
		for j := 0; j < 16; j++ {
			o.Fields = append(o.Fields, requirementField{Path: fmt.Sprintf(`$["field_%d_%d"]`, i, j), Types: []string{"string"}})
		}
		n.Overviews[id] = o
		meta.Candidates = append(meta.Candidates, schemacatalog.CollectionCard{Collection: id, Generation: 1,
			Matches: []schemacatalog.NavigationMatch{{Kind: "field", Path: o.Fields[15].Path, FieldID: "not-needed-for-scope"}}})
	}
	body, _ := n.wire(meta, known, discoverySchema(known, nil, nil))
	var view struct {
		Groups []struct {
			Collections []string           `json:"collections"`
			Fields      []requirementField `json:"fields"`
			More        bool               `json:"more_fields"`
		} `json:"schema_groups"`
		Candidates []schemacatalog.CollectionCard `json:"candidates"`
	}
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatal(err)
	}
	collections, fields, partial := 0, 0, 0
	for _, group := range view.Groups {
		collections += len(group.Collections)
		fields += len(group.Fields)
		if len(group.Fields) < 6 {
			t.Fatal("an early collection starved another's field budget", group.Collections, len(group.Fields))
		}
		if group.More {
			partial += len(group.Collections)
		}
	}
	if collections != 20 || fields != 128 || partial != 20 || len(n.Overviews["a19"].Fields) != 16 {
		t.Fatal(collections, fields, partial)
	}
	if len(view.Candidates[0].Matches) != 1 || len(view.Candidates[19].Matches) != 1 ||
		view.Candidates[19].Matches[0].Path != n.Overviews["a19"].Fields[15].Path ||
		strings.Contains(string(body), "not-needed-for-scope") {
		t.Fatal("duplicate paths retained or off-page retrieval evidence lost", string(body))
	}
}

func requirementProposal(collections []string) []byte {
	raw, _ := json.Marshal(map[string]any{"version": discoveryVersion, "decision": map[string]any{
		"action": "select", "collections": collections}})
	return raw
}

func TestRequirementsDoNotForceExtractorMistakesIntoScope(t *testing.T) {
	n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"observed things", "excluded simulations"}})
	known := map[string]int64{"observed": 1, "simulated": 1}
	_, schema := n.wire(discoveryContext{Question: "observed things, not simulations"}, known, discoverySchema(known, nil, nil))
	raw, _ := json.Marshal(schema)
	if strings.Contains(string(raw), `"bindings"`) || !strings.Contains(requirementScopeInstructions, "fallible search hints") {
		t.Fatal("extractor mistakes promoted to mandatory scope authority")
	}
	if d, ok := decodeDiscovery(requirementProposal([]string{"observed"})); !ok || len(d.Collections) != 1 {
		t.Fatal("original question cannot override extractor")
	}
}

func TestRequirementDiscoveryHandsCompleteScopeToExactPlanner(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprint(retry), func(t *testing.T) {
			ports, _ := questionFixture(t)
			calls, exactCalls := 0, 0
			s := questionServer(t, ports, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				var root map[string]json.RawMessage
				_ = json.Unmarshal(body, &root)
				if root["requirements"] != nil || root["draft_contract"] != nil {
					if !strings.Contains(instructions, "fallible search hints") || root["schema_groups"] == nil ||
						strings.Contains(string(body), "never_send_sample") || strings.Contains(string(body), "private-snapshot") {
						t.Fatal("invalid overview", string(body))
					}
					if retry && calls == 1 {
						return []byte(`{"malformed":true}`), nil
					}
					if retry && root["navigation_feedback"] == nil {
						t.Fatal("invalid response did not return to navigation")
					}
					return requirementProposal([]string{"things"}), nil
				}
				exactCalls++
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
			}))
			s.options.Meaning = &pagedMeaning{revision: 1}
			s.options.IntentPlanner = proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				raw, _ := json.Marshal(retrievalIntentEnvelope{Version: retrievalIntentVersion, Intent: RetrievalIntent{OutputEntity: "things", RequiredEntities: []string{"things"}}})
				return raw, nil
			})
			s.options.Navigation = navigationReaderFunc(func(_ context.Context, tenant string, q schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
				if tenant != "tenant" || !reflect.DeepEqual(q.Terms, []string{"thing"}) {
					t.Fatal(tenant, q)
				}
				return schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable",
					Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7, Matches: []schemacatalog.NavigationMatch{{Kind: "collection", Text: "things"}}}}}, nil
			})
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				t.Fatal("complete scope requested unrelated catalog traversal")
				return schemacatalog.CollectionPage{}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			wantCalls := 2
			if retry {
				wantCalls++
			}
			if w.Code != 200 || ports.executions != 1 || exactCalls != 1 || calls != wantCalls {
				t.Fatal(w.Code, w.Body.String(), calls, exactCalls, ports.executions)
			}
		})
	}
}

func TestRequirementIncompletePlannerHandoffReturnsToNavigation(t *testing.T) {
	ports, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, ports, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		switch calls {
		case 1:
			return requirementProposal([]string{"things"}), nil
		case 2:
			return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context","clarification":"Missing the required intermediate entity."}}`), nil
		case 3:
			if !strings.Contains(string(body), "Missing the required intermediate entity") || (!strings.Contains(string(body), "requirements") && !strings.Contains(string(body), "draft_contract")) {
				t.Fatal("missing requirement did not return to navigation", string(body))
			}
			return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which intermediate population?"}), nil
		default:
			t.Fatal("unbounded retry")
			return nil, nil
		}
	}))
	s.options.Meaning = &pagedMeaning{revision: 1}
	s.options.IntentPlanner = proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		raw, _ := json.Marshal(retrievalIntentEnvelope{Version: retrievalIntentVersion, Intent: RetrievalIntent{OutputEntity: "things", RequiredEntities: []string{"things"}}})
		return raw, nil
	})
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		return schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable",
			Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}}}, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	var out QuestionResult
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	if w.Code != 200 || out.Reason != "ambiguous_request" || calls != 3 || out.Attempts != 3 || ports.executions != 0 {
		t.Fatal(w.Code, w.Body.String(), calls, ports.executions)
	}
}
