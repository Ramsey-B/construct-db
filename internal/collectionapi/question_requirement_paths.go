package collectionapi

import (
	"encoding/json"
	"sort"
	"strings"

	"jsonstorage/internal/schemacatalog"
)

// A path card is a question-shaped copy of already observed metadata. It is not
// executable authority: requirementDraft still resolves edge labels and literal
// fields through relation_overviews/schema_groups, then hydration revalidates the
// selected schema and relationship revisions before execution.
type requirementPathCard struct {
	Collections      []requirementPathCollection `json:"collections"`
	Alternatives     [][]discoveryInspectionEdge `json:"edge_alternatives,omitempty"`
	MoreAlternatives bool                        `json:"more_alternatives,omitempty"`
}

type requirementPathCollection struct {
	Collection       string                `json:"collection"`
	RelevantFields   []requirementField    `json:"relevant_fields,omitempty"`
	Descriptions     []QuestionDescription `json:"scoped_meaning,omitempty"`
	MoreFields       bool                  `json:"more_fields,omitempty"`
	MoreDescriptions bool                  `json:"more_descriptions,omitempty"`
}

type rankedRequirementPath struct {
	nodes []string
	alts  [][]discoveryInspectionEdge
	more  bool
	score float64
	key   string
}

const requirementPathCardLimit = 3
const requirementWidePathCollections = 8

// resolvedRequirementPathCards package server-resolved approved paths without
// asking the model to reconstruct them from a loose edge directory. These paths
// have already passed the bounded catalog traversal; they are still only prompt
// evidence and every selected relation is hydrated/revalidated before execution.
func resolvedRequirementPathCards(paths []QuestionRelationPath, relations []QuestionRelation, overviews map[string]requirementOverview) []requirementPathCard {
	byID := map[string]QuestionRelation{}
	for _, relation := range relations {
		byID[relation.ID] = relation
	}
	wanted := relevantRequirementFields(overviews)
	out := []requirementPathCard{}
	seen := map[string]bool{}
	for _, path := range paths {
		if len(out) == requirementPathCardLimit {
			break
		}
		if len(path.Collections) < 2 || len(path.Relations) != len(path.Collections)-1 {
			continue
		}
		ids := append([]string(nil), path.Collections...)
		sorted := append([]string(nil), ids...)
		sort.Strings(sorted)
		key := strings.Join(sorted, "\x00")
		if seen[key] {
			continue
		}
		card := requirementPathCard{}
		valid := true
		for _, id := range ids {
			overview, ok := overviews[id]
			if !ok {
				valid = false
				break
			}
			card.Collections = append(card.Collections, requirementPathCollection{
				Collection: id, RelevantFields: wanted[id], Descriptions: overview.Descriptions,
				MoreFields: overview.MoreFields, MoreDescriptions: overview.MoreDescriptions,
			})
		}
		alternative := []discoveryInspectionEdge{}
		for _, ref := range path.Relations {
			relation, ok := byID[ref.ID]
			if !ok || relation.Revision != ref.Revision || len(relation.Bindings) == 0 {
				valid = false
				break
			}
			edge := discoveryInspectionEdge{ID: relation.ID, Revision: relation.Revision,
				Left: relation.Definition.Left.Collection, Right: relation.Definition.Right.Collection,
				Bindings: relation.Bindings, Description: relation.Definition.Description,
				Origin: relation.Origin, Mode: relation.Definition.KeyMode}
			if relation.Inference != nil {
				score := relation.Inference.Score
				edge.Score = &score
			}
			alternative = append(alternative, edge)
		}
		if valid && len(alternative) == len(ids)-1 {
			card.Alternatives = [][]discoveryInspectionEdge{alternative}
			out = append(out, card)
			seen[key] = true
		}
	}
	return out
}

// requirementPathCards enumerates direct, two-hop and three-hop hypotheses over the
// already bounded observed graph. It performs no record reads, model calls or
// semantic source selection. Same-population alternatives remain grouped and
// misleading competitors remain eligible cards. Longer or missing paths retain
// the ordinary graph navigation route.
func requirementPathCards(question string, intent *RetrievalIntent, edges []discoveryInspectionEdge, roots []string, overviews map[string]requirementOverview) []requirementPathCard {
	if len(edges) > 32 {
		return nil
	}
	rootRank := map[string]int{}
	orderedRoots := []string{}
	for _, root := range roots {
		if root == "" || overviews[root].Collection == "" {
			continue
		}
		if _, exists := rootRank[root]; exists {
			continue
		}
		rootRank[root] = len(orderedRoots)
		orderedRoots = append(orderedRoots, root)
	}
	if len(orderedRoots) > 8 {
		orderedRoots = orderedRoots[:8]
	}

	groups := map[string]*rankedRequirementPath{}
	add := func(nodes []string, alternative []discoveryInspectionEdge) {
		seen := map[string]bool{}
		clean := make([]string, 0, len(nodes))
		for _, node := range nodes {
			if node == "" || seen[node] || overviews[node].Collection == "" {
				return
			}
			seen[node] = true
			clean = append(clean, node)
		}
		sort.Strings(clean)
		key := strings.Join(clean, "\x00")
		g := groups[key]
		if g == nil {
			g = &rankedRequirementPath{nodes: clean, key: key}
			rootScore := 0.0
			for _, node := range clean {
				if rank, ok := rootRank[node]; ok && rank < 8 {
					rootScore += 1 / float64(rank+1)
				}
			}
			// An extra, merely lexical population must not improve a route just by
			// making it longer. Average the root evidence across the whole path.
			g.score = rootScore / float64(len(clean))
			groups[key] = g
		}
		if len(alternative) == 0 {
			return
		}
		g.alts = append(g.alts, append([]discoveryInspectionEdge(nil), alternative...))
		sort.SliceStable(g.alts, func(i, j int) bool {
			aScore, aKey := requirementAlternativeSemanticRank(question, g.alts[i])
			bScore, bKey := requirementAlternativeSemanticRank(question, g.alts[j])
			if aScore != bScore {
				return aScore > bScore
			}
			aAssociation := requirementAssociationRank(g.alts[i])
			bAssociation := requirementAssociationRank(g.alts[j])
			if aAssociation != bAssociation {
				return aAssociation > bAssociation
			}
			return aKey < bKey
		})
		if len(g.alts) > 1 {
			g.alts = g.alts[:1]
			g.more = true
		}
	}

	incident := map[string]bool{}
	for _, edge := range edges {
		if edge.Left == edge.Right {
			continue
		}
		incident[edge.Left], incident[edge.Right] = true, true
		add([]string{edge.Left, edge.Right}, []discoveryInspectionEdge{edge})
	}
	for i, a := range edges {
		for _, b := range edges[i+1:] {
			if a.ID == b.ID || a.Left == a.Right || b.Left == b.Right {
				continue
			}
			connected := a.Left == b.Left || a.Left == b.Right || a.Right == b.Left || a.Right == b.Right
			if !connected {
				continue
			}
			set := map[string]bool{a.Left: true, a.Right: true, b.Left: true, b.Right: true}
			if len(set) != 3 {
				continue
			}
			nodes := make([]string, 0, 3)
			for node := range set {
				nodes = append(nodes, node)
			}
			add(nodes, []discoveryInspectionEdge{a, b})
		}
	}
	// Four-population questions are common enough that making the model assemble
	// their spanning tree from a loose edge directory is an avoidable accuracy
	// loss. The observed graph is capped at 32 edges, so all 4,960 triples are a
	// small, deterministic metadata-only bound. Require four distinct connected
	// nodes: three edges over four connected nodes are necessarily acyclic. All
	// trees for the same populations are grouped as competing alternatives and
	// ranked by the same question-role and measured-association evidence as the
	// shorter cards.
	for i, a := range edges {
		for j := i + 1; j < len(edges); j++ {
			b := edges[j]
			for k := j + 1; k < len(edges); k++ {
				c := edges[k]
				if a.ID == b.ID || a.ID == c.ID || b.ID == c.ID ||
					a.Left == a.Right || b.Left == b.Right || c.Left == c.Right {
					continue
				}
				nodes := map[string]bool{
					a.Left: true, a.Right: true,
					b.Left: true, b.Right: true,
					c.Left: true, c.Right: true,
				}
				if len(nodes) != 4 || !requirementEdgesConnected([]discoveryInspectionEdge{a, b, c}) {
					continue
				}
				ids := make([]string, 0, 4)
				for node := range nodes {
					ids = append(ids, node)
				}
				add(ids, []discoveryInspectionEdge{a, b, c})
			}
		}
	}
	// Wider questions must not force the model to reconstruct a five-to-eight
	// population tree from an unordered edge directory. Exhaustively enumerating
	// all subsets of 32 observed edges would be the opposite failure, so grow a
	// deterministic beam of connected, acyclic hypotheses. The beam is ranked only
	// from already loaded question/schema/description/association evidence. It does
	// not read records, bless a relationship, or hide the ordinary graph directory.
	// Shorter (one-to-four population) hypotheses above remain exhaustive.
	type widePath struct {
		edges []discoveryInspectionEdge
		nodes map[string]bool
		key   string
	}
	const widePathBeam = 128
	current := make([]widePath, 0, len(edges))
	for _, edge := range edges {
		if edge.Left == edge.Right {
			continue
		}
		current = append(current, widePath{
			edges: []discoveryInspectionEdge{edge},
			nodes: map[string]bool{edge.Left: true, edge.Right: true},
			key:   edge.ID,
		})
	}
	wideScore := func(path widePath) float64 {
		nodes := make([]string, 0, len(path.nodes))
		for node := range path.nodes {
			nodes = append(nodes, node)
		}
		sort.Strings(nodes)
		candidate := &rankedRequirementPath{nodes: nodes, alts: [][]discoveryInspectionEdge{path.edges}}
		relevance, _ := requirementAlternativeRank(question, path.edges)
		score := float64(relevance*2) + requirementAssociationRank(path.edges)
		score += float64(requirementPathMetadataRank(question, candidate, overviews) * 2)
		score += float64(requirementPathCollectionRank(question, candidate) * 5)
		score -= 2 * float64(max(0, len(path.edges)-1))
		score -= float64(len(nodes)) / 20
		// Excluded-source paths remain a separate, strongly demoted tier. The
		// final shared sorter rechecks the same evidence after grouping.
		score -= float64(requirementPathExclusionHits(question, intent, candidate, overviews) * 1000)
		return score
	}
	for edgeCount := 2; edgeCount < requirementWidePathCollections; edgeCount++ {
		nextByKey := map[string]widePath{}
		for _, path := range current {
			used := map[string]bool{}
			for _, edge := range path.edges {
				used[edge.ID] = true
			}
			for _, edge := range edges {
				if used[edge.ID] {
					continue
				}
				left, right := path.nodes[edge.Left], path.nodes[edge.Right]
				// Exactly one endpoint must be new: this retains a connected tree
				// and rejects both cycles and disconnected edge collections.
				if left == right {
					continue
				}
				grown := widePath{nodes: make(map[string]bool, len(path.nodes)+1)}
				for node := range path.nodes {
					grown.nodes[node] = true
				}
				grown.nodes[edge.Left], grown.nodes[edge.Right] = true, true
				grown.edges = append(append([]discoveryInspectionEdge(nil), path.edges...), edge)
				sort.Slice(grown.edges, func(i, j int) bool { return grown.edges[i].ID < grown.edges[j].ID })
				ids := make([]string, len(grown.edges))
				for i := range grown.edges {
					ids[i] = grown.edges[i].ID
				}
				grown.key = strings.Join(ids, "\x00")
				nextByKey[grown.key] = grown
			}
		}
		next := make([]widePath, 0, len(nextByKey))
		for _, path := range nextByKey {
			next = append(next, path)
		}
		sort.Slice(next, func(i, j int) bool {
			a, b := wideScore(next[i]), wideScore(next[j])
			if a != b {
				return a > b
			}
			return next[i].key < next[j].key
		})
		if len(next) > widePathBeam {
			next = next[:widePathBeam]
		}
		if edgeCount >= 4 {
			for _, path := range next {
				nodes := make([]string, 0, len(path.nodes))
				for node := range path.nodes {
					nodes = append(nodes, node)
				}
				add(nodes, path.edges)
			}
		}
		current = next
		if len(current) == 0 {
			break
		}
	}
	// Isolated roots are valid one-collection hypotheses (and are needed for
	// description-guided or ambiguity questions with no join). Connected roots
	// are represented by useful routes rather than redundant singletons.
	for _, root := range orderedRoots {
		if !incident[root] {
			add([]string{root}, nil)
		}
	}

	ranked := make([]*rankedRequirementPath, 0, len(groups))
	for _, g := range groups {
		ranked = append(ranked, g)
	}
	sort.Slice(ranked, func(i, j int) bool {
		iExcluded := requirementPathExclusionHits(question, intent, ranked[i], overviews)
		jExcluded := requirementPathExclusionHits(question, intent, ranked[j], overviews)
		// An explicit source exclusion is a separate ranking tier. It must not
		// be cancelled by a noisy path repeating more positive vocabulary.
		if iExcluded != jExcluded {
			return iExcluded < jExcluded
		}
		iScore, jScore := ranked[i].score, ranked[j].score
		if len(ranked[i].alts) > 0 {
			relevance, _ := requirementAlternativeRank(question, ranked[i].alts[0])
			iScore += float64(relevance * 2)
			iScore += requirementAssociationRank(ranked[i].alts[0])
			// Count each question term once across the complete alternative, then make
			// one new term only narrowly outweigh one attached edge. A generic device/endpoint
			// hit must not make an unnecessary superset outrank a sufficient direct
			// path; routes with additional distinct schema/meaning coverage still win.
			iScore -= 2 * float64(max(0, len(ranked[i].alts[0])-1))
		}
		if len(ranked[j].alts) > 0 {
			relevance, _ := requirementAlternativeRank(question, ranked[j].alts[0])
			jScore += float64(relevance * 2)
			jScore += requirementAssociationRank(ranked[j].alts[0])
			jScore -= 2 * float64(max(0, len(ranked[j].alts[0])-1))
		}
		// Edge bindings explain how populations connect, while scalar schema
		// leaves explain which population can play each requested role. Count
		// each question term once across a path so a larger path cannot win by
		// repeating generic vocabulary. This is retrieval ranking only: every
		// chosen edge is still hydrated and revalidated before execution.
		iScore += float64(requirementPathMetadataRank(question, ranked[i], overviews) * 2)
		jScore += float64(requirementPathMetadataRank(question, ranked[j], overviews) * 2)
		// Entity roles deserve their own evidence channel. A join key named
		// endpointRef can mention "endpoint" without including the endpoint
		// population the question explicitly requires. Readable collection IDs
		// earn this bonus only when the question names them; opaque IDs add zero.
		iScore += float64(requirementPathCollectionRank(question, ranked[i]) * 5)
		jScore += float64(requirementPathCollectionRank(question, ranked[j]) * 5)
		// Source exclusions are retrieval-ranking evidence, never execution
		// authority. A route through "supplier" should lose to an otherwise
		// useful customer route when the user explicitly excludes suppliers.
		iScore -= float64(len(ranked[i].nodes)) / 20
		jScore -= float64(len(ranked[j].nodes)) / 20
		if iScore != jScore {
			return iScore > jScore
		}
		// At equal evidence prefer the shortest sufficient hypothesis. Wider
		// alternatives remain discoverable through the residual graph directory.
		if len(ranked[i].nodes) != len(ranked[j].nodes) {
			return len(ranked[i].nodes) < len(ranked[j].nodes)
		}
		return ranked[i].key < ranked[j].key
	})

	selected := []*rankedRequirementPath{}
	used := map[string]bool{}
	isolatedRoots := []*rankedRequirementPath{}
	connectedAvailable := false
	for _, g := range ranked {
		connectedAvailable = connectedAvailable || len(g.alts) > 0
	}
	// Reserve isolated lexical roots so two indistinguishable populations or a
	// description-only source cannot be crowded out by a dense unrelated graph.
	for _, root := range orderedRoots {
		if incident[root] {
			continue
		}
		if g := groups[root]; g != nil {
			isolatedRoots = append(isolatedRoots, g)
		}
	}
	// Do not pretend a truncated singleton list resolves source ambiguity when
	// there is no relationship route to show. In a mixed working set, however,
	// noisy isolated lexical hits must not erase every bounded connected path;
	// the complete candidate/schema dictionaries still preserve those populations.
	suppressIsolated := len(isolatedRoots) > requirementPathCardLimit && connectedAvailable
	if len(isolatedRoots) > requirementPathCardLimit && !connectedAvailable {
		return nil
	}
	if !suppressIsolated {
		for _, g := range isolatedRoots {
			if !used[g.key] {
				selected = append(selected, g)
				used[g.key] = true
			}
		}
	}
	for _, g := range ranked {
		if len(selected) == requirementPathCardLimit {
			break
		}
		if suppressIsolated && len(g.alts) == 0 {
			continue
		}
		if !used[g.key] {
			selected = append(selected, g)
			used[g.key] = true
		}
	}

	wanted := relevantRequirementFields(overviews)
	out := make([]requirementPathCard, 0, len(selected))
	for _, g := range selected {
		card := requirementPathCard{Alternatives: g.alts, MoreAlternatives: g.more}
		for _, id := range g.nodes {
			overview := overviews[id]
			card.Collections = append(card.Collections, requirementPathCollection{
				Collection: id, RelevantFields: wanted[id], Descriptions: overview.Descriptions,
				MoreFields: overview.MoreFields, MoreDescriptions: overview.MoreDescriptions,
			})
		}
		out = append(out, card)
	}
	return out
}

func requirementEdgesConnected(edges []discoveryInspectionEdge) bool {
	if len(edges) == 0 {
		return false
	}
	adjacency := map[string][]string{}
	for _, edge := range edges {
		adjacency[edge.Left] = append(adjacency[edge.Left], edge.Right)
		adjacency[edge.Right] = append(adjacency[edge.Right], edge.Left)
	}
	seen := map[string]bool{}
	queue := []string{edges[0].Left}
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		if seen[node] {
			continue
		}
		seen[node] = true
		queue = append(queue, adjacency[node]...)
	}
	return len(seen) == len(adjacency)
}

func requirementPathExclusionHits(question string, intent *RetrievalIntent, path *rankedRequirementPath, overviews map[string]requirementOverview) int {
	exclusions := literalSourceExclusions(question)
	if intent != nil {
		exclusions = append(exclusions, intent.SourceExclusions...)
	}
	if len(exclusions) == 0 {
		return 0
	}
	parts := []string{}
	for _, node := range path.nodes {
		raw, _ := json.Marshal(overviews[node])
		parts = append(parts, string(raw))
	}
	for _, alternative := range path.alts {
		raw, _ := json.Marshal(alternative)
		parts = append(parts, string(raw))
	}
	text := strings.ToLower(strings.Join(parts, " "))
	hits := 0
	seen := map[string]bool{}
	for _, exclusion := range exclusions {
		for _, alternative := range strings.Split(strings.ToLower(exclusion), " or ") {
			terms := retrievalPhraseTerms([]string{alternative})
			if len(terms) > 1 {
				filtered := terms[:0]
				for _, term := range terms {
					switch term {
					case "record", "source", "archive":
						continue
					}
					filtered = append(filtered, term)
				}
				if len(filtered) > 0 {
					terms = filtered
				}
			}
			key := strings.Join(terms, "\x00")
			matched := len(terms) > 0 && !seen[key]
			for _, term := range terms {
				matched = matched && strings.Contains(text, strings.ToLower(term))
			}
			if matched {
				hits++
				seen[key] = true
			}
		}
	}
	return hits
}

// literalSourceExclusions recognizes only explicit source-selection language.
// A generic entity predicate such as "devices not compliant" must not demote
// the collection that contains compliance fields. The exact exclusion planner
// remains responsible for execution semantics; these terms only rank cards.
func literalSourceExclusions(question string) []string {
	lower := strings.ToLower(question)
	out := []string{}
	for offset := 0; ; {
		rel := strings.Index(lower[offset:], " not ")
		if rel < 0 {
			break
		}
		start := offset + rel + len(" not ")
		end := len(lower)
		for _, separator := range []string{".", "?", ";", "!"} {
			if at := strings.Index(lower[start:], separator); at >= 0 && start+at < end {
				end = start + at
			}
		}
		clause := strings.TrimSpace(lower[start:end])
		prefix := lower[max(0, offset+rel-96) : offset+rel]
		sourceLanguage := strings.Contains(prefix, "use")
		for _, marker := range []string{"source", "record", "archive", "planned", "simulation", "staging"} {
			sourceLanguage = sourceLanguage || strings.Contains(clause, marker)
		}
		if sourceLanguage && clause != "" {
			out = append(out, clause)
		}
		offset = end
		if offset >= len(lower) {
			break
		}
	}
	return out
}

func requirementAlternativeRank(question string, edges []discoveryInspectionEdge) (int, string) {
	raw, _ := json.Marshal(edges)
	text := strings.ToLower(string(raw))
	score := 0
	for _, term := range retrievalPhraseTerms([]string{question}) {
		if strings.Contains(text, strings.ToLower(term)) {
			score++
		}
	}
	ids := make([]string, 0, len(edges))
	for _, edge := range edges {
		ids = append(ids, edge.ID)
	}
	return score, strings.Join(ids, "\x00")
}

// requirementAlternativeSemanticRank compares competing edge sets over the same
// populations. Endpoint names cannot distinguish those alternatives and would
// drown out the literal join bindings that can.
func requirementAlternativeSemanticRank(question string, edges []discoveryInspectionEdge) (int, string) {
	// Population names are scored separately by requirementPathCollectionRank.
	// Repeating them here makes every spanning tree over the same nodes appear
	// semantically identical and lets a stronger but irrelevant shortcut win on
	// association score alone. Relationship semantics come from the declared/
	// inferred description, literal bindings and array/transform mode; IDs and
	// endpoint names are navigation identities, not meaning.
	type semanticEdge struct {
		Bindings    []schemacatalog.RelationBinding `json:"bindings"`
		Description string                          `json:"description,omitempty"`
		Mode        string                          `json:"mode,omitempty"`
	}
	semantic := make([]semanticEdge, 0, len(edges))
	for _, edge := range edges {
		semantic = append(semantic, semanticEdge{Bindings: edge.Bindings, Description: edge.Description, Mode: edge.Mode})
	}
	raw, _ := json.Marshal(semantic)
	text := strings.ToLower(string(raw))
	score := 0
	for _, term := range retrievalPhraseTerms([]string{question}) {
		if strings.Contains(text, strings.ToLower(term)) {
			score++
		}
	}
	ids := make([]string, 0, len(edges))
	for _, edge := range edges {
		ids = append(ids, edge.ID)
	}
	return score, strings.Join(ids, "\x00")
}

// requirementAssociationRank is a soft tie-breaker over measured evidence already
// attached to an observed path. Scores are not probabilities and never authorize a
// join; unknown scores contribute no preference. Averaging prevents longer paths
// from winning merely because they contain more edges.
func requirementAssociationRank(edges []discoveryInspectionEdge) float64 {
	total := 0.0
	known := 0
	for _, edge := range edges {
		if edge.Score != nil {
			total += *edge.Score
			known++
		}
	}
	if known == 0 {
		return 0
	}
	return total / float64(known)
}

// requirementPathMetadataRank measures question vocabulary coverage across the
// bounded schema/meaning already loaded for a candidate path. It does not inspect
// values, infer identities or hide alternatives. A term is counted at most once
// for the whole path, which favors role-complete paths without rewarding repeated
// noisy fields such as status or id.
func requirementPathMetadataRank(question string, path *rankedRequirementPath, overviews map[string]requirementOverview) int {
	parts := make([]string, 0, len(path.nodes))
	for _, node := range path.nodes {
		overview := overviews[node]
		// Collection-role coverage is scored separately. Keep this channel about
		// observed fields and scoped meaning so a key named endpointRef cannot stand
		// in for an explicitly requested endpoint population.
		overview.Collection = ""
		raw, _ := json.Marshal(overview)
		parts = append(parts, strings.ToLower(string(raw)))
	}
	text := strings.Join(parts, " ")
	seen := map[string]bool{}
	score := 0
	for _, term := range retrievalPhraseTerms([]string{question}) {
		term = strings.ToLower(term)
		if term != "" && !seen[term] && strings.Contains(text, term) {
			seen[term] = true
			score++
		}
	}
	return score
}

func requirementPathCollectionRank(question string, path *rankedRequirementPath) int {
	text := strings.ToLower(strings.Join(path.nodes, " "))
	seen := map[string]bool{}
	score := 0
	for _, term := range retrievalPhraseTerms([]string{question}) {
		term = strings.ToLower(term)
		if term != "" && !seen[term] && strings.Contains(text, term) {
			seen[term] = true
			score++
		}
	}
	return score
}

func relevantRequirementFields(overviews map[string]requirementOverview) map[string][]requirementField {
	out := map[string][]requirementField{}
	for id, overview := range overviews {
		for _, field := range overview.Fields {
			// A literal value such as "InkEdit" cannot retrieve a field named
			// packageTitle from schema vocabulary alone. The overview is already
			// a bounded, paginated schema page, so retain all of its scalar leaves
			// on a shortlisted path. more_fields still directs wider navigation.
			if queryableRequirementField(field) {
				out[id] = append(out[id], field)
			}
		}
	}
	return out
}

func queryableRequirementField(field requirementField) bool {
	for _, typ := range field.Types {
		switch typ {
		case "string", "number", "integer", "boolean":
			return true
		}
	}
	return false
}
