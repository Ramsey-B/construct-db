package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type semanticWorkStateStub struct {
	current bool
	active  bool
	err     error
	reads   int
}

func (s *semanticWorkStateStub) SemanticWorkState(context.Context, jsonprofile.Collection, string) (bool, bool, error) {
	s.reads++
	return s.current, s.active, s.err
}

func TestSemanticRelationshipProviderFence(t *testing.T) {
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	fingerprint := strings.Repeat("a", 64)

	for _, test := range []struct {
		name       string
		state      semanticWorkStateStub
		ready      bool
		outcome    backgroundwork.Outcome
		checkpoint string
		ref        string
		err        error
	}{
		{name: "current", state: semanticWorkStateStub{current: true}, ready: true},
		{name: "enrichment active", state: semanticWorkStateStub{current: true, active: true}, outcome: backgroundwork.OutcomeCheckpoint, checkpoint: semanticRelationshipAwaitEnrichment},
		{name: "superseded", state: semanticWorkStateStub{}, outcome: backgroundwork.OutcomeComplete, ref: "superseded_before_model"},
		{name: "removed", state: semanticWorkStateStub{err: schemacatalog.ErrNotFound}, outcome: backgroundwork.OutcomeComplete, ref: "superseded_before_model"},
		{name: "failure", state: semanticWorkStateStub{err: errors.New("state read failed")}, err: errors.New("state read failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := test.state
			result, ready, reads, err := semanticRelationshipReady(context.Background(), &state, collection, fingerprint)
			errMismatch := (err == nil) != (test.err == nil)
			if err != nil && test.err != nil && err.Error() != test.err.Error() {
				errMismatch = true
			}
			if ready != test.ready || reads != 1 || state.reads != 1 || errMismatch || result.Outcome != test.outcome || result.CheckpointRef != test.checkpoint {
				t.Fatalf("unexpected fence result ready=%t reads=%d state_reads=%d result=%+v err=%v", ready, reads, state.reads, result, err)
			}
			if test.ref != "" && (len(result.ResultRefs) != 1 || result.ResultRefs[0] != test.ref) {
				t.Fatalf("unexpected completion refs: %+v", result.ResultRefs)
			}
		})
	}

	result, ready, reads, err := semanticRelationshipReady(context.Background(), struct{}{}, collection, fingerprint)
	if err != nil || !ready || reads != 0 || result.Outcome != 0 {
		t.Fatalf("optional coordinator changed lightweight repository behavior: ready=%t reads=%d result=%+v err=%v", ready, reads, result, err)
	}
}

func TestSemanticRelationshipPageResultIsValid(t *testing.T) {
	checkpoint := semanticRelationshipPageResult(`$["next"]`, []string{"already-durable"})
	if checkpoint.Outcome != backgroundwork.OutcomeCheckpoint || checkpoint.CheckpointRef != `$["next"]` ||
		len(checkpoint.ResultRefs) != 0 || checkpoint.Validate() != nil {
		t.Fatalf("invalid semantic checkpoint: %+v", checkpoint)
	}
	complete := semanticRelationshipPageResult("", []string{"relationship-a"})
	if complete.Outcome != backgroundwork.OutcomeComplete || len(complete.ResultRefs) != 1 ||
		complete.ResultRefs[0] != "relationship-a" || complete.Validate() != nil {
		t.Fatalf("invalid semantic completion: %+v", complete)
	}
}

func TestSemanticSchemasHaveStrictObjectContracts(t *testing.T) {
	for name, schema := range map[string]map[string]any{
		"enrichment":          enrichmentSchema(),
		"relationships":       semanticRelationshipSchema([]semanticRelationshipCollection{{Collection: "left", Generation: 1, Fields: []semanticRelationshipField{{ID: strings.Repeat("a", 64)}}}, {Collection: "right", Generation: 2, Fields: []semanticRelationshipField{{ID: strings.Repeat("b", 64)}}}}),
		"relationship_review": semanticRelationshipReviewSchema([]semanticRelationshipCollection{{Collection: "left", Generation: 1, Fields: []semanticRelationshipField{{ID: strings.Repeat("a", 64)}}}, {Collection: "right", Generation: 2, Fields: []semanticRelationshipField{{ID: strings.Repeat("b", 64)}}}}),
	} {
		t.Run(name, func(t *testing.T) {
			var walk func(any, string)
			walk = func(value any, path string) {
				switch node := value.(type) {
				case map[string]any:
					if _, constrained := node["const"]; constrained && node["type"] == nil {
						t.Fatalf("%s const has no explicit type", path)
					}
					if _, constrained := node["enum"]; constrained && node["type"] == nil {
						t.Fatalf("%s enum has no explicit type", path)
					}
					if properties, ok := node["properties"].(map[string]any); ok {
						required, ok := node["required"].([]string)
						if !ok {
							t.Fatalf("%s object has properties without string required list", path)
						}
						seen := map[string]bool{}
						for _, property := range required {
							seen[property] = true
						}
						for property := range properties {
							if !seen[property] {
								t.Fatalf("%s.%s is optional in a strict object", path, property)
							}
						}
					}
					for key, child := range node {
						walk(child, path+"."+key)
					}
				case []any:
					for i, child := range node {
						walk(child, fmt.Sprintf("%s[%d]", path, i))
					}
				}
			}
			walk(schema, "$")
		})
	}
}

func TestSemanticRelationshipSchemaReusesBoundedFieldVocabulary(t *testing.T) {
	collections := make([]semanticRelationshipCollection, 7)
	first := ""
	for collection := range collections {
		collections[collection] = semanticRelationshipCollection{Collection: fmt.Sprintf("collection_%d", collection), Generation: int64(collection + 1)}
		for field := 0; field < semanticRelationshipFields; field++ {
			id := fmt.Sprintf("%064x", collection*semanticRelationshipFields+field+1)
			if first == "" {
				first = id
			}
			collections[collection].Fields = append(collections[collection].Fields, semanticRelationshipField{ID: id})
		}
	}
	assignSemanticFieldRefs(collections)
	wire, err := json.Marshal(semanticRelationshipSchema(collections))
	prompt, promptErr := json.Marshal(collections)
	if err != nil || promptErr != nil || len(wire) > 64*1024 || strings.Contains(string(wire), first) || strings.Contains(string(prompt), first) || strings.Count(string(wire), "c0_f0") != 1 {
		t.Fatalf("unbounded or leaked schema vocabulary bytes=%d raw_schema=%t raw_prompt=%t handle_occurrences=%d err=%v prompt_err=%v", len(wire), strings.Contains(string(wire), first), strings.Contains(string(prompt), first), strings.Count(string(wire), "c0_f0"), err, promptErr)
	}
}

func TestDecodeSemanticRelationshipsResolvesPromptLocalFieldHandles(t *testing.T) {
	leftID, rightID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	collections := []semanticRelationshipCollection{
		{Collection: "devices", Generation: 1, Fields: []semanticRelationshipField{{ID: leftID, Ref: "c0_f0", Types: []string{"string"}}}},
		{Collection: "groups", Generation: 2, Fields: []semanticRelationshipField{{ID: rightID, Ref: "c1_f0", Types: []string{"string"}}}},
	}
	// Endpoint copies are deliberately reversed. Prompt-local field handles own
	// the binding; the decoder derives the authoritative endpoint generations.
	raw := []byte(`{"version":"semantic-relationship-proposal-v1","decision":{"proposals":[{"definition":{"left":{"collection":"groups","generation":2},"right":{"collection":"devices","generation":1},"pairs":[{"left":null,"right":"c1_f0","type":"string","left_transform":{"operator":"delimiter_prefix_v1","fields":["c0_f0"],"separator":"-","prefix":"","suffix":""},"right_transform":null}],"description":null},"rationale":"Device-name prefix association.","confidence":0.9,"alternatives":[],"counterexamples":[]}]}}`)
	got := decodeSemanticRelationships("tenant", raw, collections)
	if len(got) != 1 || got[0].Definition.Left.Collection != "devices" || got[0].Definition.Left.Generation != 1 || got[0].Definition.Right.Collection != "groups" || got[0].Definition.Right.Generation != 2 || got[0].Definition.Pairs[0].Right != rightID || got[0].Definition.Pairs[0].LeftTransform.Fields[0] != leftID {
		t.Fatalf("prompt handles were not resolved: %+v", got)
	}
}

func TestMirrorDelimiterDefinitionIsBoundedAndUserGrounded(t *testing.T) {
	leftID, rightID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	definition := schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "devices", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "groups", Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: leftID, Type: "string", RightTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{rightID}, Separator: "-"}}},
	}
	mirrored, ok := mirrorDelimiterDefinition(definition)
	if !ok || mirrored.Pairs[0].LeftTransform == nil || mirrored.Pairs[0].LeftTransform.Fields[0] != leftID || mirrored.Pairs[0].Right != rightID || mirrored.Pairs[0].RightTransform != nil {
		t.Fatalf("delimiter alternative was not mirrored: %+v", mirrored)
	}
	generated := []semanticRelationshipCollection{{Collection: "devices", Descriptions: []semanticRelationshipDescription{{Text: "hint", Authority: "generated_hint"}}}, {Collection: "groups"}}
	if userGroundedSemanticRelationship(generated, definition) {
		t.Fatal("generated description authorized deterministic repair")
	}
	generated[0].Descriptions = append(generated[0].Descriptions, semanticRelationshipDescription{Text: "expert context", Authority: "user"})
	if !userGroundedSemanticRelationship(generated, definition) {
		t.Fatal("user-authored description did not ground deterministic repair")
	}
	compound := definition
	compound.Pairs = append(compound.Pairs, compound.Pairs[0])
	if _, ok = mirrorDelimiterDefinition(compound); ok {
		t.Fatal("multi-pair expression received an unbounded mirror repair")
	}
}

func TestUserDescriptionFocusesSemanticPeersWithoutAuthorizingThem(t *testing.T) {
	collections := []semanticRelationshipCollection{
		{Collection: "devices", Descriptions: []semanticRelationshipDescription{{Text: "The prefix of device name relates to device_group_name.", Authority: "user"}}},
		{Collection: "noise", Fields: []semanticRelationshipField{{Path: `$["name"]`}}},
		{Collection: "groups", Fields: []semanticRelationshipField{{Path: `$["device_group_name"]`}}},
		{Collection: "unrelated", Fields: []semanticRelationshipField{{Path: `$["amount"]`}}},
	}
	got := focusSemanticRelationshipCollections(collections, nil)
	if len(got) != 3 || got[0].Collection != "devices" || got[1].Collection != "groups" || got[2].Collection != "noise" {
		t.Fatalf("unexpected guided peers: %+v", got)
	}
	collections[0].Descriptions[0].Authority = "generated_hint"
	if got = focusSemanticRelationshipCollections(collections, nil); len(got) != len(collections) {
		t.Fatal("generated hint narrowed the exploration frontier", got)
	}
}

func TestGuidedRelationshipTermsPrioritizeUserIdentifiers(t *testing.T) {
	fields := []jsonprofile.Field{{Path: `$["specimen_code"]`}}
	descriptions := []semanticRelationshipDescription{
		{Text: "Associate trial_key with the portion before '/' in specimen_code.", Authority: "user"},
		{Text: "generated noise_ref", Authority: "generated_hint"},
	}
	got := guidedRelationshipTerms("biospecimen_observations", fields, descriptions)
	if len(got) != 8 || got[0] != "trial_key" || got[1] != "trial" || got[2] != "key" || got[3] != "specimen_code" || got[4] != "specimen" || got[5] != "code" {
		t.Fatalf("guided terms did not prioritize caller identifiers: %v", got)
	}
	for _, term := range got {
		if term == "noise_ref" {
			t.Fatalf("generated hint received caller navigation priority: %v", got)
		}
	}
}

func TestGuidedRelationshipTermsPreferReferenceAndPeerNouns(t *testing.T) {
	fields := []jsonprofile.Field{{Path: `$["software_vendor"]`}, {Path: `$["product"]`}}
	descriptions := []semanticRelationshipDescription{{
		Text:      "Application inventory. software_vendor is the publisher. Build the package identity dictionary software_key as literal cpe.",
		Authority: "user",
	}}
	got := guidedRelationshipTerms("semantic_software", fields, descriptions)
	want := []string{"software_key", "software", "key", "dictionary", "identity", "software_vendor", "vendor"}
	if len(got) != 8 {
		t.Fatalf("unexpected guided term count: %v", got)
	}
	for i, term := range want {
		if got[i] != term {
			t.Fatalf("relationship reference lost bounded priority: %v", got)
		}
	}
	for _, term := range got {
		if term == "is" || term == "the" {
			t.Fatalf("weak connective consumed guided budget: %v", got)
		}
	}
}

func TestGuidedRelationshipTermsTreatNamedConventionsAsRelationshipSignals(t *testing.T) {
	fields := []jsonprofile.Field{{Path: `$["name"]`}}
	descriptions := []semanticRelationshipDescription{{
		Text:      "The fleet grouping code is the text before '-' in device_group_name.",
		Authority: "user",
	}}
	got := guidedRelationshipTerms("devices", fields, descriptions)
	want := []string{"device_group_name", "device", "group", "name", "code", "grouping"}
	if len(got) != 8 {
		t.Fatalf("unexpected guided term count: %v", got)
	}
	for i, term := range want {
		if got[i] != term {
			t.Fatalf("named convention lost bounded priority: %v", got)
		}
	}
}

func TestGuidedRelationshipFocusedNavigationPrecedesBroadNoise(t *testing.T) {
	terms := guidedRelationshipFocusTerms([]string{"managed", "fleet", "grouping", "code", "assigned", "name", "device_group_name"})
	if strings.Join(terms, ",") != "device_group_name,group,code,assigned" {
		t.Fatal("compound field did not produce bounded exact lookup", terms)
	}
	focused := []schemacatalog.CollectionCard{{Collection: "devices"}, {Collection: "groups"}}
	broad := []schemacatalog.CollectionCard{{Collection: "devices"}, {Collection: "noise-a"}, {Collection: "noise-b"}}
	got := mergeSemanticNavigation(focused, broad, 3)
	if len(got) != 3 || got[0].Collection != "devices" || got[1].Collection != "groups" || got[2].Collection != "noise-a" {
		t.Fatal("focused navigation was not retained ahead of broad noise", got)
	}
	pages := []schemacatalog.CollectionPage{
		{Collections: []schemacatalog.CollectionEntry{{Collection: "groups", Generation: 3}, {Collection: "factory", Generation: 2}}},
		{Collections: []schemacatalog.CollectionEntry{{Collection: "groups", Generation: 3}, {Collection: "lab", Generation: 1}}},
	}
	ranked := rankIndexedSemanticPeers(pages, 3)
	if len(ranked) != 3 || ranked[0].Collection != "groups" || ranked[1].Collection != "factory" || ranked[2].Collection != "lab" {
		t.Fatal("multi-term indexed field evidence was not ranked", ranked)
	}
	if ranked[0].Score != 2 {
		t.Fatal("indexed match count was not carried into later navigation", ranked)
	}
	collections := []semanticRelationshipCollection{
		{Collection: "devices", Descriptions: []semanticRelationshipDescription{{Text: "fleet grouping code assigned name", Authority: "user"}}},
		{Collection: "factory", Fields: []semanticRelationshipField{{Path: `$["machine_code"]`}}},
		{Collection: "groups", Fields: []semanticRelationshipField{{Path: `$["device_group_name"]`}}},
		{Collection: "lab", Fields: []semanticRelationshipField{{Path: `$["cohort_code"]`}}},
	}
	focusedCollections := focusSemanticRelationshipCollections(collections, map[string]int{"factory": 1, "groups": 2, "lab": 1})
	if len(focusedCollections) < 2 || focusedCollections[1].Collection != "groups" {
		t.Fatal("strongest indexed peer was lost during final prompt narrowing", focusedCollections)
	}
}

func TestSemanticProposalCoverageRequiresNamedUserComponents(t *testing.T) {
	plant, machine, reference := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	collections := []semanticRelationshipCollection{
		{Collection: "assets", Fields: []semanticRelationshipField{{ID: plant, Path: `$["plant"]`}, {ID: machine, Path: `$["machine_code"]`}}, Descriptions: []semanticRelationshipDescription{{Text: "Build machine_ref from plant and machine_code.", Authority: "user"}}},
		{Collection: "registry", Fields: []semanticRelationshipField{{ID: reference, Path: `$["machine_ref"]`}}},
	}
	proposal := semanticRelationshipProposal{Definition: schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "assets", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "registry", Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Type: "string", LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{machine}, Separator: ":", Prefix: "urn:north:"}, Right: reference}},
	}}
	if semanticProposalCoverageComplete(collections, []semanticRelationshipProposal{proposal}) {
		t.Fatal("hard-coded prefix silently replaced a user-named field")
	}
	proposal.Definition.Pairs[0].LeftTransform.Fields = []string{plant, machine}
	if !semanticProposalCoverageComplete(collections, []semanticRelationshipProposal{proposal}) {
		t.Fatal("complete user-described construction requested a redundant review")
	}
	collections[0].Descriptions[0].Authority = "generated_hint"
	if !semanticProposalCoverageComplete(collections, nil) {
		t.Fatal("generated hint required a second model call")
	}
}

func TestCompileExplicitUserSemanticRelationships(t *testing.T) {
	plant, machine, reference, cost := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
	collections := []semanticRelationshipCollection{
		{Collection: "assets", Generation: 3, Fields: []semanticRelationshipField{{ID: machine, Path: `$["machine_code"]`}, {ID: plant, Path: `$["plant"]`}, {ID: cost, Path: `$["cost"]`}}, Descriptions: []semanticRelationshipDescription{{Text: "Manufacturing assets and acquisition cost. Registry machine_ref is urn:machine: followed by plant and machine_code separated by ':'.", Authority: "user"}}},
		{Collection: "registry", Generation: 4, Fields: []semanticRelationshipField{{ID: reference, Path: `$["machine_ref"]`}}},
	}
	got := compileUserSemanticRelationships(collections)
	found := false
	for _, proposal := range got {
		pair := proposal.Definition.Pairs[0]
		if pair.LeftTransform != nil && pair.Right == reference && pair.LeftTransform.Operator == schemacatalog.SegmentKeyV1 && pair.LeftTransform.Prefix == "urn:machine:" && pair.LeftTransform.Separator == ":" && len(pair.LeftTransform.Fields) == 2 && pair.LeftTransform.Fields[0] == plant && pair.LeftTransform.Fields[1] == machine {
			found = true
		}
	}
	if !found {
		t.Fatal("explicit user segment construction was not compiled", got)
	}
	for _, proposal := range got {
		pair := proposal.Definition.Pairs[0]
		for _, id := range schemacatalog.KeyFields(pair.Left, pair.LeftTransform) {
			if id == cost {
				t.Fatal("unrelated descriptive field entered constructed key", got)
			}
		}
		for _, id := range schemacatalog.KeyFields(pair.Right, pair.RightTransform) {
			if id == cost {
				t.Fatal("unrelated descriptive field entered constructed key", got)
			}
		}
	}
	collections[0].Descriptions[0].Authority = "generated_hint"
	if got = compileUserSemanticRelationships(collections); len(got) != 0 {
		t.Fatal("generated hint was deterministically compiled", got)
	}
}

func TestDecodeSemanticRelationshipsTypedAndBounded(t *testing.T) {
	deviceName, groupName := strings.Repeat("a", 64), strings.Repeat("b", 64)
	softwareVendor, softwareProduct, cpe := strings.Repeat("c", 64), strings.Repeat("d", 64), strings.Repeat("e", 64)
	collections := []semanticRelationshipCollection{
		{Collection: "devices", Generation: 7, Fields: []semanticRelationshipField{{ID: deviceName, Path: `$["name"]`, Types: []string{"string"}}}},
		{Collection: "groups", Generation: 3, Fields: []semanticRelationshipField{{ID: groupName, Path: `$["displayName"]`, Types: []string{"string"}}}},
		{Collection: "software", Generation: 2, Fields: []semanticRelationshipField{{ID: softwareVendor, Path: `$["vendor"]`, Types: []string{"string"}}, {ID: softwareProduct, Path: `$["product"]`, Types: []string{"string"}}}},
		{Collection: "dictionary", Generation: 9, Fields: []semanticRelationshipField{{ID: cpe, Path: `$["constructedKey"]`, Types: []string{"string"}}}},
	}
	prefix := schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "devices", Generation: 7}, Right: schemacatalog.RelationEndpoint{Collection: "groups", Generation: 3},
		Pairs: []schemacatalog.RelationPair{{Type: "string", LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{deviceName}, Separator: "-"}, Right: groupName}},
	}
	constructed := schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "software", Generation: 2}, Right: schemacatalog.RelationEndpoint{Collection: "dictionary", Generation: 9},
		Pairs: []schemacatalog.RelationPair{{Type: "string", LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{softwareVendor, softwareProduct}, Separator: ":", Prefix: "cpe:/a:"}, Right: cpe}},
	}
	direct := prefix
	direct.Pairs = append([]schemacatalog.RelationPair(nil), prefix.Pairs...)
	direct.Pairs[0] = schemacatalog.RelationPair{Type: "string", Left: deviceName, Right: groupName}
	unknown := prefix
	unknown.Pairs = append([]schemacatalog.RelationPair(nil), prefix.Pairs...)
	unknown.Pairs[0].LeftTransform = &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{strings.Repeat("f", 64)}, Separator: "-"}
	body, _ := json.Marshal(map[string]any{
		"version": semanticRelationshipPrompt,
		"decision": map[string]any{"proposals": []map[string]any{
			{"definition": prefix, "rationale": "The device prefix is a name-based group association, not membership.", "confidence": 0.93, "alternatives": []string{"explicit membership may exist"}, "counterexamples": []string{"similarly named unrelated group"}},
			{"definition": constructed, "rationale": "The supplied components construct the dictionary key.", "confidence": 0.91, "alternatives": []string{}, "counterexamples": []string{"normalization may differ"}},
			{"definition": direct, "rationale": "Direct equality belongs to statistical discovery.", "confidence": 0.99, "alternatives": []string{}, "counterexamples": []string{}},
			{"definition": unknown, "rationale": "Unknown fields cannot escape the bounded prompt.", "confidence": 0.99, "alternatives": []string{}, "counterexamples": []string{}},
		}},
	})
	prefixGot := decodeSemanticRelationships("tenant", body, collections[:2])
	constructedGot := decodeSemanticRelationships("tenant", body, collections[2:])
	if len(prefixGot) != 1 || prefixGot[0].Definition.Pairs[0].LeftTransform.Operator != schemacatalog.DelimiterPrefixV1 || len(constructedGot) != 1 || constructedGot[0].Definition.Pairs[0].LeftTransform.Operator != schemacatalog.SegmentKeyV1 {
		t.Fatalf("typed proposal boundary prefix=%+v constructed=%+v", prefixGot, constructedGot)
	}

	for _, malformed := range [][]byte{
		[]byte(`{"version":"wrong","decision":{"proposals":[]}}`),
		[]byte(`{"version":"semantic-relationship-proposal-v1","decision":{"proposals":[]},"ignored":true}`),
		[]byte(`{"version":"semantic-relationship-proposal-v1","decision":{"proposals":[{},{},{},{},{}]}}`),
		[]byte(`not-json`),
	} {
		if got := decodeSemanticRelationships("tenant", malformed, collections); len(got) != 0 {
			t.Fatal("accepted malformed proposal", string(malformed), got)
		}
	}
}
