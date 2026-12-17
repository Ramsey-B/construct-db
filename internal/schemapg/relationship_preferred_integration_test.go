package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

// Listing fixture only, not executable record evidence. Use the real trusted
// policy/fence filters and both endpoint directions, including a late-sorting
// needed peer hidden behind unrelated opaque IDs in an ordinary first page.
func TestRelationshipPreferredPeersPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ns := fmt.Sprintf("preferred-peers-%d", time.Now().UnixNano())
	r, _ := New(db, ns)
	if err := r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), `DELETE FROM json_schema.automatic_relationships WHERE namespace=$1`, ns)
	defer db.ExecContext(context.Background(), `DELETE FROM json_schema.meaning WHERE namespace=$1`, ns)
	defer db.ExecContext(context.Background(), `DELETE FROM json_schema.declaration_fences WHERE namespace=$1`, ns)
	seed := func(id, left, right, policy string) {
		payload, _ := json.Marshal(map[string]any{"state": "system_inferred", "evidence": map[string]any{
			"definition": map[string]any{"left": map[string]any{"collection": left}, "right": map[string]any{"collection": right}, "description": id},
			"inference":  map[string]any{"policy_digest": policy},
		}})
		_, err := db.ExecContext(ctx, `INSERT INTO json_schema.automatic_relationships(scope,namespace,tenant,id,revision,state,input_revision,payload)
VALUES($1,$2,'t',$3,1,'system_inferred','fixture',$4)`, r.discoveryScope("t"), ns, id, payload)
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 60; i++ {
		seed(fmt.Sprintf("a%02d", i), "root", fmt.Sprintf("noise%d", i), "accepted")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO json_schema.automatic_relationships(scope,namespace,tenant,id,revision,state,input_revision,payload)
SELECT $1,$2,'t','unrelated-'||i,1,'system_inferred','fixture',
jsonb_build_object('state','system_inferred','evidence',jsonb_build_object(
 'definition',jsonb_build_object('left',jsonb_build_object('collection','left-'||i),'right',jsonb_build_object('collection','right-'||i)),
 'inference',jsonb_build_object('policy_digest','accepted')))
FROM generate_series(1,512) i`, r.discoveryScope("t"), ns); err != nil {
		t.Fatal(err)
	}
	seed("z-left", "root", "wanted", "accepted")
	seed("z-right", "other-wanted", "root", "accepted")
	seed("z-relevant", "root", "term-peer", "accepted")
	seed("z-wrong-policy", "root", "wanted", "other")
	seed("z-fenced", "root", "human-peer", "accepted")
	seed("zz-human", "root", "wanted", "accepted") // explicit same-ID mapping must win
	d := schemacatalog.DeclaredRelation{ID: "zz-human", State: "approved", Actor: "test",
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: "root", Generation: 1},
			Right: schemacatalog.RelationEndpoint{Collection: "human-peer", Generation: 1},
			Pairs: []schemacatalog.RelationPair{{Left: strings.Repeat("a", 64), Right: strings.Repeat("b", 64), Type: "string"}},
		},
		Bindings: []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"owner"}, Type: "string"}}},
	}
	if _, err := r.SaveRelation(ctx, "t", 0, d); err != nil {
		t.Fatal(err)
	}
	policy := "accepted"
	q := schemacatalog.RelationSearch{Collection: "root", State: "approved", Limit: 4, InferredPolicyDigest: &policy}
	page, err := r.SearchRelations(ctx, "t", q)
	if err != nil || len(page.Relations) != 4 || page.Relations[0].ID != "a00" {
		t.Fatal("ordinary listing changed", page, err)
	}
	q.PreferredPeers = []string{"wanted", "other-wanted", "human-peer"}
	page, err = r.SearchRelations(ctx, "t", q)
	got := []string{}
	for _, edge := range page.Relations {
		got = append(got, edge.ID)
	}
	if err != nil || !reflect.DeepEqual(got, []string{"z-left", "z-right", "zz-human", "a00"}) || page.NextID == "" {
		t.Fatal("preferred peers lost authority filters, general neighbors or partial coverage", got, page.NextID, err)
	}
	relevant := q
	relevant.PreferredPeers = nil
	relevant.RelevantTerms = []string{"relevant"}
	page, err = r.SearchRelations(ctx, "t", relevant)
	got = got[:0]
	for _, edge := range page.Relations {
		got = append(got, edge.ID)
	}
	if err != nil || !reflect.DeepEqual(got, []string{"z-relevant", "a00", "a01", "a02"}) || page.NextID == "" {
		t.Fatal("literal relevance did not expose a late edge while retaining the ordinary page", got, page.NextID, err)
	}
	relevant.ExcludedIDs = append([]string(nil), got...)
	page, err = r.SearchRelations(ctx, "t", relevant)
	got = got[:0]
	for _, edge := range page.Relations {
		got = append(got, edge.ID)
	}
	if err != nil || !reflect.DeepEqual(got, []string{"a03", "a04", "a05", "a06"}) || page.NextID == "" {
		t.Fatal("relevance continuation repeated or skipped unseen adjacency", got, page.NextID, err)
	}
	deep := relevant
	deep.Limit = 8
	deep.ExcludedIDs = nil
	deepSeen := map[string]bool{}
	for attempt := 0; attempt < 8; attempt++ {
		page, err = r.SearchRelations(ctx, "t", deep)
		if err != nil || len(page.Relations) != 8 {
			t.Fatal("deep relevance continuation stopped before the eighth page", attempt+1, len(page.Relations), err)
		}
		for _, edge := range page.Relations {
			if deepSeen[edge.ID] {
				t.Fatal("deep relevance continuation repeated an edge", attempt+1, edge.ID)
			}
			deepSeen[edge.ID] = true
			deep.ExcludedIDs = append(deep.ExcludedIDs, edge.ID)
		}
	}
	if len(deepSeen) != 64 || !deepSeen["a59"] || !deepSeen["z-relevant"] || !deepSeen["zz-human"] {
		t.Fatal("deep relevance continuation skipped indexed adjacency", len(deepSeen), deepSeen["a59"], deepSeen["z-relevant"], deepSeen["zz-human"])
	}
	// Association strength is a retrieval tie-breaker, not authority. Prove that
	// an equally worded strong edge beyond the first 64 ID-ordered neighbors can
	// be nominated directly from the indexed endpoint adjacency.
	ranked := make([]schemacatalog.AutomaticRelationshipRecord, 81)
	for i := range ranked {
		definition := schemacatalog.RelationDefinition{
			Left:        schemacatalog.RelationEndpoint{Collection: "rankroot", Generation: 1},
			Right:       schemacatalog.RelationEndpoint{Collection: fmt.Sprintf("rankpeer%02d", i), Generation: 1},
			Pairs:       []schemacatalog.RelationPair{{Left: strings.Repeat("c", 64), Right: strings.Repeat("d", 64), Type: "string"}},
			Description: "installed software package inventory",
		}
		support := &schemacatalog.InferredSupport{
			Policy: "rank-policy", PolicyDigest: strings.Repeat("0", 64), Version: schemacatalog.InferredRelationshipVersion,
			Score: 0.2, MinimumScore: 0.1,
			Features:    schemacatalog.InferredFeatures{Version: schemacatalog.InferredRelationshipVersion, KeyType: "string", MatchedKeys: 1},
			Measurement: schemacatalog.RelationshipMeasurement{LeftSource: "left-cut", RightSource: fmt.Sprintf("right-cut-%02d", i)},
			Meaning:     "statistical_association_not_identity_guarantee",
		}
		evidence := schemacatalog.AutomaticRelationshipEvidence{Kind: schemacatalog.AutomaticDirect, Definition: definition, Inference: support, SemanticStatus: "compatible", Current: true}
		id, idErr := schemacatalog.AutomaticRelationshipID("t", evidence)
		if idErr != nil {
			t.Fatal(idErr)
		}
		ranked[i] = schemacatalog.AutomaticRelationshipRecord{
			ID: id, Revision: 1, State: schemacatalog.AutomaticInferredState, InputRevision: "rank-fixture",
			Evidence: evidence, Decision: schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticUse, Direction: "bidirectional"},
			Bindings: []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"package"}, Type: "string"}}},
		}
	}
	target := 0
	for i := range ranked {
		if ranked[i].ID > ranked[target].ID {
			target = i
		}
	}
	ranked[target].Evidence.Inference.Score = 0.95
	for _, record := range ranked {
		if err := record.Validate("t"); err != nil {
			t.Fatal("invalid ranked relationship fixture", record.ID, err)
		}
		payload, marshalErr := json.Marshal(record)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO json_schema.automatic_relationships(scope,namespace,tenant,id,revision,state,input_revision,payload)
VALUES($1,$2,'t',$3,1,'system_inferred','rank-fixture',$4)`, r.discoveryScope("t"), ns, record.ID, payload); err != nil {
			t.Fatal(err)
		}
	}
	rankPolicy := strings.Repeat("0", 64)
	rankedPage, err := r.SearchRelations(ctx, "t", schemacatalog.RelationSearch{Collection: "rankroot", State: "approved", Limit: 8, RelevantTerms: []string{"installed", "software", "package"}, InferredPolicyDigest: &rankPolicy})
	if err != nil || len(rankedPage.Relations) != 8 || rankedPage.Relations[0].ID != ranked[target].ID || rankedPage.Relations[0].Inference == nil || rankedPage.Relations[0].Inference.Score != 0.95 {
		t.Fatal("association-ranked adjacency did not recover the strongest edge beyond the first 64 IDs", target, ranked[target].ID, rankedPage, err)
	}
	if _, err = db.ExecContext(ctx, `ANALYZE json_schema.automatic_relationships`); err != nil {
		t.Fatal(err)
	}
	for _, explain := range []struct {
		name          string
		peers, terms  []string
		bothEndpoints bool
	}{{"exact-peer", q.PreferredPeers, nil, false}, {"literal-relevance", nil, relevant.RelevantTerms, true}} {
		rows, explainErr := db.QueryContext(ctx, "EXPLAIN (ANALYZE,BUFFERS,FORMAT TEXT) "+executableRelationshipSearchSQL,
			r.discoveryScope("t"), ns, "t", "root", "", 5, []string{policy}, explain.peers, explain.terms, nil)
		if explainErr != nil {
			t.Fatal(explain.name, explainErr)
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if scanErr := rows.Scan(&line); scanErr != nil {
				rows.Close()
				t.Fatal(explain.name, scanErr)
			}
			plan.WriteString(line + "\n")
		}
		explainErr = rows.Err()
		rows.Close()
		if explainErr != nil {
			t.Fatal(explain.name, explainErr)
		}
		for _, name := range []string{"automatic_relationships_pkey"} {
			if !strings.Contains(plan.String(), name) {
				t.Fatalf("%s missing bounded endpoint seek %s:\n%s", explain.name, name, plan.String())
			}
		}
		leftSeek := strings.Contains(plan.String(), "automatic_relationships_left_rank_v4")
		rightSeek := strings.Contains(plan.String(), "automatic_relationships_right_rank_v4")
		if !leftSeek && !rightSeek || explain.bothEndpoints && (!leftSeek || !rightSeek) {
			t.Fatalf("%s lost bounded adjacency seeks (left=%t right=%t):\n%s", explain.name, leftSeek, rightSeek, plan.String())
		}
		t.Log(explain.name + " executable neighbor access plan:\n" + plan.String())
	}
	for _, mode := range []string{"tenant", "policy", "cursor", "self", "duplicate", "duplicate-exclusion", "bad-exclusion", "too-many-exclusions"} {
		request := q
		tenant := "t"
		switch mode {
		case "tenant":
			tenant = "other"
		case "policy":
			disabled := ""
			request.InferredPolicyDigest = &disabled
		case "cursor":
			request.AfterID = "a00"
		case "self":
			request.PreferredPeers = []string{"root"}
		case "duplicate":
			request.PreferredPeers = []string{"wanted", "wanted"}
		case "duplicate-exclusion":
			request.ExcludedIDs = []string{"a00", "a00"}
		case "bad-exclusion":
			request.ExcludedIDs = []string{"not a valid id"}
		case "too-many-exclusions":
			for i := 0; i < 65; i++ {
				request.ExcludedIDs = append(request.ExcludedIDs, fmt.Sprintf("excluded-%02d", i))
			}
		}
		page, err := r.SearchRelations(ctx, tenant, request)
		if mode == "tenant" && (err != nil || len(page.Relations) != 0) ||
			mode == "policy" && (err != nil || len(page.Relations) != 1 || page.Relations[0].ID != "zz-human") ||
			(mode == "cursor" || mode == "self" || mode == "duplicate" || mode == "duplicate-exclusion" || mode == "bad-exclusion" || mode == "too-many-exclusions") && err == nil {
			t.Fatal(mode, page, err)
		}
	}
}
