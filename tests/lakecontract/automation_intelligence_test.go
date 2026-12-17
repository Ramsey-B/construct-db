package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeAutomationIntelligence(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var current string
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: lakeProposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		var envelope struct {
			Version  string                          `json:"version"`
			Searches []collectionapi.DiscoverySearch `json:"searches"`
		}
		if json.Unmarshal(body, &envelope) != nil {
			return nil, fmt.Errorf("invalid automation metadata")
		}
		if envelope.Version == "collection-enrichment-v1" {
			return json.Marshal(map[string]any{
				"version":  "collection-enrichment-v1",
				"decision": map[string]any{"description": "Generated retrieval hint", "aliases": []string{"hint"}},
			})
		}
		if envelope.Version == "semantic-relationship-proposal-v1" {
			return json.Marshal(map[string]any{
				"version": envelope.Version, "decision": map[string]any{"proposals": []any{}},
			})
		}
		if envelope.Version != "collection-discovery-v1" {
			return nil, fmt.Errorf("unexpected planner version %s", envelope.Version)
		}
		known := map[string]bool{}
		for _, search := range envelope.Searches {
			for _, col := range search.Page.Collections {
				known[col.Collection] = true
			}
		}
		decision := map[string]any{"action": "search", "search": map[string]any{"exact_collection": "devices", "limit": 1}}
		switch {
		case current == "atp" && known["devices"] && known["groups"]:
			decision = map[string]any{"action": "find_path", "from": "devices", "to": "groups"}
		case current == "atp" && known["devices"]:
			decision = map[string]any{"action": "search", "search": map[string]any{"exact_collection": "groups", "limit": 1}}
		}
		return json.Marshal(map[string]any{"version": envelope.Version, "decision": decision})
	})}
	h.open()
	defer h.close()
	handlers, err := lakerecords.AutomationHandlers(h.ports, h.repo, h.planner)
	if err != nil {
		t.Fatal(err)
	}
	runner := backgroundwork.Runner{
		Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{
			WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128,
			OutputBytes: 256 << 10, ModelCalls: 8, InputTokens: 50_000, OutputTokens: 8_000,
		},
		Lease: time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second,
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	defer func() {
		runCancel()
		select {
		case <-runDone:
		case <-time.After(20 * time.Second):
			t.Error("automation runner did not stop")
		}
	}()
	uuidAt := func(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
	writeAll := func(col string, docs map[string]string) collectionapi.Schema {
		t.Helper()
		after := []collectionapi.After{}
		for id, raw := range docs {
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		return h.ready("primary", col, after)
	}
	users, devices := map[string]string{}, map[string]string{}
	for i := 1; i <= 8; i++ {
		id := uuidAt(i)
		users[fmt.Sprintf("u%d", i)] = fmt.Sprintf(`{"id":%q,"name":"user-%d"}`, id, i)
		devices[fmt.Sprintf("d%d", i)] = fmt.Sprintf(`{"owner_id":%q,"name":"ATP-%d"}`, id, i)
	}
	writeAll("users", users)
	deviceGen := writeAll("devices", devices)
	software, vulns := map[string]string{}, map[string]string{}
	for i := 1; i <= 8; i++ {
		version := fmt.Sprintf("1.%d", i)
		software[fmt.Sprintf("s%d", i)] = fmt.Sprintf(`{"vendor":"acme","product":"db","version":%q}`, version)
		vulns[fmt.Sprintf("v%d", i)] = fmt.Sprintf(`{"cpe":"cpe:acme:db:%s"}`, version)
	}
	softwareGen := writeAll("software_inventory", software)
	vulnGen := writeAll("vulnerabilities", vulns)
	audit, jobs := map[string]string{}, map[string]string{}
	for i := 1; i <= 8; i++ {
		audit[fmt.Sprintf("a%d", i)] = fmt.Sprintf(`{"request_id":%q}`, uuidAt(100+i))
		jobs[fmt.Sprintf("j%d", i)] = fmt.Sprintf(`{"id":%q}`, uuidAt(200+i))
	}
	audit["a1"] = fmt.Sprintf(`{"request_id":%q}`, uuidAt(1))
	jobs["j1"] = fmt.Sprintf(`{"id":%q}`, uuidAt(1))
	auditGen := writeAll("audit_events", audit)
	jobGen := writeAll("jobs", jobs)
	groupGen := writeAll("groups", map[string]string{"g1": `{"name":"ATP"}`})
	fields := func(col string, gen collectionapi.Schema) map[string]string {
		out := map[string]string{}
		for _, field := range h.fields("primary", col, gen) {
			out[field.Path] = field.ID
		}
		return out
	}
	softwareFields, vulnFields := fields("software_inventory", softwareGen), fields("vulnerabilities", vulnGen)
	deviceFields, groupFields := fields("devices", deviceGen), fields("groups", groupGen)
	auditFields, jobFields := fields("audit_events", auditGen), fields("jobs", jobGen)
	if _, err := h.ports.ScheduleAutomaticRelationship(context.Background(), "acceptance-primary", softwareGen.Source+"|"+vulnGen.Source, schemacatalog.AutomaticRelationshipEvidence{
		Kind: schemacatalog.AutomaticConstructed, SemanticStatus: "compatible",
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: "software_inventory", Generation: softwareGen.Generation},
			Right: schemacatalog.RelationEndpoint{Collection: "vulnerabilities", Generation: vulnGen.Generation},
			Pairs: []schemacatalog.RelationPair{{
				Type: "string", Right: vulnFields[`$["cpe"]`],
				LeftTransform: &schemacatalog.KeyTransform{
					Operator:  schemacatalog.SegmentKeyV1,
					Fields:    []string{softwareFields[`$["vendor"]`], softwareFields[`$["product"]`], softwareFields[`$["version"]`]},
					Separator: ":", Prefix: "cpe:",
				},
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.ports.ScheduleAutomaticRelationship(context.Background(), "acceptance-primary", auditGen.Source+"|"+jobGen.Source, schemacatalog.AutomaticRelationshipEvidence{
		Kind: schemacatalog.AutomaticDirect, Format: "uuid", SemanticStatus: "unknown",
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: "audit_events", Generation: auditGen.Generation},
			Right: schemacatalog.RelationEndpoint{Collection: "jobs", Generation: jobGen.Generation},
			Pairs: []schemacatalog.RelationPair{{Left: auditFields[`$["request_id"]`], Right: jobFields[`$["id"]`], Type: "string"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.ports.ScheduleAutomaticRelationship(context.Background(), "acceptance-primary", deviceGen.Source+"|"+groupGen.Source, schemacatalog.AutomaticRelationshipEvidence{
		Kind: schemacatalog.AutomaticHeuristic, SemanticStatus: "unknown",
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: "devices", Generation: deviceGen.Generation},
			Right: schemacatalog.RelationEndpoint{Collection: "groups", Generation: groupGen.Generation},
			Pairs: []schemacatalog.RelationPair{{Left: deviceFields[`$["name"]`], Right: groupFields[`$["name"]`], Type: "string"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitVerified := func(collection string) {
		t.Helper()
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			page, listErr := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", collection, "", 32)
			if listErr == nil && len(page.Relations) == 1 && page.Relations[0].State == schemacatalog.AutomaticVerifiedState {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal(collection+" was not auto-used", dumpAutomaticStates(t, db, warehouse))
	}
	waitVerified("devices")
	waitVerified("software_inventory")
	stateOf := func(collection string) []string {
		t.Helper()
		page, listErr := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", collection, "", 32)
		if listErr != nil {
			t.Fatal(listErr)
		}
		out := []string{}
		for _, record := range page.Relations {
			out = append(out, record.State)
		}
		return out
	}
	if got := stateOf("audit_events"); len(got) != 0 {
		t.Fatal("partial uuid overlap became executable", got)
	}
	if got := stateOf("groups"); len(got) != 0 {
		t.Fatal("heuristic name association became executable", got)
	}
	var hint schemacatalog.AutomaticRelationshipRecord
	var found bool
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		hint, found, err = h.repo.FindAutomaticRelationshipHint(context.Background(), "acceptance-primary", "devices", "groups")
		if err == nil && found && hint.State == schemacatalog.AutomaticInternal {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || !found || hint.State != schemacatalog.AutomaticInternal {
		t.Fatal("heuristic should remain internal until queried", hint, found, err, dumpAutomaticStates(t, db, warehouse))
	}
	deadline = time.Now().Add(45 * time.Second)
	var generated schemacatalog.Description
	for time.Now().Before(deadline) {
		generated, err = h.repo.GetDescription(context.Background(), "acceptance-primary", "generated.devices")
		if err == nil && generated.Generated && generated.Text == "Generated retrieval hint" && generated.Provenance != nil && generated.Provenance.InputRevision != "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || !generated.Generated || generated.Text != "Generated retrieval hint" || generated.Provenance == nil || generated.Provenance.InputRevision == "" {
		t.Fatal("enrichment did not persist a provenance-marked hint", generated, err, dumpAutomaticStates(t, db, warehouse))
	}
	before := countBackgroundJobs(t, db, warehouse, "semantic_enrichment")
	beforeRelationships := countBackgroundJobs(t, db, warehouse, "semantic_relationship_explore")
	extra := h.write("primary", "devices", "d9", fmt.Sprintf(`{"owner_id":%q,"name":"ATP-9"}`, uuidAt(1)), false)
	h.ready("primary", "devices", []collectionapi.After{{RecordID: "d9", OperationID: extra.op}})
	time.Sleep(500 * time.Millisecond)
	if got := countBackgroundJobs(t, db, warehouse, "semantic_enrichment"); got != before {
		t.Fatal("record-only change created semantic enrichment work", before, got)
	}
	if got := countBackgroundJobs(t, db, warehouse, "semantic_relationship_explore"); got != beforeRelationships {
		t.Fatal("record-only change created semantic relationship exploration work", beforeRelationships, got)
	}
	current = "atp"
	b := h.metadata("primary", "POST", "questions", map[string]any{
		"question": "Which ATP devices belong to the ATP group?", "discover": true,
	}, 200)
	var out collectionapi.QuestionResult
	if json.Unmarshal(b, &out) != nil {
		t.Fatal(string(b))
	}
	if out.Status != "abstained" || out.Reason != "ambiguous_request" || len(out.ClarificationChoices) < 2 || len(out.ClarificationChoices) > 5 {
		t.Fatal("ambiguous association did not ask one bounded clarification", string(b))
	}
	t.Logf("automation lanes uuid=system_verified cpe=system_verified partial=internal heuristic=internal clarification_choices=%d warehouse=%s", len(out.ClarificationChoices), warehouse)
}

func countBackgroundJobs(t *testing.T, db *sql.DB, namespace, kind string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM json_schema.background_jobs WHERE namespace=$1 AND kind=$2`, namespace, kind).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func dumpAutomaticStates(t *testing.T, db *sql.DB, namespace string) string {
	t.Helper()
	rows, err := db.Query(`SELECT tenant,target,kind,state,last_error FROM json_schema.background_jobs WHERE namespace=$1 ORDER BY kind,target`, namespace)
	if err != nil {
		return err.Error()
	}
	defer rows.Close()
	out := "jobs:"
	for rows.Next() {
		var tenant, target, kind, state, last string
		if rows.Scan(&tenant, &target, &kind, &state, &last) != nil {
			break
		}
		out += fmt.Sprintf(" [%s %s %s %s %s]", tenant, target, kind, state, last)
	}
	rel, err := db.Query(`SELECT tenant,id,state FROM json_schema.automatic_relationships WHERE namespace=$1 ORDER BY id`, namespace)
	if err != nil {
		return out + " " + err.Error()
	}
	defer rel.Close()
	out += " relations:"
	for rel.Next() {
		var tenant, id, state string
		if rel.Scan(&tenant, &id, &state) != nil {
			break
		}
		out += fmt.Sprintf(" [%s %s %s]", tenant, id, state)
	}
	cur, err := db.Query(`SELECT collection,revision,indexed_only,discovery_version,length(relationship_fingerprint),length(semantic_fingerprint) FROM json_schema.current WHERE namespace=$1 ORDER BY collection`, namespace)
	if err != nil {
		return out + " " + err.Error()
	}
	defer cur.Close()
	out += " current:"
	for cur.Next() {
		var collection string
		var revision, discovery, relLen, semLen int
		var indexed bool
		if cur.Scan(&collection, &revision, &indexed, &discovery, &relLen, &semLen) != nil {
			break
		}
		out += fmt.Sprintf(" [%s rev=%d indexed=%t discovery=%d rel=%d sem=%d]", collection, revision, indexed, discovery, relLen, semLen)
	}
	return out
}
