package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// stopCompoundValidation delegates ordinary work but deliberately leaves the
// first compound child for one collection pair leased until its runner is
// canceled. The next runner must recover that durable job; no test reaches into
// the handler implementation or recreates the candidate by hand.
type stopCompoundValidation struct {
	delegate    backgroundwork.Handler
	repo        *schemapg.Repository
	left, right string
	reached     chan schemacatalog.AutomaticRelationshipRecord
}

func (h stopCompoundValidation) Kind() string    { return h.delegate.Kind() }
func (h stopCompoundValidation) Version() uint32 { return h.delegate.Version() }
func (h stopCompoundValidation) Step(ctx context.Context, claim backgroundwork.Claim, budget backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	records, err := h.repo.GetAutomaticRelationships(ctx, claim.Spec.Tenant, []string{claim.Spec.Target})
	if err == nil && len(records) == 1 && records[0].Evidence.Refinement != nil {
		d := records[0].Evidence.Definition
		if d.Left.Collection == h.left && d.Right.Collection == h.right {
			select {
			case h.reached <- records[0]:
			default:
			}
			<-ctx.Done()
			return backgroundwork.StepResult{}, backgroundwork.Usage{}, ctx.Err()
		}
	}
	return h.delegate.Step(ctx, claim, budget)
}

type compoundRunner struct {
	cancel context.CancelFunc
	done   chan error
	close  func() error
}

func startCompoundRunner(t *testing.T, h *acceptanceHTTP, stop *stopCompoundValidation) compoundRunner {
	t.Helper()
	handlers, closeReader, err := h.ports.BackgroundAutomationHandlers(h.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stop != nil {
		for i, handler := range handlers {
			if handler.Kind() == "relationship_validate" {
				stop.delegate = handler
				handlers[i] = *stop
			}
		}
	}
	runner := backgroundwork.Runner{
		Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 256, OutputBytes: 256 << 10},
		Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	return compoundRunner{cancel: cancel, done: done, close: closeReader}
}

func (r compoundRunner) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("compound runner did not stop")
	}
	if err := r.close(); err != nil {
		t.Error(err)
	}
}

func waitCompoundQueue(t *testing.T, db *sql.DB, namespace string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var active int
		if err := db.QueryRow(`SELECT count(*) FROM json_schema.background_jobs WHERE namespace=$1 AND state IN ('pending','leased','retry','checkpoint')`, namespace).Scan(&active); err != nil {
			t.Fatal(err)
		}
		if active == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("compound background queue did not settle", dumpAutomaticStates(t, db, namespace))
}

func allAutomaticRelationships(t *testing.T, db *sql.DB, repo *schemapg.Repository, namespace string) []schemacatalog.AutomaticRelationshipRecord {
	t.Helper()
	rows, err := db.Query(`SELECT id FROM json_schema.automatic_relationships WHERE namespace=$1 AND tenant='acceptance-primary' ORDER BY id`, namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	out := []schemacatalog.AutomaticRelationshipRecord{}
	for start := 0; start < len(ids); start += 32 {
		end := min(start+32, len(ids))
		page, err := repo.GetAutomaticRelationships(context.Background(), "acceptance-primary", ids[start:end])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, page...)
	}
	return out
}

func compoundDefinition(t *testing.T, f treeFixture, left, right string, pairs ...[2]string) schemacatalog.RelationDefinition {
	t.Helper()
	d := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: left, Generation: f.generations[left].Generation},
		Right: schemacatalog.RelationEndpoint{Collection: right, Generation: f.generations[right].Generation},
	}
	for _, pair := range pairs {
		lf, rf := f.fields[left][pair[0]], f.fields[right][pair[1]]
		if lf == "" || rf == "" {
			t.Fatalf("missing compound fixture field %s:%s -> %s:%s", left, pair[0], right, pair[1])
		}
		d.Pairs = append(d.Pairs, schemacatalog.RelationPair{Left: lf, Right: rf, Type: "string"})
	}
	sort.Slice(d.Pairs, func(i, j int) bool {
		if d.Pairs[i].Left != d.Pairs[j].Left {
			return d.Pairs[i].Left < d.Pairs[j].Left
		}
		return d.Pairs[i].Right < d.Pairs[j].Right
	})
	return d
}

func compoundFixtureDocuments(left bool, omitRegion bool) map[string]string {
	leftBases := []string{"assetKey", "machineCode", "nodeRef", "serialToken", "workloadKey", "opaqueHandle"}
	rightBases := []string{"resourceRef", "machineLink", "nodeOwner", "serialLookup", "workloadRef", "foreignHandle"}
	docs := map[string]string{}
	for i := 0; i < 16; i++ {
		key, split := i/2, i%2
		doc := map[string]any{}
		for n := range leftBases {
			name := rightBases[n]
			if left {
				name = leftBases[n]
			}
			doc[name] = fmt.Sprintf("domain-%d-key-%d", n, key)
		}
		if left {
			doc["region"] = []string{"east", "west"}[split]
			doc["zone"] = []string{"zone-a", "zone-b"}[split]
		} else {
			if !omitRegion {
				doc["location"] = []string{"east", "west"}[split]
			}
			doc["area"] = []string{"zone-a", "zone-b"}[split]
		}
		raw, _ := json.Marshal(doc)
		docs[fmt.Sprintf("record-%02d", i)] = string(raw)
	}
	return docs
}

// This is the independent durable holdout for compound-refinement-v1. It uses
// raw JSON and the production PostgreSQL/MinIO/Iceberg/DuckDB path. No model,
// relationship declaration or precomputed value list participates in automatic
// nomination and exact validation.
func TestLakeAutonomousCompoundDurabilityAndBounds(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	rawPolicy, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if json.Unmarshal(rawPolicy, &policy) != nil {
		t.Fatal("policy")
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}

	warehouse, db, _, admission, _ := queueFixture(t)
	var wantedRelation, wantedOutput string
	denseContexts := 0
	planner := lakeProposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		var meta collectionapi.QuestionContext
		if err := json.Unmarshal(raw, &meta); err != nil {
			return nil, err
		}
		if meta.RelationshipNavigation == nil || meta.RelationshipNavigation.Exhaustive || !meta.RelationshipNavigation.More || meta.RelationshipNavigation.PageSize != 8 || len(meta.Relations) > 16 {
			return nil, fmt.Errorf("dense relationship navigation contract missing: %+v relations=%d", meta.RelationshipNavigation, len(meta.Relations))
		}
		denseContexts++
		found := false
		for _, relation := range meta.Relations {
			found = found || relation.ID == wantedRelation
		}
		if wantedRelation == "" || wantedOutput == "" || !found {
			return nil, fmt.Errorf("wanted relationship %q was not exposed", wantedRelation)
		}
		plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Output: wantedOutput, Mode: "count", Relations: []string{wantedRelation}, Predicates: []queryspec.Predicate{}, AnyOf: []queryspec.FilterBranch{}, GroupBy: []string{}}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy, planner: planner}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	f.seed("assets", compoundFixtureDocuments(true, false))
	f.seed("current_refs", compoundFixtureDocuments(false, false))
	f.seed("archive_refs", compoundFixtureDocuments(false, false))
	f.seed("declared_assets", compoundFixtureDocuments(true, false))
	f.seed("declared_refs", compoundFixtureDocuments(false, false))

	// A user declaration made before relationship workers ever see the pair is
	// sufficient to fence statistical publication. Approval is deliberately not
	// required for the source-of-truth precedence decision.
	predeclared := compoundDefinition(t, f, "declared_assets", "declared_refs",
		[2]string{`$["assetKey"]`, `$["resourceRef"]`},
		[2]string{`$["region"]`, `$["location"]`})
	h.metadata("primary", "PUT", "relationships/preexisting-compound", schemacatalog.RelationWrite{Definition: predeclared}, 200)

	reached := make(chan schemacatalog.AutomaticRelationshipRecord, 1)
	gate := &stopCompoundValidation{repo: h.repo, left: "assets", right: "current_refs", reached: reached}
	first := startCompoundRunner(t, h, gate)
	var interrupted schemacatalog.AutomaticRelationshipRecord
	select {
	case interrupted = <-reached:
	case <-time.After(120 * time.Second):
		first.stop(t)
		t.Fatal("no durable compound child reached validation", dumpAutomaticStates(t, db, warehouse))
	}
	if interrupted.State != "candidate" || interrupted.Evidence.Refinement == nil {
		first.stop(t)
		t.Fatal("interruption did not occur between compound nomination and publication", interrupted)
	}
	first.stop(t)

	// Install and approve the user's full key while the independently nominated
	// child remains durable. The restarted worker must retain the hypothesis for
	// inspection but must not publish it over the declaration.
	declared := compoundDefinition(t, f, "assets", "current_refs",
		[2]string{`$["assetKey"]`, `$["resourceRef"]`},
		[2]string{`$["region"]`, `$["location"]`})
	h.metadata("primary", "PUT", "relationships/current-compound", schemacatalog.RelationWrite{Definition: declared}, 200)
	h.metadata("primary", "POST", "relationships/current-compound/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)

	second := startCompoundRunner(t, h, nil)
	defer second.stop(t)
	waitCompoundQueue(t, db, warehouse, 120*time.Second)

	records := allAutomaticRelationships(t, db, h.repo, warehouse)
	var currentChildren, copiedChildren, copiedInferred, copiedRejected, predeclaredChildren int
	var archiveCompound schemacatalog.AutomaticRelationshipRecord
	// Automatic discovery canonicalizes endpoint orientation by collection name;
	// archive_refs sorts before assets. Relationship semantics and query trees are
	// undirected, but the durable ID must use that canonical definition.
	wantArchive := compoundDefinition(t, f, "archive_refs", "assets",
		[2]string{`$["resourceRef"]`, `$["assetKey"]`},
		[2]string{`$["location"]`, `$["region"]`})
	wantArchiveID, err := schemacatalog.AutomaticRelationshipID("acceptance-primary", schemacatalog.AutomaticRelationshipEvidence{Kind: schemacatalog.AutomaticDirect, Definition: wantArchive})
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if record.Evidence.Refinement == nil {
			continue
		}
		d := record.Evidence.Definition
		switch {
		case d.Left.Collection == "assets" && d.Right.Collection == "current_refs":
			currentChildren++
			if record.State != schemacatalog.AutomaticInternal || len(record.Decision.Reasons) != 1 || record.Decision.Reasons[0] != "user_declaration_precedes_inference" {
				t.Fatal("post-nomination declaration did not fence compound publication", record)
			}
		case d.Left.Collection == "archive_refs" && d.Right.Collection == "assets":
			copiedChildren++
			if record.State == schemacatalog.AutomaticInferredState {
				copiedInferred++
			} else if record.State == schemacatalog.AutomaticInternal {
				copiedRejected++
			}
			if record.ID == wantArchiveID {
				archiveCompound = record
			}
		case d.Left.Collection == "declared_assets" && d.Right.Collection == "declared_refs":
			predeclaredChildren++
		}
	}
	if currentChildren < 2 || copiedChildren < 3 || copiedInferred < 2 || copiedRejected < 1 || archiveCompound.State != schemacatalog.AutomaticInferredState || predeclaredChildren != 0 {
		t.Fatalf("compound hypothesis coverage current=%d copied=%d inferred=%d rejected=%d predeclared=%d archive=%+v", currentChildren, copiedChildren, copiedInferred, copiedRejected, predeclaredChildren, archiveCompound)
	}

	// The six ambiguous high-cardinality fields plus two low-cardinality fields
	// coexist across a current and copied namespace. Every parent and child has a
	// fixed per-job budget; growth is linear in parents and capped at seven child
	// validations per parent, never a field Cartesian scan in one job.
	rows, err := db.Query(`SELECT kind,target,spec FROM json_schema.background_jobs WHERE namespace=$1 AND kind IN ('relationship_compound','relationship_validate') ORDER BY kind,job_id`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	compoundJobs, childValidationJobs := 0, 0
	refinementIDs := map[string]bool{}
	for _, record := range records {
		refinementIDs[record.ID] = record.Evidence.Refinement != nil
	}
	for rows.Next() {
		var kind, target string
		var raw []byte
		if err := rows.Scan(&kind, &target, &raw); err != nil {
			t.Fatal(err)
		}
		var spec backgroundwork.JobSpec
		if json.Unmarshal(raw, &spec) != nil {
			t.Fatal("invalid durable relationship job", string(raw))
		}
		if kind == "relationship_compound" {
			compoundJobs++
			if spec.Required.ScanBytes != 0 || spec.Required.MetadataReads != 64 || spec.Required.OutputBytes != 256<<10 {
				t.Fatal("compound nomination budget changed", spec.Required)
			}
		} else if refinementIDs[target] {
			childValidationJobs++
			if spec.Required.ScanBytes != 512<<20 {
				t.Fatal("compound validation scan budget changed", spec.Required)
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if compoundJobs < 12 || childValidationJobs < copiedChildren || childValidationJobs > compoundJobs*7 || copiedChildren > compoundJobs*7 {
		t.Fatalf("unbounded or vacuous compound growth parents=%d child_jobs=%d copied_hypotheses=%d", compoundJobs, childValidationJobs, copiedChildren)
	}

	// Selection is tested separately from authorization. The caller declaration
	// wins for the current population; the copied archive population remains an
	// executable statistical hypothesis. Both execute exact bucket-backed counts
	// and the returned request replays without another planner call.
	wantedRelation, wantedOutput = "current-compound", "assets"
	b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{
		Question: "How many assets have a current resource reference in the same region?",
		Scope:    []collectionapi.QuestionScope{{Collection: "assets"}, {Collection: "current_refs"}},
		Limits:   queryspec.Limits{Rows: 100, Bytes: 1 << 20},
	}, 200)
	var currentAnswer collectionapi.QuestionResult
	if json.Unmarshal(b, &currentAnswer) != nil || currentAnswer.Result == nil || currentAnswer.Result.Count != 16 || len(currentAnswer.SelectedRelationships) != 1 || currentAnswer.SelectedRelationships[0].ID != wantedRelation {
		t.Fatal("declared compound selection", string(b))
	}
	assertQuestionReplay(t, h, currentAnswer)

	wantedRelation = archiveCompound.ID
	b = h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{
		Question: "How many assets have archive_refs resourceRef connected by assetKey in the same region and location?",
		Scope:    []collectionapi.QuestionScope{{Collection: "assets"}, {Collection: "archive_refs"}},
		Limits:   queryspec.Limits{Rows: 100, Bytes: 1 << 20},
	}, 200)
	var archiveAnswer collectionapi.QuestionResult
	if json.Unmarshal(b, &archiveAnswer) != nil || archiveAnswer.Result == nil || archiveAnswer.Result.Count != 16 || len(archiveAnswer.SelectedRelationships) != 1 || archiveAnswer.SelectedRelationships[0].ID != wantedRelation {
		t.Fatal("copied compound selection", string(b))
	}
	oldQuery := assertQuestionReplay(t, h, archiveAnswer)
	oldRevision, oldInput := archiveCompound.Revision, archiveCompound.InputRevision

	// Remove one component from every current archive record. The prior query
	// must fail closed rather than silently degrading to its ambiguous base key.
	after := []collectionapi.After{}
	for id, raw := range compoundFixtureDocuments(false, true) {
		m := h.write("primary", "archive_refs", id, raw, false)
		after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
	}
	f.generations["archive_refs"] = h.ready("primary", "archive_refs", after)
	f.fields["archive_refs"] = map[string]string{}
	for _, field := range h.fields("primary", "archive_refs", f.generations["archive_refs"]) {
		f.fields["archive_refs"][field.Path] = field.ID
	}
	h.expect("primary", oldQuery.Plan.Collection, "POST", "/queries/execute", oldQuery, "", 409)

	// Restore the missing component. Stable field identities plus changed source
	// revisions must refresh the same relationship ID through durable discovery;
	// a stale success is not accepted.
	after = nil
	for id, raw := range compoundFixtureDocuments(false, false) {
		m := h.write("primary", "archive_refs", id, raw, false)
		after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
	}
	f.generations["archive_refs"] = h.ready("primary", "archive_refs", after)
	f.fields["archive_refs"] = map[string]string{}
	for _, field := range h.fields("primary", "archive_refs", f.generations["archive_refs"]) {
		f.fields["archive_refs"][field.Path] = field.ID
	}
	refreshDeadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(refreshDeadline) {
		got, getErr := h.repo.GetAutomaticRelationships(context.Background(), "acceptance-primary", []string{wantArchiveID})
		if getErr != nil {
			t.Fatal(getErr)
		}
		if len(got) == 1 && got[0].State == schemacatalog.AutomaticInferredState && got[0].Revision > oldRevision && got[0].InputRevision != oldInput && got[0].Evidence.Definition.Left.Generation == f.generations["archive_refs"].Generation {
			archiveCompound = got[0]
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if archiveCompound.Revision <= oldRevision || archiveCompound.InputRevision == oldInput || archiveCompound.Evidence.Definition.Left.Generation != f.generations["archive_refs"].Generation {
		t.Fatal("restored component did not refresh compound evidence", archiveCompound)
	}
	wantedRelation = archiveCompound.ID
	b = h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{
		Question: "How many assets have restored archive_refs resourceRef connected by assetKey in the same region and location?",
		Scope:    []collectionapi.QuestionScope{{Collection: "assets"}, {Collection: "archive_refs"}},
		Limits:   queryspec.Limits{Rows: 100, Bytes: 1 << 20},
	}, 200)
	var restored collectionapi.QuestionResult
	if json.Unmarshal(b, &restored) != nil || restored.Result == nil || restored.Result.Count != 16 || len(restored.SelectedRelationships) != 1 || restored.SelectedRelationships[0].ID != wantedRelation {
		t.Fatal("refreshed compound selection", string(b))
	}
	assertQuestionReplay(t, h, restored)
	if denseContexts != 3 {
		t.Fatal("expected bounded dense relationship metadata on every planned question", denseContexts)
	}

	t.Logf("autonomous compound durability passed: competing=%d inferred=%d rejected=%d parents=%d child_jobs=%d dense_contexts=%d interrupted=%s refreshed_revision=%d warehouse=%s", copiedChildren, copiedInferred, copiedRejected, compoundJobs, childValidationJobs, denseContexts, interrupted.ID, archiveCompound.Revision, warehouse)
}
