package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

type strengtheningValue struct {
	value string
	hash  uint64
}

func strengtheningAdversarialValues() (shared, leftOnly, rightOnly []string) {
	values := make([]strengtheningValue, 4096)
	for i := range values {
		values[i].value = fmt.Sprintf("opaque-key-%05d", i)
		sum := sha256.Sum256([]byte("string\x00" + values[i].value))
		values[i].hash = binary.BigEndian.Uint64(sum[:8])
	}
	sort.Slice(values, func(i, j int) bool { return values[i].hash < values[j].hash })
	for _, value := range values[:128] {
		shared = append(shared, value.value)
	}
	for _, value := range values[len(values)-1024 : len(values)-512] {
		leftOnly = append(leftOnly, value.value)
	}
	for _, value := range values[len(values)-512:] {
		rightOnly = append(rightOnly, value.value)
	}
	return
}

func TestLakeSketchRelationshipExactStrengtheningRevokesFalseEdge(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if json.Unmarshal(policyBytes, &policy) != nil || policy.Validate() != nil {
		t.Fatal("invalid sketch policy")
	}
	warehouse, db, store, admission, _ := projectedQueueFixture(t)
	collections := []jsonprofile.Collection{
		{TenantID: "acceptance-primary", CollectionID: "adversarial-left"},
		{TenantID: "acceptance-primary", CollectionID: "adversarial-right"},
		{TenantID: "acceptance-primary", CollectionID: "confirmed-left"},
		{TenantID: "acceptance-primary", CollectionID: "confirmed-right"},
	}
	for _, collection := range collections {
		if err = store.EnsureCollection(context.Background(), collection); err != nil {
			t.Fatal(err)
		}
	}
	shared, leftOnly, rightOnly := strengtheningAdversarialValues()
	receipts := map[string][]collectionapi.After{}
	for side, unique := range [][]string{leftOnly, rightOnly} {
		field := []string{"owner", "identity"}[side]
		values := append(append([]string{}, shared...), unique...)
		for start := 0; start < len(values); start += 128 {
			end := min(start+128, len(values))
			writes := make([]lakerecords.Write, 0, end-start)
			for i, value := range values[start:end] {
				raw, _ := json.Marshal(map[string]string{field: value})
				writes = append(writes, newQueueWrite(t, admission, collections[side], fmt.Sprintf("%04d", start+i), string(raw)))
			}
			publishQueue(t, admission, writes...)
			for _, write := range writes {
				receipts[collections[side].CollectionID] = append(receipts[collections[side].CollectionID], collectionapi.After{RecordID: write.Key.RecordID, OperationID: write.OperationID})
			}
		}
	}
	confirmedValues := make([]string, 128)
	for i := range confirmedValues {
		confirmedValues[i] = fmt.Sprintf("confirmed-key-%04d", i)
	}
	for side, field := range []string{"foreign", "primary"} {
		writes := make([]lakerecords.Write, 0, len(confirmedValues))
		for i, value := range confirmedValues {
			raw, _ := json.Marshal(map[string]string{field: value})
			writes = append(writes, newQueueWrite(t, admission, collections[side+2], fmt.Sprintf("%04d", i), string(raw)))
		}
		publishQueue(t, admission, writes...)
		for _, write := range writes {
			receipts[collections[side+2].CollectionID] = append(receipts[collections[side+2].CollectionID], collectionapi.After{RecordID: write.Key.RecordID, OperationID: write.OperationID})
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy}
	h.open()
	defer h.close()
	for _, collection := range collections {
		cut := receipts[collection.CollectionID]
		for start := 0; start < len(cut); start += 64 {
			h.ready("primary", collection.CollectionID, cut[start:min(start+64, len(cut))])
		}
	}
	artifactDeadline := time.Now().Add(30 * time.Second)
	artifactReady := false
	for time.Now().Before(artifactDeadline) {
		var ready, pending int
		if err = db.QueryRow(`SELECT
	(SELECT count(*) FROM lake_admission.projection_artifacts a JOIN lake_admission.collections c USING(namespace,scope)
	 WHERE a.namespace=$1 AND c.tenant='acceptance-primary' AND c.collection=ANY($2)),
	(SELECT count(*) FROM lake_admission.projection_artifact_work a JOIN lake_admission.collections c USING(namespace,scope)
	 WHERE a.namespace=$1 AND c.tenant='acceptance-primary' AND c.collection=ANY($2) AND a.requested>a.completed)`,
			warehouse, []string{"adversarial-left", "adversarial-right", "confirmed-left", "confirmed-right"}).Scan(&ready, &pending); err != nil {
			t.Fatal(err)
		}
		if ready == 4 && pending == 0 {
			artifactReady = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !artifactReady {
		t.Fatal("snapshot-bound scalar artifacts did not become ready")
	}

	handlers, closeReader, err := h.ports.BackgroundAutomationHandlers(h.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeReader()
	var phaseMu sync.Mutex
	phases := map[string]time.Duration{}
	runnerContext, cancel := context.WithCancel(lakerecords.WithQueryPhaseObserver(context.Background(), func(event lakerecords.QueryPhaseEvent) {
		phaseMu.Lock()
		phases[event.Phase] += event.Elapsed
		phaseMu.Unlock()
	}))
	done := make(chan error, 1)
	runner := backgroundwork.Runner{
		Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10},
		Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second,
	}
	go func() { done <- runner.Run(runnerContext) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("strengthening runner did not stop")
		}
	}()

	deadline := time.Now().Add(45 * time.Second)
	var record schemacatalog.AutomaticRelationshipRecord
	for time.Now().Before(deadline) {
		var raw []byte
		err = db.QueryRow(`SELECT payload FROM json_schema.automatic_relationships
WHERE namespace=$1 AND tenant='acceptance-primary'
 AND left_collection='adversarial-left' AND right_collection='adversarial-right'`, warehouse).Scan(&raw)
		if err == nil && json.Unmarshal(raw, &record) == nil && record.State == schemacatalog.AutomaticInternal &&
			record.Evidence.Strengthening != nil && record.Evidence.Strengthening.Outcome == schemacatalog.ExactStrengtheningVetoed {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if record.State != schemacatalog.AutomaticInternal || record.Evidence.Strengthening == nil {
		t.Fatal("exact strengthening did not revoke adversarial sketch edge", record, err)
	}
	strengthening := record.Evidence.Strengthening
	if strengthening.Evidence.MatchedDistinctKeys != 128 || strengthening.Evidence.Left.DistinctKeys != 640 || strengthening.Evidence.Right.DistinctKeys != 640 ||
		strengthening.Measurement.LeftDistinctContainment == nil || *strengthening.Measurement.LeftDistinctContainment != 0.2 {
		t.Fatal("exact population evidence was not retained", strengthening)
	}
	page, err := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", "adversarial-left", "", 8)
	if err != nil || len(page.Relations) != 0 {
		t.Fatal("vetoed edge remained executable", page, err)
	}
	var confirmed schemacatalog.AutomaticRelationshipRecord
	for time.Now().Before(deadline) {
		var raw []byte
		err = db.QueryRow(`SELECT payload FROM json_schema.automatic_relationships
WHERE namespace=$1 AND tenant='acceptance-primary'
 AND left_collection='confirmed-left' AND right_collection='confirmed-right'`, warehouse).Scan(&raw)
		if err == nil && json.Unmarshal(raw, &confirmed) == nil && confirmed.State == schemacatalog.AutomaticInferredState &&
			confirmed.Evidence.Strengthening != nil && confirmed.Evidence.Strengthening.Outcome == schemacatalog.ExactStrengtheningConfirmed {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if confirmed.State != schemacatalog.AutomaticInferredState || confirmed.Evidence.Strengthening == nil ||
		confirmed.Evidence.Strengthening.Evidence.MatchedDistinctKeys != 128 ||
		confirmed.Evidence.Strengthening.Evidence.Left.DistinctKeys != 128 || confirmed.Evidence.Strengthening.Evidence.Right.DistinctKeys != 128 {
		t.Fatal("true edge did not retain exact confirmation", confirmed, err)
	}
	page, err = h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", "confirmed-left", "", 8)
	if err != nil || len(page.Relations) != 1 || page.Relations[0].ID != confirmed.ID {
		t.Fatal("confirmed edge was not executable", page, err)
	}
	var state string
	var attempts int
	var elapsedMS int64
	if err = db.QueryRow(`SELECT state,attempt,(EXTRACT(EPOCH FROM updated_at-created_at)*1000)::BIGINT FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant='acceptance-primary' AND kind='relationship_strengthen' AND target=$2
ORDER BY created_at DESC LIMIT 1`, warehouse, record.ID).Scan(&state, &attempts, &elapsedMS); err != nil {
		t.Fatal(err)
	}
	if state != "completed" || attempts != 1 || elapsedMS > 30000 {
		t.Fatal("strengthening exceeded its bounded job", state, attempts, elapsedMS)
	}
	phaseMu.Lock()
	matching := phases["relationship_grouped_keys"]
	phaseMu.Unlock()
	if matching <= 0 || matching > 20*time.Second {
		t.Fatal("exact compact-source measurement missing or too slow", matching)
	}
	t.Logf("relationship_strengthening false_sketch_matched=128 false_exact_distinct=640 false_exact_containment=0.2 false_state=%s true_exact_distinct=128 true_state=%s attempt=%d job_ms=%d grouped_matching_ms=%d", record.State, confirmed.State, attempts, elapsedMS, matching.Milliseconds())
}
