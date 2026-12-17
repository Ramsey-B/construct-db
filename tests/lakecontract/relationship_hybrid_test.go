package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type observedFieldValueReader struct {
	*lakerecords.FieldValueLakeReader
	nominations  atomic.Int64
	measurements atomic.Int64
}

func (r *observedFieldValueReader) Nominate(ctx context.Context, request fieldvalue.NominationRequest) (fieldvalue.NominationResult, error) {
	r.nominations.Add(1)
	return r.FieldValueLakeReader.Nominate(ctx, request)
}

func (r *observedFieldValueReader) NominateBatch(ctx context.Context, request fieldvalue.BatchNominationRequest) (fieldvalue.BatchNominationResult, error) {
	r.nominations.Add(1)
	return r.FieldValueLakeReader.NominateBatch(ctx, request)
}

func (r *observedFieldValueReader) Measure(ctx context.Context, request fieldvalue.PairRequest) (fieldvalue.PairMeasurement, error) {
	r.measurements.Add(1)
	return r.FieldValueLakeReader.Measure(ctx, request)
}

func TestLakeFieldValueFV3PostingRelationshipWorkflow(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV3_POSTINGS") != "1" {
		t.Skip("explicit FV3 posting relationship workflow qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	warehouse, db, _, admission, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission}
	h.open()
	defer h.close()

	type value struct {
		text string
		hash uint64
	}
	values := make([]value, 5000)
	for i := range values {
		text := fmt.Sprintf("2b8843ce-164c-4b79-a889-%012d", i)
		sum := sha256.Sum256([]byte("string\x00" + text))
		values[i] = value{text: text, hash: binary.BigEndian.Uint64(sum[:8])}
	}
	sort.Slice(values, func(i, j int) bool { return values[i].hash < values[j].hash })
	directoryValues := make([]string, len(values))
	for i := range values {
		directoryValues[i] = values[i].text
	}
	// Deliberately choose matches beyond the profiler's retained KMV sample.
	// The names also share no useful token, so only the posting sidecar should
	// recover this pair.
	assetValues := make([]string, 8)
	for i := range assetValues {
		assetValues[i] = values[1000+i].text
	}
	put := func(collection string, body any) collectionapi.Schema {
		raw, _ := json.Marshal(body)
		mutation := h.write("primary", collection, "record", string(raw), false)
		return h.ready("primary", collection, []collectionapi.After{{RecordID: mutation.id, OperationID: mutation.op}})
	}
	directorySchema := put("posting_directory", map[string]any{"quartz": directoryValues})
	assetsSchema := put("posting_assets", map[string]any{"raven": assetValues})
	assetsFields := h.fields("primary", "posting_assets", assetsSchema)
	assetField := ""
	for _, field := range assetsFields {
		if field.Path == `$["raven"][]` {
			assetField = field.ID
		}
	}
	if assetField == "" {
		t.Fatal("opaque asset field missing")
	}
	assets := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "posting_assets"}
	before, err := h.repo.Relationships(ctx, assets, assetField,
		schemacatalog.RelationshipSearch{Generation: assetsSchema.Generation, Limit: 32})
	if err != nil || len(before.Candidates) != 0 {
		t.Fatal("fixture did not miss retained schema samples", before, err)
	}

	writer, err := lakerecords.NewFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16)
	if err != nil || writer.Ensure(ctx) != nil {
		t.Fatal("field-value writer unavailable", err)
	}
	workerReader, err := lakerecords.NewQueryReader(admission, lakeQueryLoader(t, warehouse),
		lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer workerReader.Close()
	loadDerived := lakeNamespaceLoader(t, warehouse, "fieldvalue")
	worker, err := lakerecords.NewFieldValueWorker(admission, workerReader, writer, loadDerived, "occurrences_v1", false)
	if err != nil {
		t.Fatal(err)
	}
	for {
		var complete int
		err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_work w
JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=ANY($3)
AND w.coverage_status='complete' AND NOT w.backfill_required AND w.completed=w.requested`,
			warehouse, assets.TenantID, []string{"posting_assets", "posting_directory"}).Scan(&complete)
		if err != nil {
			t.Fatal(err)
		}
		if complete == 2 {
			break
		}
		worked, stepErr := worker.Step(ctx)
		if stepErr != nil {
			t.Fatal(stepErr)
		}
		if !worked {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	baseReader, err := lakerecords.NewFieldValueLakeReader(admission, recordOpener(warehouse), loadDerived)
	if err != nil {
		t.Fatal(err)
	}
	observed := &observedFieldValueReader{FieldValueLakeReader: baseReader}
	indexedPorts, err := h.ports.WithFieldValueReader(observed)
	if err != nil {
		t.Fatal(err)
	}
	handlers, err := lakerecords.AutomaticRelationshipHandlers(indexedPorts, h.repo)
	if err != nil {
		t.Fatal(err)
	}
	runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 256, OutputBytes: 256 << 10},
		Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runner.Run(runCtx) }()
	defer func() {
		stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("relationship runner did not stop")
		}
	}()

	var relationship schemacatalog.AutomaticRelationshipRecord
	for relationship.ID == "" {
		page, listErr := h.repo.ListAutomaticRelationships(ctx, assets.TenantID, assets.CollectionID, "", 32)
		if listErr != nil {
			t.Fatal(listErr)
		}
		for _, candidate := range page.Relations {
			if candidate.Evidence.Definition.Right.Collection == "posting_directory" && candidate.Evidence.Measurement != nil {
				relationship = candidate
			}
		}
		if relationship.ID == "" {
			select {
			case <-ctx.Done():
				t.Fatal("posting relationship was not validated", ctx.Err())
			case <-time.After(40 * time.Millisecond):
			}
		}
	}
	if observed.nominations.Load() == 0 || observed.measurements.Load() == 0 ||
		relationship.State != schemacatalog.AutomaticVerifiedState || relationship.Evidence.Exact.MatchedDistinctKeys != 8 {
		t.Fatal("posting discovery did not reach exact indexed authority", observed.nominations.Load(), observed.measurements.Load(), relationship)
	}
	query := collectionapi.Query{Generation: assetsSchema.Generation, RightGeneration: directorySchema.Generation,
		RelationshipRevision: relationship.Revision, Plan: queryspec.Plan{Collection: assets.CollectionID,
			Relation: relationship.ID, Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
	body := h.expect("primary", assets.CollectionID, "POST", "/queries/execute", query, "", 200)
	var result collectionapi.Result
	if err = json.Unmarshal(body, &result); err != nil || result.Count != 1 || len(result.ExecutedQueries) != 1 {
		t.Fatal("posting-discovered relationship count failed", string(body), err)
	}
	replayed := h.expect("primary", assets.CollectionID, "POST", "/queries/execute", result.ExecutedQueries[0], "", 200)
	var replay collectionapi.Result
	if err = json.Unmarshal(replayed, &replay); err != nil || replay.Count != result.Count || len(replay.ExecutedQueries) != 1 {
		t.Fatal("posting-discovered relationship replay failed", string(replayed), err)
	}
	query.Plan.Mode = "records"
	body = h.expect("primary", assets.CollectionID, "POST", "/queries/execute", query, "", 200)
	result = collectionapi.Result{}
	wantRaw, _ := json.Marshal(map[string]any{"raven": assetValues})
	if err = json.Unmarshal(body, &result); err != nil || len(result.Records) != 1 || result.Records[0].Raw != string(wantRaw) || len(result.ExecutedQueries) != 1 {
		t.Fatal("posting-discovered relationship raw query failed", string(body), err)
	}
	t.Logf("FV3_POSTING_WORKFLOW_RESULT schema_candidates_before=0 nominations=%d indexed_measurements=%d matched_distinct=%d count_exact=true raw_exact=true returned_queries=true",
		observed.nominations.Load(), observed.measurements.Load(), relationship.Evidence.Exact.MatchedDistinctKeys)
}

func TestLakeHybridRelationshipRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	type value struct {
		text string
		hash uint64
	}
	values := make([]value, 5000)
	for i := range values {
		v := fmt.Sprintf("c11a2c5e-45ad-4b1b-8429-%012d", i)
		sum := sha256.Sum256([]byte("string\x00" + v))
		values[i] = value{v, binary.BigEndian.Uint64(sum[:8])}
	}
	sort.Slice(values, func(i, j int) bool { return values[i].hash < values[j].hash })
	target := make([]map[string]string, len(values))
	for i, v := range values {
		target[i] = map[string]string{"owner_id": v.text}
	}
	// Select actual values outside the target's retained hash sample. This is a
	// deliberate sampling-failure regression, not a random-recall estimate.
	refs := make([]string, 8)
	for i := range refs {
		refs[i] = values[1000+i].text
	}
	put := func(col string, doc any) collectionapi.Schema {
		b, _ := json.Marshal(doc)
		m := h.write("primary", col, "r", string(b), false)
		return h.ready("primary", col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	}
	rg := put("directory", map[string]any{"entries": target})
	// Keep this negative probe control genuinely sampled/unknown. Complete
	// disjoint domains now stop at metadata nomination (covered separately).
	unrelated := make([]string, jsonprofile.DiscoveryCapacity+1)
	for i := range unrelated {
		unrelated[i] = fmt.Sprintf("unrelated-opaque-key-%d", i)
	}
	put("unrelated", map[string]any{"owner_id": unrelated})
	lg := put("assets", map[string]any{"owner_id": refs})
	fields := h.fields("primary", "assets", lg)
	field := ""
	for _, f := range fields {
		if f.Path == `$["owner_id"][]` {
			field = f.ID
		}
	}
	if field == "" {
		t.Fatal("array field missing")
	}
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "assets"}
	before, err := h.repo.Relationships(context.Background(), c, field, schemacatalog.RelationshipSearch{Generation: lg.Generation, Limit: 32})
	if err != nil || len(before.Candidates) != 0 {
		t.Fatal("fixture failed to miss sample", before, err)
	}
	handlers, err := lakerecords.AutomaticRelationshipHandlers(h.ports, h.repo)
	if err != nil {
		t.Fatal(err)
	}
	runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10},
		Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond, CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("runner did not stop")
		}
	}()
	var record schemacatalog.AutomaticRelationshipRecord
	var negative schemacatalog.AutomaticRelationshipEvidence
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		page, e := h.repo.ListAutomaticRelationships(context.Background(), c.TenantID, "assets", "", 32)
		if e != nil {
			t.Fatal(e)
		}
		for _, r := range page.Relations {
			if r.Evidence.Definition.Right.Collection == "directory" && r.Evidence.Measurement != nil {
				record = r
			}
		}
		var payload []byte
		e = h.db.QueryRowContext(context.Background(), `SELECT payload->'evidence' FROM json_schema.automatic_relationships WHERE namespace=$1 AND state='internal_only' AND payload#>>'{evidence,definition,left,collection}'='assets' AND payload#>>'{evidence,definition,right,collection}'='unrelated'`, warehouse).Scan(&payload)
		if e == nil {
			if e = json.Unmarshal(payload, &negative); e != nil {
				t.Fatal(e)
			}
		}
		if record.ID != "" && negative.Probe != nil {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if record.ID == "" {
		t.Fatal("context discovery never reached exact measurement")
	}
	if negative.Probe == nil || negative.Probe.Status != "exact" || negative.Probe.MatchedDistinct == nil || *negative.Probe.MatchedDistinct != 0 || negative.Measurement != nil || negative.Exact.Algorithm != "" {
		t.Fatal("negative context candidate did not stop after membership probe", negative)
	}
	if record.Evidence.Probe == nil || record.Evidence.Probe.Status != "exact" || record.Evidence.Probe.ReferenceDistinct == nil || *record.Evidence.Probe.ReferenceDistinct != 8 || record.Evidence.Probe.MatchedDistinct == nil || *record.Evidence.Probe.MatchedDistinct != 8 || record.Evidence.Probe.LeftSource != lg.Source || record.Evidence.Probe.RightSource != rg.Source {
		t.Fatal("recovered candidate skipped bounded value probe", record)
	}
	e := record.Evidence.Exact
	m := record.Evidence.Measurement
	if e.MatchedDistinctKeys != 8 || e.Left.DistinctKeys != 8 || e.Right.DistinctKeys != 5000 || e.Left.MatchedRecords != 1 || e.Right.MatchedRecords != 1 || *m.LeftDistinctContainment != 1 || *m.RightDistinctContainment != 8.0/5000 || *m.LeftKeyedRecordCoverage != 1 || record.State != schemacatalog.AutomaticVerifiedState {
		t.Fatal(record)
	}
	// Existing result/cache path uses the discovered definition, not a supplied mapping.
	v, err := h.ports.ValidateRelationship(context.Background(), c, collectionapi.RelationshipValidationRequest{Definition: record.Evidence.Definition})
	if err != nil || v.Cache != "hit" || v.RightSource != rg.Source {
		t.Fatal(v, err)
	}
	probeRequest := schemacatalog.RelationshipProbe{Definition: record.Evidence.Definition, Side: "left", MaxKeys: 4}
	probe, err := h.ports.ProbeRelationship(context.Background(), c, probeRequest)
	if err != nil || probe.Status != "domain_limit_exceeded" || probe.ObservedDistinct != 5 || probe.ReferenceDistinct != nil || probe.MatchedDistinct != nil {
		t.Fatal("overflow became evidence of absence", probe, err)
	}
	q := collectionapi.Query{Generation: lg.Generation, RightGeneration: rg.Generation, RelationshipRevision: record.Revision, Plan: queryspec.Plan{Collection: "assets", Relation: record.ID, Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
	result, err := h.ports.Execute(context.Background(), c, q)
	if err != nil || result.Count != 1 {
		t.Fatal("discovered array join result", result, err)
	}
	q.Plan.Mode = "records"
	result, err = h.ports.Execute(context.Background(), c, q)
	wantRaw, _ := json.Marshal(map[string]any{"owner_id": refs})
	if err != nil || len(result.Records) != 1 || result.Records[0].Raw != string(wantRaw) {
		t.Fatal("original bytes", result, err)
	}
	refs[0] = "c11a2c5e-45ad-4b1b-8429-999999999999"
	newLeft := put("assets", map[string]any{"owner_id": refs})
	d := record.Evidence.Definition
	d.Left.Generation = newLeft.Generation
	v, err = h.ports.ValidateRelationship(context.Background(), c, collectionapi.RelationshipValidationRequest{Definition: d})
	if err != nil || v.Cache == "hit" || v.Evidence.MatchedDistinctKeys != 7 || v.LeftSource == m.LeftSource {
		t.Fatal("replacement reused stale measurement", v, err)
	}
	probeRequest.Definition, probeRequest.MaxKeys = d, 128
	probe, err = h.ports.ProbeRelationship(context.Background(), c, probeRequest)
	if err != nil || probe.Status != "exact" || probe.ReferenceDistinct == nil || *probe.ReferenceDistinct != 8 || probe.MatchedDistinct == nil || *probe.MatchedDistinct != 7 || probe.LeftSource == m.LeftSource {
		t.Fatal("probe reused replaced population", probe, err)
	}
	del := h.write("primary", "directory", "r", "", true)
	deleted := h.ready("primary", "directory", []collectionapi.After{{RecordID: del.id, OperationID: del.op}})
	q.Generation = newLeft.Generation
	q.RightGeneration = deleted.Generation
	probeRequest.Definition.Right.Generation = deleted.Generation
	probe, err = h.ports.ProbeRelationship(context.Background(), c, probeRequest)
	if err == nil || probe.Method != "" || probe.MatchedDistinct != nil {
		t.Fatal("removed field reused old probe evidence", probe, err)
	}
	if _, err = h.ports.Execute(context.Background(), c, q); err == nil {
		t.Fatal("deleted target produced stale result")
	}
	t.Log("zero sampled candidates -> automatic contextual nomination -> exact 8/5000 overlap, parent coverage 1, verified array join count/raw bytes; cache hit then replacement miss with 7 matches; deleted target cannot reuse stale result")
}
