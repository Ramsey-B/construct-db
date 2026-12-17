package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

const releaseSustainedDuration = 45 * time.Second

// TestLakeQuestionsReleaseSustainedLive is deliberately separate from the
// static release gate. It replaces already-queryable records while four exact
// question-only requests run in each of two waves, then grades every answer
// against the immutable Iceberg source vector returned with that answer.
func TestLakeQuestionsReleaseSustainedLive(t *testing.T) {
	if os.Getenv("LAKE_RELEASE_SUSTAINED") != "1" || os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit release sustained-live qualification only")
	}
	domain := os.Getenv("LAKE_RELEASE_GROWTH_DOMAIN")
	if domain == "" {
		domain = "security"
	}
	fixtures := []struct {
		name, digest string
		raw          []byte
	}{
		{"security", releaseSecuritySHA256, releaseSecurityJSON},
		{"commerce", releaseCommerceSHA256, releaseCommerceJSON},
		{"research", releaseResearchSHA256, releaseResearchJSON},
	}
	for _, item := range fixtures {
		if item.name != domain {
			continue
		}
		t.Run(item.name, func(t *testing.T) {
			fixture := loadReleaseFixture(t, item.raw, item.digest)
			prepared := releaseDiscoveryFixture(fixture)
			prepared.CorePlacement = lateInterleavedPlacementV1
			prepared.RejectedEdges = releaseRejectedEdges(item.name)
			prepared.SustainedReplacements = true
			runInferredFixture(t, true, releaseGrowthCollections(t), prepared, item.digest)
		})
		return
	}
	t.Fatalf("LAKE_RELEASE_GROWTH_DOMAIN must be security, commerce, or research: %q", domain)
}

type releaseSustainedKey struct{ collection, id string }

type releaseSustainedAnswer struct {
	caseIndex int
	wave      int
	minimum   ingestMinimum
	reply     sustainedReply
	started   time.Time
}

func releaseSustainedRaw(raw string, epoch int) (string, error) {
	var document map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &document); err != nil {
		return "", err
	}
	document["__loadEpoch"] = json.RawMessage(strconv.Itoa(epoch))
	b, err := json.Marshal(document)
	if err != nil {
		return "", err
	}
	return " " + string(b) + "\n", nil
}

// Fixed-rate open-loop offers mutate every core record in stable order. The
// relationship-bearing values are preserved, while original bytes and the
// profile source necessarily advance.
func releaseSustainedOffers(ctx context.Context, endpoint string, records map[string]map[string]string, start time.Time, acks chan<- ingestAck) error {
	keys := make([]releaseSustainedKey, 0)
	current := map[releaseSustainedKey]string{}
	revisions := map[releaseSustainedKey]int64{}
	for collection, docs := range records {
		for id, raw := range docs {
			key := releaseSustainedKey{collection, id}
			keys = append(keys, key)
			current[key], revisions[key] = raw, 1
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].collection == keys[j].collection {
			return keys[i].id < keys[j].id
		}
		return keys[i].collection < keys[j].collection
	})
	for i := 0; i < int(releaseSustainedDuration/time.Second); i++ {
		due := start.Add(time.Duration(i) * time.Second)
		if err := workloadWait(ctx, due); err != nil {
			return err
		}
		lag := time.Since(due)
		if lag > 250*time.Millisecond {
			return fmt.Errorf("offer schedule lag %s exceeds 250ms", lag)
		}
		key := keys[i%len(keys)]
		raw, err := releaseSustainedRaw(current[key], i+1)
		if err != nil {
			return err
		}
		mutation := acceptanceMutation{tenant: "primary", col: key.collection, id: key.id, raw: raw}
		admit, cancel := context.WithTimeout(ctx, 2*time.Second)
		began := time.Now()
		body, err := ingestHTTP(admit, endpoint, key.collection, key.id, "POST", "/operations", "", "", 201)
		var token struct {
			Operation string `json:"operation_id"`
		}
		if err == nil {
			err = json.Unmarshal(body, &token)
			if token.Operation == "" {
				err = fmt.Errorf("missing operation token")
			}
		}
		mutation.op = token.Operation
		if err == nil {
			body, err = ingestHTTP(admit, endpoint, key.collection, key.id, "PUT", "", raw, mutation.op, 202)
		}
		var receipt collectionapi.Receipt
		if err == nil {
			err = json.Unmarshal(body, &receipt)
			if receipt.Revision != revisions[key]+1 {
				err = fmt.Errorf("unexpected admitted revision %d for %s/%s; want %d", receipt.Revision, key.collection, key.id, revisions[key]+1)
			}
		}
		cancel()
		mutation.revision = receipt.Revision
		acks <- ingestAck{mutation: mutation, lag: lag, admission: time.Since(began), at: time.Now(), err: err}
		if err != nil {
			return err
		}
		current[key], revisions[key] = raw, receipt.Revision
	}
	return nil
}

func releaseSustainedCases(t *testing.T, f inferredDiscoveryFixture) []breadthCase {
	t.Helper()
	supported := make([]breadthCase, 0, len(f.Cases))
	for _, c := range f.Cases {
		if c.Refusal == "" {
			supported = append(supported, c)
		}
	}
	// Every release domain uses the same semantic matrix: local sum,
	// correlated-array raw records, three-edge aggregate, two-edge raw records.
	indexes := []int{3, 7, 18, 21}
	out := make([]breadthCase, 0, len(indexes))
	for _, index := range indexes {
		if index >= len(supported) {
			t.Fatal("release sustained semantic matrix changed")
		}
		out = append(out, supported[index])
	}
	if out[0].Mode != "sum" || out[1].Mode != "records" || out[2].Mode != "sum" || out[3].Mode != "records" {
		t.Fatal("release sustained semantic matrix shape changed")
	}
	return out
}

func releaseSnapshotRecords(ledger map[string]map[string]wideSource) (map[string]map[string]string, error) {
	records := map[string]map[string]string{}
	for collection, sources := range ledger {
		if len(sources) != 1 {
			return nil, fmt.Errorf("collection %s has %d source vectors", collection, len(sources))
		}
		for _, source := range sources {
			records[collection] = maps.Clone(source.docs)
		}
	}
	return records, nil
}

func gradeReleaseSustained(ctx context.Context, db *sql.DB, h *acceptanceHTTP, f inferredDiscoveryFixture, history ingestHistory, answer releaseSustainedAnswer, policyDigest string, replay bool) error {
	var out collectionapi.QuestionResult
	if answer.reply.err != nil || answer.reply.status != 200 || json.Unmarshal(answer.reply.body, &out) != nil {
		return fmt.Errorf("question transport status=%d error=%v", answer.reply.status, answer.reply.err)
	}
	if out.Status != "answered" {
		return fmt.Errorf("supported answer unavailable: %s/%s", out.Status, out.Reason)
	}
	ledger, err := h.ingestEvidence.snapshotRecords(ctx, db, history, out, answer.minimum)
	if err != nil {
		return err
	}
	records, err := releaseSnapshotRecords(ledger)
	if err != nil {
		return err
	}
	c := releaseSustainedCasesForIndex(f, answer.caseIndex)
	if err = gradeHoldout(holdoutFixture{Records: records}, c.holdoutCase, out); err != nil {
		return err
	}
	selectedCollections := map[string]bool{}
	if out.Plan != nil {
		selectedCollections[out.Plan.Collection] = true
		selectedCollections[out.Plan.Output] = true
	}
	for _, edge := range out.SelectedRelationships {
		selectedCollections[edge.Definition.Left.Collection] = true
		selectedCollections[edge.Definition.Right.Collection] = true
		if edge.Origin != schemacatalog.AutomaticInferredState || edge.Inference == nil || edge.Inference.PolicyDigest != policyDigest || !answerOracleAllowsRelation(f, edge) {
			return fmt.Errorf("answer selected unauthorized relationship %s", edge.ID)
		}
	}
	for _, collection := range explicitQuestionCollections(c.Question, f.Records) {
		if !selectedCollections[collection] {
			return fmt.Errorf("explicitly requested collection %s omitted", collection)
		}
	}
	if replay {
		assertQuestionReplay(h.t, h, out)
	}
	return nil
}

func releaseSustainedCasesForIndex(f inferredDiscoveryFixture, index int) breadthCase {
	supported := make([]breadthCase, 0, len(f.Cases))
	for _, c := range f.Cases {
		if c.Refusal == "" {
			supported = append(supported, c)
		}
	}
	return supported[[]int{3, 7, 18, 21}[index]]
}

func runReleaseSustainedReplacements(t *testing.T, h *acceptanceHTTP, f inferredDiscoveryFixture, known map[string]schemacatalog.AutomaticRelationshipRecord, policyDigest string) {
	if h.ingestEvidence == nil || len(known) != len(f.Edges)+len(f.ControlEdges) {
		t.Fatal("sustained release requires observed autonomous relationship readiness")
	}
	work := releaseSustainedCases(t, f)
	history := ingestHistory{}
	for collection, docs := range f.Records {
		history[collection] = map[string]map[int64]ingestVersion{}
		for id, raw := range docs {
			history[collection][id] = map[int64]ingestVersion{1: {raw: raw}}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	offerCtx, stopOffers := context.WithCancel(ctx)
	defer stopOffers()
	acks := make(chan ingestAck, 64)
	writerDone := make(chan error, 1)
	answers := make(chan releaseSustainedAnswer, len(work)*2)
	start := time.Now()
	go func() { writerDone <- releaseSustainedOffers(offerCtx, h.server.URL, f.Records, start, acks) }()
	for wave := 0; wave < 2; wave++ {
		for caseIndex, c := range work {
			go func(wave, caseIndex int, c breadthCase) {
				if err := workloadWait(ctx, start.Add(time.Duration(wave)*12*time.Second)); err != nil {
					answers <- releaseSustainedAnswer{caseIndex: caseIndex, wave: wave, reply: sustainedReply{err: err}}
					return
				}
				minimum, err := ingestCompleted(ctx, h.db, h.warehouse)
				if err != nil || time.Since(start) >= releaseSustainedDuration {
					answers <- releaseSustainedAnswer{caseIndex: caseIndex, wave: wave, reply: sustainedReply{err: fmt.Errorf("question start: %w", err)}}
					return
				}
				began := time.Now()
				reply := followupLoadRequest(ctx, h.server.URL, map[string]any{"question": c.Question})
				answers <- releaseSustainedAnswer{caseIndex: caseIndex, wave: wave, minimum: minimum, reply: reply, started: began}
			}(wave, caseIndex, c)
		}
	}
	ages := map[string]*ingestQueueAge{}
	poll := time.NewTicker(200 * time.Millisecond)
	defer poll.Stop()
	var saved []releaseSustainedAnswer
	var admittedAt []time.Time
	var admissionMS, lagMS []float64
	var peak ingestBacklog
	submitted := 0
	failed := false
	fail := func(err error) {
		if !failed {
			t.Errorf("release sustained stop: %v", err)
		}
		failed = true
		stopOffers()
	}
	for writerDone != nil || len(saved) < len(work)*2 {
		select {
		case ack := <-acks:
			if ack.err != nil {
				fail(ack.err)
				continue
			}
			mutation := ack.mutation
			history[mutation.col][mutation.id][mutation.revision] = ingestVersion{raw: mutation.raw, op: mutation.op}
			submitted++
			admittedAt = append(admittedAt, ack.at)
			admissionMS = append(admissionMS, float64(ack.admission.Microseconds())/1000)
			lagMS = append(lagMS, float64(ack.lag.Microseconds())/1000)
		case err := <-writerDone:
			writerDone = nil
			if err != nil && !errors.Is(err, context.Canceled) {
				fail(err)
			}
		case answer := <-answers:
			saved = append(saved, answer)
			var out collectionapi.QuestionResult
			_ = json.Unmarshal(answer.reply.body, &out)
			unavailable := answer.reply.err != nil || answer.reply.status != 200 || out.Status != "answered"
			if unavailable {
				t.Logf("release_sustained_answer wave=%d case=%s status=%d answer=%s reason=%s elapsed_ms=%d attempts=%d body=%s", answer.wave, work[answer.caseIndex].Name, answer.reply.status, out.Status, out.Reason, answer.reply.elapsed.Milliseconds(), out.Attempts, strings.TrimSpace(string(answer.reply.body)))
				// Preserve the exact internal compatibility stage at the moment of
				// failure. The aggregate remains metadata-only and contains no raw
				// records, questions, credentials, or provider payloads.
				t.Logf("release_sustained_failure_preparation case=%s wave=%d stats=%+v", work[answer.caseIndex].Name, answer.wave, h.api.QuestionPreparationStats())
				fail(fmt.Errorf("supported question unavailable: %s", work[answer.caseIndex].Name))
			} else {
				t.Logf("release_sustained_answer wave=%d case=%s status=%d answer=%s elapsed_ms=%d attempts=%d queries=%d", answer.wave, work[answer.caseIndex].Name, answer.reply.status, out.Status, answer.reply.elapsed.Milliseconds(), out.Attempts, len(out.ExecutedQueries))
			}
		case <-poll.C:
			backlog, err := sampleIngest(ctx, h, ages)
			if err != nil {
				fail(err)
				continue
			}
			peak.Pending = max(peak.Pending, backlog.Pending)
			peak.PublicationAgeMS = max(peak.PublicationAgeMS, backlog.PublicationAgeMS)
			peak.SchemaPending = max(peak.SchemaPending, backlog.SchemaPending)
			peak.SchemaAgeMS = max(peak.SchemaAgeMS, backlog.SchemaAgeMS)
			if backlog.Pending > 32 || backlog.PublicationAgeMS > 10000 || backlog.SchemaAgeMS > 10000 {
				fail(fmt.Errorf("backlog stop bound: %+v", backlog))
			}
		case <-ctx.Done():
			t.Fatal("finite release sustained deadline", ctx.Err())
		}
	}
	for len(acks) > 0 {
		ack := <-acks
		if ack.err != nil {
			fail(ack.err)
			continue
		}
		mutation := ack.mutation
		history[mutation.col][mutation.id][mutation.revision] = ingestVersion{raw: mutation.raw, op: mutation.op}
		submitted++
		admittedAt = append(admittedAt, ack.at)
	}
	if submitted != int(releaseSustainedDuration/time.Second) || len(saved) != 8 {
		t.Errorf("incomplete offered workload: writes=%d answers=%d", submitted, len(saved))
	}
	for _, answer := range saved {
		overlap := 0
		for _, at := range admittedAt {
			if at.After(answer.started) && at.Before(answer.started.Add(answer.reply.elapsed)) {
				overlap++
			}
		}
		if overlap == 0 {
			t.Errorf("question did not overlap an admitted replacement: %s wave=%d", work[answer.caseIndex].Name, answer.wave)
		}
	}
	drainStart := time.Now()
	drained := false
	for time.Since(drainStart) < 20*time.Second {
		backlog, err := sampleIngest(ctx, h, ages)
		if err != nil {
			t.Error(err)
			break
		}
		if backlog.Pending == 0 && backlog.SchemaPending == 0 {
			drained = true
			break
		}
		_ = workloadWait(ctx, time.Now().Add(200*time.Millisecond))
	}
	if !drained {
		t.Error("release sustained backlog did not drain within 20 seconds")
	}
	oracleCtx, oracleCancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer oracleCancel()
	db, err := recordOpener(h.warehouse)(oracleCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, answer := range saved {
		if err := gradeReleaseSustained(oracleCtx, db, h, f, history, answer, policyDigest, false); err != nil {
			t.Errorf("wrong release answer %s wave=%d: %v", work[answer.caseIndex].Name, answer.wave, err)
		}
	}
	if drained {
		for caseIndex, c := range work[:2] {
			minimum, err := ingestCompleted(ctx, h.db, h.warehouse)
			if err != nil {
				t.Fatal(err)
			}
			reply := followupLoadRequest(ctx, h.server.URL, map[string]any{"question": c.Question})
			answer := releaseSustainedAnswer{caseIndex: caseIndex, wave: 2, minimum: minimum, reply: reply, started: time.Now().Add(-reply.elapsed)}
			if err := gradeReleaseSustained(oracleCtx, db, h, f, history, answer, policyDigest, true); err != nil {
				t.Errorf("wrong recovery answer %s: %v", c.Name, err)
			}
		}
	}
	t.Logf("release_sustained_preparation=%+v", h.api.QuestionPreparationStats())
	t.Logf("release_sustained_summary writes=%d answers=%d recovery=%d admission_p95_ms=%.3f schedule_lag_p95_ms=%.3f peak_backlog=%+v", submitted, len(saved), 2, workloadP95(admissionMS), workloadP95(lagMS), peak)
}

func TestReleaseSustainedRaw(t *testing.T) {
	raw, err := releaseSustainedRaw(`{"id":"x","nested":[{"active":true}]}`, 7)
	if err != nil || !json.Valid([]byte(raw)) {
		t.Fatal(err, raw)
	}
	var document map[string]json.RawMessage
	_ = json.Unmarshal([]byte(raw), &document)
	if string(document["id"]) != `"x"` || string(document["nested"]) != `[{"active":true}]` || string(document["__loadEpoch"]) != "7" {
		t.Fatal("neutral replacement changed fixture semantics", raw)
	}
}
