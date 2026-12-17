package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestFullListingMatchesTheSourceAndKeepsAMismatch(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{}
	records := &memRecords{}
	tokens := &memTokens{}
	total := int64(2)
	adapter := &stagedAdapter{stages: [][]Message{{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"b"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Restart: true}},
		{PartitionComplete: &PartitionComplete{Partition: "devices", FullListing: true, SourceTotal: &total}},
	}}}
	result, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, book, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.FullListing || book.row.Status != listingMatched || book.row.Seen != 2 || book.row.Unexplained != 0 || len(records.recs) != 2 {
		t.Fatalf("result %+v listing %+v", result, book.row)
	}

	total = 3
	adapter.stages = append(adapter.stages, []Message{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"b"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Restart: true}},
		{PartitionComplete: &PartitionComplete{Partition: "devices", FullListing: true, SourceTotal: &total}},
	})
	if _, err = Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, book, nil); err != nil {
		t.Fatal(err)
	}
	if book.row.Status != listingMismatch || book.row.Seen != 2 || book.row.Unexplained != 1 || len(records.recs) != 2 {
		t.Fatalf("listing %+v records %d", book.row, len(records.recs))
	}
}

func TestQuarantineExplainsWhyTheCollectionIsSmaller(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{}
	total := int64(2)
	result, err := Apply(context.Background(), staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"n":1}`)}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"ok"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Restart: true}},
		{PartitionComplete: &PartitionComplete{Partition: "devices", FullListing: true, SourceTotal: &total}},
	}}, ReadRequest{Partition: "devices"}, spec, &memRecords{}, &memTokens{}, book, &memQuarantine{objects: &memObjects{}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Written != 1 || result.Quarantined != 1 || book.row.Status != listingMatched || book.row.Seen != 2 || book.row.Quarantined != 1 || book.row.Unexplained != 0 {
		t.Fatalf("result %+v listing %+v", result, book.row)
	}
}

func TestResumeAddsUntilADiscardClearsTheCount(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{}
	adapter := &stagedAdapter{stages: [][]Message{{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"page-2"}`}},
	}, {
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"b"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Discard: true, Restart: true}},
	}}}
	if _, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, &memRecords{}, &memTokens{}, book, nil); err != nil {
		t.Fatal(err)
	}
	if book.row.Status != listingIncomplete || book.row.Seen != 1 || book.row.Restart {
		t.Fatalf("first page %+v", book.row)
	}
	if _, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, &memRecords{}, &memTokens{}, book, nil); err != nil {
		t.Fatal(err)
	}
	if book.row.Seen != 0 || !book.row.Restart || book.row.Status != listingIncomplete || book.state != `{"next":""}` {
		t.Fatalf("discard %+v state %s", book.row, book.state)
	}
}

func TestListingStoreFailureDoesNotPublishTheCount(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{fail: true}
	_, err := Apply(context.Background(), staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"page-2"}`}},
	}}, ReadRequest{Partition: "devices"}, spec, &memRecords{}, &memTokens{}, book, nil)
	if err == nil || book.rowOK || book.have {
		t.Fatalf("err %v listing %v checkpoint %v", err, book.rowOK, book.have)
	}
}

func TestListingRowSurvivesReopen(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable ingest control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("ingestl%d", time.Now().UnixNano())
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	progress, err := NewProgress(db, namespace, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = progress.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_ingest.listings WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_ingest.tokens WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})
	total := int64(1)
	_, err = Apply(ctx, staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Restart: true}},
		{PartitionComplete: &PartitionComplete{Partition: "devices", FullListing: true, SourceTotal: &total}},
	}}, ReadRequest{Partition: "devices"}, spec, &memRecords{}, &memTokens{}, progress.Cursor(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	var seen, unexplained int64
	var status, state string
	var source sql.NullInt64
	err = reopened.QueryRowContext(ctx, `SELECT seen, source_total, status, unexplained FROM lake_ingest.listings WHERE namespace=$1`, namespace).Scan(&seen, &source, &status, &unexplained)
	if err != nil {
		t.Fatal(err)
	}
	if seen != 1 || !source.Valid || source.Int64 != 1 || status != listingMatched || unexplained != 0 {
		t.Fatalf("seen %d source %v status %s unexplained %d", seen, source, status, unexplained)
	}
	if err = reopened.QueryRowContext(ctx, `SELECT state FROM lake_ingest.checkpoints WHERE namespace=$1`, namespace).Scan(&state); err != nil || state != `{"next":""}` {
		t.Fatalf("checkpoint %s err %v", state, err)
	}
}

type memOwner struct {
	partition string
	touched   time.Time
}

type memBook struct {
	memStore
	row      Listing
	rowOK    bool
	fail     bool
	seen     map[string]struct{}
	owned    map[string]memOwner
	incident string
	ticks    int
}

func (m *memBook) CommitListing(_ context.Context, partition, state string, discard, restart bool, delta listingDelta) error {
	if m.fail {
		return fmt.Errorf("listing store unavailable")
	}
	if state != "" {
		if err := validCheckpoint(state); err != nil {
			return err
		}
		m.state = state
		m.have = true
	}
	fresh := !m.rowOK || m.row.Status != listingIncomplete || m.row.Restart || discard
	if fresh {
		m.seen = map[string]struct{}{}
	}
	next := nextListing(m.row, m.rowOK, discard, restart, delta)
	now := m.clock()
	if discard {
		next.StartedAt = time.Time{}
	} else if next.StartedAt.IsZero() {
		next.StartedAt = now
	}
	if !discard {
		if m.seen == nil {
			m.seen = map[string]struct{}{}
		}
		if m.owned == nil {
			m.owned = map[string]memOwner{}
		}
		for _, id := range delta.SeenIDs {
			m.seen[id] = struct{}{}
		}
		for _, id := range delta.TouchedIDs {
			m.owned[id] = memOwner{partition: partition, touched: now}
		}
		for _, id := range delta.RemovedIDs {
			if own, ok := m.owned[id]; ok && own.partition == partition {
				delete(m.owned, id)
			}
		}
	}
	m.row = next
	m.rowOK = true
	return nil
}

func (m *memBook) clock() time.Time {
	m.ticks++
	return time.Unix(0, int64(m.ticks)*int64(time.Millisecond)).UTC()
}

func (m *memBook) Reconcile(_ context.Context, partition string) (ReconcilePlan, error) {
	if !m.rowOK || !m.row.Full || (m.row.Status != listingMatched && m.row.Status != listingUnlabeled && m.row.Status != listingMismatch) {
		return ReconcilePlan{}, nil
	}
	if m.row.Status == listingMismatch {
		m.incident = incidentMismatch
		return ReconcilePlan{Incident: incidentMismatch}, nil
	}
	var candidates []string
	owned := 0
	for id, own := range m.owned {
		if own.partition != partition {
			continue
		}
		owned++
		if _, ok := m.seen[id]; ok || m.row.StartedAt.IsZero() || !own.touched.Before(m.row.StartedAt) {
			continue
		}
		candidates = append(candidates, id)
	}
	if holdMassDeletion(owned, len(candidates)) {
		m.incident = incidentMass
		return ReconcilePlan{Held: len(candidates), Incident: incidentMass}, nil
	}
	m.incident = ""
	sort.Strings(candidates)
	return ReconcilePlan{Delete: candidates}, nil
}

func (m *memBook) Release(_ context.Context, partition string, ids []string) error {
	for _, id := range ids {
		if own, ok := m.owned[id]; ok && own.partition == partition {
			delete(m.owned, id)
		}
	}
	m.incident = ""
	return nil
}

func (m *memBook) FinishListing(_ context.Context, _ string, finish listingFinish) error {
	if m.fail {
		return fmt.Errorf("listing store unavailable")
	}
	if !m.rowOK {
		m.row = Listing{Status: listingIncomplete}
	}
	m.row = finishListing(m.row, finish)
	m.rowOK = true
	return nil
}

type stagedAdapter struct {
	stages [][]Message
	n      int
}

func (stagedAdapter) Capabilities() Capabilities                           { return Capabilities{} }
func (stagedAdapter) Validate(json.RawMessage) error                       { return nil }
func (stagedAdapter) Check(context.Context, json.RawMessage, Handle) error { return nil }
func (stagedAdapter) Discover(context.Context, json.RawMessage, Handle) (json.RawMessage, error) {
	return json.RawMessage(`{"streams":[]}`), nil
}
func (s *stagedAdapter) Read(_ context.Context, _ ReadRequest, emit func(Message) error) error {
	if s.n >= len(s.stages) {
		return nil
	}
	stage := s.stages[s.n]
	s.n++
	for _, msg := range stage {
		if err := emit(msg); err != nil {
			return err
		}
	}
	return nil
}
