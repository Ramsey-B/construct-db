package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestIssuedTokenIsReusedAndUnissuedTokenIsRejected(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	records := &memRecords{}
	tokens := &memTokens{}
	store := &failStore{}
	adapter := staticAdapter{messages: []Message{
		{Record: &Record{Stream: "devices", Partition: "devices", Data: json.RawMessage(`{"id":"a","n":1}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"page-2"}`}},
	}}
	store.fail = true
	if _, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, store, nil); err == nil {
		t.Fatal("checkpoint failure was ignored")
	}
	if records.issues != 1 || records.accepted != 1 || store.have {
		t.Fatalf("issued %d accepted %d stored %v", records.issues, records.accepted, store.have)
	}
	store.fail = false
	if _, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, store, nil); err != nil {
		t.Fatal(err)
	}
	if records.issues != 1 || records.ops["a"] == "" || !store.have {
		t.Fatalf("retry minted a token or dropped the write: %+v", records)
	}
	if err := records.Submit(context.Background(), []RecordWrite{{
		Key:         jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "contoso", CollectionID: "devices"}, RecordID: "a"},
		OperationID: "not-an-issued-token", Raw: []byte(`{"id":"a","n":1}`),
	}}); err == nil {
		t.Fatal("unissued token was admitted")
	}
}

func TestDeleteCarriesNoBodyAndBatchesStayInsideAdmission(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices"}
	records := &memRecords{}
	body := []byte(`{"id":"gone"}`)
	adapter := staticAdapter{messages: []Message{
		{Removed: &Removed{Stream: "devices", Partition: "devices", Data: body}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"done":true}`}},
	}}
	result, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, &memTokens{}, &memStore{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Deleted != 1 || len(records.recs["gone"]) != 0 {
		t.Fatalf("delete result %+v body %q", result, records.recs["gone"])
	}

	wide := &memRecords{}
	n := MaxSubmitRecords + 1
	messages := make([]Message, 0, n+1)
	for i := 0; i < n; i++ {
		messages = append(messages, Message{Record: &Record{
			Stream: "devices", Partition: "devices",
			Data: json.RawMessage(fmt.Sprintf(`{"id":"r%04d"}`, i)),
		}})
	}
	messages = append(messages, Message{Checkpoint: &Checkpoint{Partition: "devices", State: `{"done":true}`}})
	if _, err = Apply(context.Background(), staticAdapter{messages: messages}, ReadRequest{Partition: "devices"}, spec, wide, &memTokens{}, &memStore{}, nil); err != nil {
		t.Fatal(err)
	}
	if wide.submits < 2 || wide.issues != n {
		t.Fatalf("submits %d issues %d", wide.submits, wide.issues)
	}
}

func TestNextLinkMustStayOnTheSourceHost(t *testing.T) {
	var followed bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("$skiptoken") != "" {
			followed = true
			http.Error(w, "followed", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":[{"id":"1","deviceName":"a"}],"@odata.count":2,"@odata.nextLink":"http://169.254.169.254/latest/meta-data"}`))
	}))
	defer server.Close()
	store := &memStore{}
	records := &memRecords{}
	result, err := Apply(context.Background(), OData{}, ReadRequest{
		Config:    config(server.URL, 1),
		Handle:    Handle{Authorization: "Bearer sim"},
		Partition: "managedDevices",
	}, Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices"}, records, &memTokens{}, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	if followed || result.FullListing || result.Written != 1 || records.issues != 1 || store.have {
		t.Fatalf("followed %v result %+v issued %d checkpoint %v", followed, result, records.issues, store.have)
	}
}

type staticAdapter struct {
	messages []Message
}

func (staticAdapter) Capabilities() Capabilities                           { return Capabilities{} }
func (staticAdapter) Validate(json.RawMessage) error                       { return nil }
func (staticAdapter) Check(context.Context, json.RawMessage, Handle) error { return nil }
func (staticAdapter) Discover(context.Context, json.RawMessage, Handle) (json.RawMessage, error) {
	return json.RawMessage(`{"streams":[]}`), nil
}
func (s staticAdapter) Read(_ context.Context, _ ReadRequest, emit func(Message) error) error {
	for _, msg := range s.messages {
		if err := emit(msg); err != nil {
			return err
		}
	}
	return nil
}

type memRecords struct {
	recs     map[string][]byte
	ops      map[string]string
	issued   map[string]tokenFact
	issues   int
	submits  int
	accepted int
	failAt   int
}

type tokenFact struct {
	recordID string
	digest   string
	deleted  bool
}

func (m *memRecords) Issue(_ context.Context, key jsonprofile.RecordKey) (string, error) {
	m.issues++
	op := fmt.Sprintf("lq1.%d.%d.%032x.%064x", m.issues, m.issues+1, m.issues, m.issues)
	if m.issued == nil {
		m.issued = map[string]tokenFact{}
	}
	m.issued[op] = tokenFact{recordID: key.RecordID}
	return op, nil
}

func (m *memRecords) Submit(_ context.Context, batch []RecordWrite) error {
	if m.failAt > 0 && m.accepted+1 == m.failAt {
		return ErrBackpressure
	}
	if len(batch) > MaxSubmitRecords {
		return errors.New("batch exceeds record limit")
	}
	seen := map[string]bool{}
	size := 0
	for _, item := range batch {
		fact, ok := m.issued[item.OperationID]
		if !ok || fact.recordID != item.Key.RecordID {
			return errors.New("operation was not issued for this record")
		}
		if item.Deleted && len(item.Raw) != 0 {
			return errors.New("delete must not contain raw data")
		}
		if seen[item.Key.RecordID] {
			return errors.New("duplicate record in batch")
		}
		seen[item.Key.RecordID] = true
		weight := len(item.Raw) + len(item.Key.TenantID) + len(item.Key.CollectionID) + len(item.Key.RecordID) + len(item.OperationID)
		size += weight
		sum := sha256.Sum256(item.Raw)
		digest := hex.EncodeToString(sum[:])
		if fact.digest == "" {
			fact.digest = digest
			fact.deleted = item.Deleted
			m.issued[item.OperationID] = fact
		} else if fact.digest != digest || fact.deleted != item.Deleted {
			return errors.New("operation reused with different content")
		}
	}
	if len(batch) > 1 && size > MaxSubmitBytes {
		return errors.New("batch exceeds byte limit")
	}
	m.submits++
	for _, item := range batch {
		if m.recs == nil {
			m.recs = map[string][]byte{}
			m.ops = map[string]string{}
		}
		if previous, ok := m.ops[item.Key.RecordID]; ok && previous != item.OperationID && !item.Deleted {
			return errors.New("record changed operation id")
		}
		m.recs[item.Key.RecordID] = append([]byte(nil), item.Raw...)
		m.ops[item.Key.RecordID] = item.OperationID
		m.accepted++
	}
	return nil
}

type memTokens struct {
	m map[TokenKey]string
}

func (m *memTokens) Get(_ context.Context, key TokenKey) (string, bool, error) {
	op, ok := m.m[key]
	return op, ok, nil
}

func (m *memTokens) Put(_ context.Context, key TokenKey, operationID string) error {
	if m.m == nil {
		m.m = map[TokenKey]string{}
	}
	if previous, ok := m.m[key]; ok && previous != operationID {
		return errors.New("token changed")
	}
	m.m[key] = operationID
	return nil
}

type failStore struct {
	memStore
	fail bool
}

func (f *failStore) Put(ctx context.Context, partition, state string) error {
	if f.fail {
		return errors.New("checkpoint store unavailable")
	}
	return f.memStore.Put(ctx, partition, state)
}

func TestOversizedRecordIsQuarantinedAndTheNextRecordIsAdmitted(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	prefix := []byte(`{"id":"big","blob":"`)
	suffix := []byte(`"}`)
	raw := make([]byte, jsonprofile.MaxRecordBytes+1)
	copy(raw, prefix)
	for i := len(prefix); i < len(raw)-len(suffix); i++ {
		raw[i] = 'a'
	}
	copy(raw[len(raw)-len(suffix):], suffix)
	objects := &memObjects{}
	held := &memQuarantine{objects: objects}
	records := &memRecords{}
	store := &memStore{}
	result, err := Apply(context.Background(), staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: raw}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"ok","n":1}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"done"}`}},
	}}, ReadRequest{Partition: "devices"}, spec, records, &memTokens{}, store, held)
	if err != nil {
		t.Fatal(err)
	}
	if result.Written != 1 || result.Quarantined != 1 || len(records.recs["ok"]) == 0 || len(records.recs["big"]) != 0 || !store.have {
		t.Fatalf("result %+v checkpoint %v", result, store.have)
	}
	if len(held.items) != 1 || held.items[0].RecordID != "big" || held.items[0].Reason != reasonTooLarge {
		t.Fatalf("quarantine %+v", held.items)
	}
	if len(objects.bodies) != 1 {
		t.Fatalf("objects %d", len(objects.bodies))
	}
	for _, body := range objects.bodies {
		if len(body) != len(raw) || string(body[:len(prefix)]) != string(prefix) {
			t.Fatal("quarantine object is not the source record")
		}
	}
}

func TestQuarantineFailureDoesNotAdvanceTheCheckpoint(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	objects := &memObjects{fail: errors.New("bucket unavailable")}
	held := &memQuarantine{objects: objects}
	records := &memRecords{}
	store := &memStore{}
	_, err := Apply(context.Background(), staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"note":"SECRET-BODY-SENTINEL"}`)}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"ok"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"no"}`}},
	}}, ReadRequest{Partition: "devices"}, spec, records, &memTokens{}, store, held)
	if err == nil || strings.Contains(err.Error(), "SECRET-BODY-SENTINEL") || store.have || records.accepted != 0 || len(held.items) != 0 {
		t.Fatalf("err %v checkpoint %v accepted %d", err, store.have, records.accepted)
	}
}

func TestDefectRateStopsBeforeTheCheckpoint(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	messages := make([]Message, 0, 101)
	for i := 0; i < quarantineSample-2; i++ {
		messages = append(messages, Message{Record: &Record{Partition: "devices", Data: json.RawMessage(fmt.Sprintf(`{"id":"r%04d"}`, i))}})
	}
	messages = append(messages,
		Message{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"n":1}`)}},
		Message{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"n":2}`)}},
		Message{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"no"}`}},
	)
	objects := &memObjects{}
	held := &memQuarantine{objects: objects}
	records := &memRecords{}
	store := &memStore{}
	result, err := Apply(context.Background(), staticAdapter{messages: messages}, ReadRequest{Partition: "devices"}, spec, records, &memTokens{}, store, held)
	if !errors.Is(err, ErrDefectRate) || store.have || records.accepted != 0 || result.Quarantined != 2 || len(held.items) != 2 {
		t.Fatalf("err %v result %+v checkpoint %v accepted %d held %d", err, result, store.have, records.accepted, len(held.items))
	}
}

func TestMissingIDWithoutAStoreDoesNotAdvance(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	records := &memRecords{}
	store := &memStore{}
	_, err := Apply(context.Background(), staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"n":1}`)}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"ok"}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"no"}`}},
	}}, ReadRequest{Partition: "devices"}, spec, records, &memTokens{}, store, nil)
	if err == nil || err.Error() != reasonNoID || store.have || records.accepted != 0 {
		t.Fatalf("err %v checkpoint %v accepted %d", err, store.have, records.accepted)
	}
}

type memObjects struct {
	fail   error
	bodies map[string][]byte
}

func (m *memObjects) Put(_ context.Context, key string, body []byte) error {
	if m.fail != nil {
		return m.fail
	}
	if m.bodies == nil {
		m.bodies = map[string][]byte{}
	}
	m.bodies[key] = append([]byte(nil), body...)
	return nil
}

type memQuarantine struct {
	objects *memObjects
	items   []Defect
}

func (m *memQuarantine) Put(ctx context.Context, item Defect) error {
	sum := sha256.Sum256(item.Body)
	if err := m.objects.Put(ctx, hex.EncodeToString(sum[:]), item.Body); err != nil {
		return err
	}
	m.items = append(m.items, item)
	return nil
}
