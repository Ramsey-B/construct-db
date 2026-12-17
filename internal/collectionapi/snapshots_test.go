package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type snapshotPageTestPort struct {
	*snapshotTestPort
	scope jsonprofile.Collection
	token string
}

func (p *snapshotPageTestPort) StartQuerySnapshotPage(_ context.Context, c jsonprofile.Collection, token string, q Query) (RecordPage, error) {
	p.scope, p.token, p.query = c, token, q
	return RecordPage{PageComplete: true, Snapshot: &p.metadata.Reference, ExecutedQueries: []Query{q}}, nil
}

func TestSnapshotPageOptionalPort(t *testing.T) {
	base, id := questionFixture(t)
	q := followUpTestQuery(id)
	ref := QuerySnapshot{Collection: "things", Token: "retained", ExpiresAt: time.Now().Add(time.Minute)}
	port := &snapshotTestPort{questionPorts: base, metadata: SnapshotMetadata{Reference: ref}}
	scope := jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}
	e := snapshotExecutor{port: port, scope: scope, token: ref.Token}
	if _, err := e.StartRecordPage(context.Background(), scope, q); !errors.Is(err, ErrUnsupported) {
		t.Fatal("missing optional paging silently used current data", err)
	}
	pager := &snapshotPageTestPort{snapshotTestPort: port}
	e.port = pager
	// Output rerooting must not change the retained token's authorization route.
	page, err := e.StartRecordPage(context.Background(), jsonprofile.Collection{TenantID: "tenant", CollectionID: "related"}, q)
	if err != nil || pager.scope != scope || pager.token != ref.Token || !reflect.DeepEqual(page.Snapshot, &ref) || !reflect.DeepEqual(pager.query, q) {
		t.Fatal("lost retained route/reference/query", page, err)
	}
	for _, executor := range []Executor{port, pager} {
		s, err := New(base, base, executor, func(*http.Request) (string, error) { return "tenant", nil })
		if err != nil {
			t.Fatal(err)
		}
		wire, _ := json.Marshal(map[string]any{"token": ref.Token, "query": q})
		w := request(s, "POST", "/v2/collections/things/queries/snapshots/page", string(wire), nil)
		want := 422
		if executor == pager {
			want = 200
		}
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
		for _, body := range []string{`{"token":"retained"}`, `{"token":"","query":{}}`, `{"token":"retained","query":{},"tenant":"other"}`} {
			w = request(s, "POST", "/v2/collections/things/queries/snapshots/page", body, nil)
			if w.Code != 400 {
				t.Fatal("invalid request accepted", w.Code, w.Body.String())
			}
		}
	}
}

func TestSnapshotTimestampStrictKeys(t *testing.T) {
	for _, tc := range []struct {
		wire  string
		valid bool
	}{
		{`{"collection":"things","token":"opaque","expires_at":"2026-10-14T12:34:56.123456789Z"}`, true},
		{`{"expires_at":"invalid"}`, false},
		{`{"expires_at":{}}`, false},
		{`{"expires_at":null}`, false},
		{`{"Expires_at":"2026-10-14T12:34:56Z"}`, false},
		{`{"expires_at":"2026-10-14T12:34:56Z","unknown":1}`, false},
	} {
		if got := strictKeys([]byte(tc.wire), reflect.TypeOf(QuerySnapshot{})); got != tc.valid {
			t.Fatalf("strictKeys(%s)=%t", tc.wire, got)
		}
	}
}

type snapshotTestPort struct {
	*questionPorts
	metadata      SnapshotMetadata
	startPage     *RecordPage
	expired       bool
	snapshotCalls int
}

func (p *snapshotTestPort) StartQuerySnapshot(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	if p.startPage != nil {
		return Result{Page: p.startPage}, nil
	}
	r, err := p.questionPorts.Execute(ctx, c, q)
	r.Snapshot = &p.metadata.Reference
	return r, err
}

func TestSnapshotStartPageEnvelope(t *testing.T) {
	base, id := questionFixture(t)
	q := followUpTestQuery(id)
	q.Plan.Mode = "records"
	ref := QuerySnapshot{Collection: "things", Token: "retained", ExpiresAt: time.Now().Add(time.Minute)}
	p := &snapshotTestPort{questionPorts: base, startPage: &RecordPage{Snapshot: &ref, PageComplete: true, HasMore: true, NextCursor: "child", Records: []QueryRecord{{ID: "a", Raw: `{}`}}, ExecutedQueries: []Query{q}}}
	s, err := New(base, base, p, func(*http.Request) (string, error) { return "tenant", nil })
	if err != nil {
		t.Fatal(err)
	}
	wire, _ := json.Marshal(q)
	w := request(s, "POST", "/v2/collections/things/queries/snapshots/start", string(wire), nil)
	var body map[string]json.RawMessage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil || string(body["page_complete"]) != "true" || body["count"] != nil || body["complete"] != nil || body["snapshot"] == nil {
		t.Fatal("initial page serialized as whole result", w.Code, w.Body.String())
	}
	for _, invalid := range []RecordPage{{PageComplete: true}, {Snapshot: &ref, ExecutedQueries: []Query{q}}, {Snapshot: &ref, PageComplete: true}} {
		p.startPage = &invalid
		w = request(s, "POST", "/v2/collections/things/queries/snapshots/start", string(wire), nil)
		if w.Code != 422 {
			t.Fatal("invalid page released", w.Code, w.Body.String())
		}
	}
}
func (p *snapshotTestPort) ReadQuerySnapshot(context.Context, jsonprofile.Collection, string) (SnapshotMetadata, error) {
	if p.expired {
		return SnapshotMetadata{}, ErrCursorExpired
	}
	return p.metadata, nil
}
func (p *snapshotTestPort) ExecuteQuerySnapshot(_ context.Context, c jsonprofile.Collection, _ string, q Query) (Result, error) {
	p.snapshotCalls++
	if p.expired {
		return Result{}, ErrCursorExpired
	}
	if !SnapshotQueryCompatible(c.TenantID, p.metadata.Query, q) {
		return Result{}, ErrInvalid
	}
	p.query = q
	return Result{Complete: true, Count: 42, Snapshot: &p.metadata.Reference}, nil
}
func (*snapshotTestPort) CloseQuerySnapshot(context.Context, jsonprofile.Collection, string) error {
	return nil
}

func TestQuestionSnapshotHistoricalMetadata(t *testing.T) {
	for _, test := range []string{"historical", "expired-before", "expired-during", "altered-prior", "new-scope", "new-receipt"} {
		t.Run(test, func(t *testing.T) {
			base, id := questionFixture(t)
			q := followUpTestQuery(id)
			ref := QuerySnapshot{Collection: "things", Token: "opaque-test-reference", ExpiresAt: time.Now().Add(time.Minute)}
			p := &snapshotTestPort{questionPorts: base, metadata: SnapshotMetadata{Reference: ref, Query: q, Schemas: map[string]SnapshotSchema{"things": {Header: Schema{State: "ready", Generation: 6, Source: "old-private-source", Complete: true}, Fields: base.page.Fields}}}}
			base.page.Fields = nil // current catalog no longer has the old fields
			calls := 0
			s, err := NewWithOptions(base, base, p, func(*http.Request) (string, error) { return "tenant", nil }, Options{Planner: proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				var m QuestionContext
				if json.Unmarshal(body, &m) != nil || m.FollowUp == nil || m.FollowUp.DataPolicy != "previous_snapshot" || len(m.Collections) != 1 || len(m.Collections[0].Fields) == 0 {
					t.Fatal("historical context missing", string(body))
				}
				for _, secret := range []string{ref.Token, "old-private-source", "never_send_sample"} {
					if strings.Contains(string(body), secret) {
						t.Fatal("snapshot internals leaked")
					}
				}
				if test == "expired-during" {
					p.expired = true
				}
				return queryProposal(q.Plan), nil
			})})
			if err != nil {
				t.Fatal(err)
			}
			f := QuestionFollowUp{DataPolicy: "previous_snapshot", Query: q, Snapshot: &ref}
			in := QuestionRequest{Question: "How many of those?", FollowUp: &f, Limits: q.Limits}
			status := 200
			switch test {
			case "expired-before":
				p.expired = true
				status = 410
			case "expired-during":
				status = 410
			case "altered-prior":
				f.Query.Plan.Predicates = nil
				status = 400
			case "new-scope":
				in.Scope = []QuestionScope{{Collection: "things"}, {Collection: "new"}}
				status = 422
			case "new-receipt":
				in.Scope = []QuestionScope{{Collection: "things", After: []After{{RecordID: "r", OperationID: "new-write"}}}}
				status = 409
			}
			wire, _ := json.Marshal(in)
			w := request(s, "POST", "/v2/questions", string(wire), nil)
			if w.Code != status {
				t.Fatalf("status=%d want=%d %s", w.Code, status, w.Body.String())
			}
			if status == 200 {
				var out QuestionResult
				if json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || out.FollowUp == nil || out.FollowUp.DataPolicy != "previous_snapshot" || out.FollowUp.Snapshot.Token != ref.Token || p.query.Collections[0].Generation != 6 || p.executions != 0 || p.snapshotCalls != 1 {
					t.Fatal(w.Body.String())
				}
			} else if test != "expired-during" && calls != 0 {
				t.Fatal("invalid snapshot spent inference")
			}
		})
	}
}

type snapshotFieldsTestPort struct{ *snapshotTestPort }

func (p *snapshotFieldsTestPort) QuerySnapshotFields(_ context.Context, c jsonprofile.Collection, token, col string, q FieldSearch) (FieldPage, error) {
	if c.TenantID != "tenant" || c.CollectionID != "things" || token != "retained" || col != "things" {
		return FieldPage{}, ErrMissing
	}
	return FieldPage{Generation: q.Generation, Fields: []jsonprofile.Field{{ID: "field", Path: `$["name"]`}}}, nil
}
func (p *snapshotFieldsTestPort) QuerySnapshotField(context.Context, jsonprofile.Collection, string, string, int64, string) (FieldPage, error) {
	return FieldPage{}, ErrUnsupported
}
func TestSnapshotFieldsHTTP(t *testing.T) {
	base, _ := questionFixture(t)
	p := &snapshotFieldsTestPort{&snapshotTestPort{questionPorts: base}}
	s, err := New(base, base, p, func(*http.Request) (string, error) { return "tenant", nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"token":"retained","collection":"things","search":{"generation":1,"limit":100}}`, 200},
		{`{"token":"retained","collection":"things","search":{"generation":1,"limit":101}}`, 400},
		{`{"token":"wrong","collection":"things","search":{"generation":1,"limit":100}}`, 404},
	} {
		w := request(s, "POST", "/v2/collections/things/queries/snapshots/fields", tc.body, nil)
		if w.Code != tc.status || !json.Valid(w.Body.Bytes()) {
			t.Fatalf("status %d, valid JSON %t", w.Code, json.Valid(w.Body.Bytes()))
		}
	}
}
