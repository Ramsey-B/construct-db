package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func smallReaderQuery() ReaderQuery {
	return ReaderQuery{Scopes: []ReaderQueryScope{{Alias: "items", IDs: []string{"one"}}}, Operations: []ReaderQueryOperation{{Kind: "numeric_matches", Scope: "items", FieldPath: `$["value"]`, Operator: "eq", Number: "0.123456789123456781"}}}
}

func TestReaderQueryValidation(t *testing.T) {
	if err := validateReaderQuery(smallReaderQuery()); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ReaderQuery){
		"no scopes":           func(q *ReaderQuery) { q.Scopes = nil },
		"duplicate alias":     func(q *ReaderQuery) { q.Scopes = append(q.Scopes, q.Scopes[0]) },
		"duplicate ids":       func(q *ReaderQuery) { q.Scopes[0].IDs = []string{"one", "one"} },
		"no selection":        func(q *ReaderQuery) { q.Scopes[0].IDs = nil },
		"two selections":      func(q *ReaderQuery) { q.Scopes[0].Selector = MetadataSelector{"kind": "item"} },
		"empty selector":      func(q *ReaderQuery) { q.Scopes[0].IDs = nil; q.Scopes[0].Selector = MetadataSelector{} },
		"unknown scope":       func(q *ReaderQuery) { q.Operations[0].Scope = "other" },
		"sql":                 func(q *ReaderQuery) { q.Operations[0].Kind = "sql" },
		"operator injection":  func(q *ReaderQuery) { q.Operations[0].Operator = "= 1 OR true" },
		"numeric coercion":    func(q *ReaderQuery) { q.Operations[0].Number = "true" },
		"mixed operation":     func(q *ReaderQuery) { q.Operations[0].RightScope = "items" },
		"too many operations": func(q *ReaderQuery) { q.Operations = make([]ReaderQueryOperation, 64) },
		"too many ids":        func(q *ReaderQuery) { q.Scopes[0].IDs = make([]string, 1001) },
	} {
		t.Run(name, func(t *testing.T) {
			q := smallReaderQuery()
			change(&q)
			if validateReaderQuery(q) == nil {
				t.Fatal("invalid plan accepted")
			}
		})
	}
	q := smallReaderQuery()
	q.Scopes[0].IDs = nil
	q.Scopes[0].Selector = MetadataSelector{"kind": "item"}
	q.Operations = []ReaderQueryOperation{{Kind: "assess_keys", Scope: "items", RightScope: "items", Keys: [][2]string{{`$["account"]`, `$["account"]`}, {`$["id"]`, `$["id"]`}}}}
	if err := validateReaderQuery(q); err != nil {
		t.Fatal(err)
	}
}

func TestReaderQueryStrictInputBeforeDatabase(t *testing.T) {
	for _, body := range []string{
		`{"version":1,"version":1}`, `{"version":1,"tenant":"a","binding":"b","query":{"sql":"SELECT 1"}}`,
		`{} {}`, `null`, `{"version":2}`, strings.Repeat(" ", readerRequestBytes+1),
	} {
		var out bytes.Buffer
		// Nil db proves malformed/oversized plans fail before opening a session.
		if err := serveReaderQuery(context.Background(), nil, DefaultQueryBudget(), nil, strings.NewReader(body), &out); err == nil || out.Len() != 0 {
			t.Fatal("accepted bad input or returned partial data", err)
		}
	}
}

func TestReaderQueryOutputBound(t *testing.T) {
	for _, keep := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		w := &queryOutput{remaining: 4, keep: keep, cancel: cancel}
		if n, err := w.Write([]byte("1234")); n != 4 || err != nil || ctx.Err() != nil {
			t.Fatal(n, err)
		}
		if n, err := w.Write([]byte("5678")); n != 4 || err != nil || !w.exceeded || !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatal(n, err)
		}
		_, _ = w.Write([]byte("more"))
		if (keep && w.buf.String() != "1234") || (!keep && w.buf.Len() != 0) {
			t.Fatal("unbounded or leaked output")
		}
		cancel()
	}
}

func TestReaderQueryWireIsLossless(t *testing.T) {
	query := smallReaderQuery()
	query.Operations = []ReaderQueryOperation{{Kind: "assess_keys", Scope: "items", RightScope: "items", Keys: [][2]string{{"left", "right"}}}}
	body, err := json.Marshal(readerQueryRequest{1, "tenant", "binding", query})
	if err != nil {
		t.Fatal(err)
	}
	var decoded readerQueryRequest
	if err = decodeReaderJSON(body, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(string(body), `["left","right"]`, `["left","right","discarded"]`, 1),
		strings.Replace(string(body), `"tenant":`, `"Tenant":`, 1),
		strings.Replace(string(body), `"tenant":"tenant"`, `"tenant":"tenant","tenant":"different"`, 1),
	} {
		if err = decodeReaderJSON([]byte(bad), &decoded); !errors.Is(err, ErrReaderProtocol) {
			t.Fatal("lossy decode accepted", err)
		}
	}
}
