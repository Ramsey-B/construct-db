package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"jsonstorage/internal/records"
)

func TestDirectReaderBoundary(t *testing.T) {
	if referenceReadersEnabled {
		t.Skip("explicit native reference qualification build")
	}
	ctx := context.Background()
	// Nil handles prove rejection happens before any database operation.
	_, a := OpenQuerySession(ctx, nil, "a", DefaultQueryBudget())
	_, b := OpenLearningQuerySession(ctx, nil, "a", DefaultQueryBudget(), nil)
	_, c := ReadReference(ctx, nil, nil, "a", "r")
	_, d := ReadExactNumbers(ctx, nil, "a", []string{"r"}, nil, ExactNumberLimits{})
	var output bytes.Buffer
	e := ServeReaderQuery(ctx, nil, DefaultQueryBudget(), nil, nil, &output)
	for _, err := range []error{a, b, c, d, e} {
		if !errors.Is(err, ErrUnguardedReader) {
			t.Fatal("unguarded entry did not fail closed", err)
		}
	}
	if output.Len() != 0 {
		t.Fatal("unguarded entry wrote output")
	}
}

func TestReadRequiresMatchingGuard(t *testing.T) {
	s := &Store{}
	for _, reader := range []GuardedReader{nil, (*ReaderClient)(nil), (*ReaderPool)(nil), &ReaderClient{}, &ReaderPool{}, &ReaderClient{guard: &ReaderGuard{s: &Store{}}}} {
		if _, err := Read(context.Background(), s, reader, "a", "r"); !errors.Is(err, ErrInvalid) {
			t.Fatal("accepted invalid/unrelated guard", err)
		}
	}
}

func TestReferenceBuildCannotServeDedicatedWorker(t *testing.T) {
	if !referenceReadersEnabled {
		t.Skip("requires explicit reference qualification build")
	}
	ctx := context.Background()
	for _, err := range []error{
		RunReaderWorker(ctx, ReaderWorkerConfig{}, "", nil, nil),
		RunPooledReaderWorker(ctx, ReaderWorkerConfig{}, "", nil, nil),
	} {
		if !errors.Is(err, ErrReferenceWorker) {
			t.Fatal("reference executable accepted worker entry", err)
		}
	}
}

func TestPointReaderProtocol(t *testing.T) {
	query := ReaderQuery{Point: &ReaderPointQuery{ID: "r", Revision: 1}}
	if err := validateReaderQuery(query); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []ReaderQuery{
		{Point: &ReaderPointQuery{ID: "r"}},
		{Point: &ReaderPointQuery{Revision: 1}},
		{Point: &ReaderPointQuery{ID: "r", Revision: -1}},
		{Point: query.Point, Scopes: smallReaderQuery().Scopes},
		{Point: query.Point, Operations: smallReaderQuery().Operations},
	} {
		if validateReaderQuery(invalid) == nil {
			t.Fatal("invalid point plan accepted")
		}
	}
	body, _ := json.Marshal(readerQueryRequest{readerQueryVersion, "a", "binding", query})
	data := `{"n":9007199254740993,"v":0.123456789123456781}`
	result := ReaderQueryResult{Version: readerQueryVersion, RequestHash: records.Hash(body), Point: &ReaderPointResult{Found: true, Data: data, Hash: records.Hash([]byte(data)), Metadata: `{}`}}
	encoded, _ := json.Marshal(result)
	got, err := validateReaderResult(context.Background(), encoded, body, query)
	if err != nil || got.Point.Data != data {
		t.Fatal("lossy point response", got, err)
	}
	for _, bad := range []*ReaderPointResult{
		nil,
		{Found: false, Data: data},
		{Found: false, Hash: "invented"},
		{Found: false, Metadata: `{}`},
		{Found: true, Data: data, Hash: "corrupt", Metadata: `{}`},
		{Found: true, Data: data, Hash: records.Hash([]byte(data)), Metadata: `invalid`},
	} {
		result.Point = bad
		encoded, _ = json.Marshal(result)
		if _, err = validateReaderResult(context.Background(), encoded, body, query); !errors.Is(err, ErrReaderProtocol) {
			t.Fatal("bad point response accepted", err)
		}
	}
	result.Point = &ReaderPointResult{}
	encoded, _ = json.Marshal(result)
	if _, err = validateReaderResult(context.Background(), encoded, body, query); err != nil {
		t.Fatal("missing revision is not a valid bounded response", err)
	}
	// A point response cannot be smuggled into an analytical result.
	analytical := smallReaderQuery()
	result.Scopes = make([]ScopeEvidence, len(analytical.Scopes))
	result.Operations = []ReaderQueryOperationResult{{Kind: "numeric_matches"}}
	encoded, _ = json.Marshal(result)
	if _, err = validateReaderResult(context.Background(), encoded, body, analytical); !errors.Is(err, ErrReaderProtocol) {
		t.Fatal("unexpected point response accepted", err)
	}
}
