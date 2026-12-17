package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestBatchValidationBeforeStorage(t *testing.T) {
	s, err := New(func(context.Context) (*sql.DB, error) {
		t.Fatal("invalid batch reached storage")
		return nil, nil
	}, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	one := Mutation{Key: jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, RecordID: "one"}, OperationID: "op", Raw: []byte(`{}`)}
	two := one
	two.Key.RecordID = "two"
	cross := two
	cross.Key.CollectionID = "other"
	invalid := two
	invalid.Raw = []byte("not JSON")
	for _, batch := range [][]Mutation{nil, {one, one}, {one, cross}, {one, invalid}, make([]Mutation, MaxBatchRecords+1)} {
		if results, e := s.ApplyBatch(context.Background(), batch); e == nil || results != nil {
			t.Fatalf("invalid batch: %v %v", results, e)
		}
	}
	large := make([]Mutation, 9)
	for i := range large {
		large[i] = one
		large[i].Key.RecordID = fmt.Sprint(i)
		large[i].Raw = []byte(`"` + strings.Repeat("x", (1<<20)-2) + `"`)
	}
	if _, e := s.ApplyBatch(context.Background(), large); !errors.Is(e, ErrBatchLimit) {
		t.Fatalf("byte cap: %v", e)
	}
	owned, e := s.ownBatch([]Mutation{one, two})
	if e != nil {
		t.Fatal(e)
	}
	one.Raw[0] = ' '
	if string(owned[0].Raw) != `{}` || string(owned[1].Raw) != `{}` {
		t.Fatal("batch retained caller-owned raw bytes")
	}
}
