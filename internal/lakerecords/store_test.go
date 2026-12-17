package lakerecords

import (
	"context"
	"database/sql"
	"math"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestValidationBeforeOpeningStorage(t *testing.T) {
	s, err := New(func(context.Context) (*sql.DB, error) { t.Fatal("invalid input reached storage"); return nil, nil }, "lake", "records")
	if err != nil {
		t.Fatal(err)
	}
	valid := Mutation{Key: jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, RecordID: "r"}, OperationID: "op", Raw: []byte(`{}`)}
	for _, change := range []func(*Mutation){
		func(m *Mutation) { m.Key.RecordID = "" }, func(m *Mutation) { m.OperationID = "" },
		func(m *Mutation) { m.ExpectedRevision = -1 }, func(m *Mutation) { m.ExpectedRevision = math.MaxInt64 },
		func(m *Mutation) { m.Raw = []byte(`{"bad":`) }, func(m *Mutation) { m.Raw = []byte{0xff} },
		func(m *Mutation) { m.Delete = true }, func(m *Mutation) { m.Raw = []byte(strings.Repeat(" ", s.limits.RecordBytes+1)) },
	} {
		m := valid
		change(&m)
		if _, err := s.Apply(context.Background(), m); err == nil {
			t.Fatal("invalid mutation accepted")
		}
	}
}

func TestPhysicalAliasesAndReplay(t *testing.T) {
	a, _ := tableName(jsonprofile.Collection{TenantID: "a/b", CollectionID: "c"})
	b, _ := tableName(jsonprofile.Collection{TenantID: "a", CollectionID: "b/c"})
	if a == b || len(a) > 63 || !identifier.MatchString(a) {
		t.Fatal("unsafe physical alias")
	}
	m := Mutation{OperationID: "op", ExpectedRevision: 4, Raw: []byte(` {"a":1} `)}
	r := Record{OperationID: "op", Revision: 5, Raw: []byte(` {"a":1} `)}
	if !replay(r, m) {
		t.Fatal("exact retry not recognized")
	}
	m.Raw = []byte(`{"a":1}`)
	if replay(r, m) {
		t.Fatal("byte-distinct replacement mistaken for retry")
	}
	m.Raw = nil
	m.Delete = true
	if replay(r, m) {
		t.Fatal("delete mistaken for replacement")
	}
	r.Raw = nil
	r.Deleted = true
	if !replay(r, m) {
		t.Fatal("delete retry not recognized")
	}
	m.ExpectedRevision = 3
	if replay(r, m) {
		t.Fatal("old revision recognized as current")
	}
}
