package schemacatalog

import (
	"strings"
	"testing"
)

func TestReadBudgets(t *testing.T) {
	valid := Search{Revision: 1, Limit: 100, Text: `%_\Ä`, Type: "number"}
	if valid.Validate() != nil {
		t.Fatal("literal text refused")
	}
	for _, change := range []func(*Search){
		func(s *Search) { s.Revision = 0 }, func(s *Search) { s.Limit = 101 }, func(s *Search) { s.Limit = 0 },
		func(s *Search) { s.Type = "integer" }, func(s *Search) { s.Text = strings.Repeat("x", 257) },
		func(s *Search) { s.Text = "\x00" }, func(s *Search) { s.AfterPath = "\xff" }, func(s *Search) { s.AfterPath = strings.Repeat("x", 4097) },
		func(s *Search) { s.AfterPath = "\xc3"; s.Text = "\xa4" },
	} {
		s := valid
		change(&s)
		if s.Validate() == nil {
			t.Fatal("invalid search accepted", s)
		}
	}
	for _, ids := range [][]string{{""}, {strings.Repeat("x", 129)}, {"\x00"}, make([]string, 33)} {
		if ValidateLookup(1, ids) == nil {
			t.Fatal(ids)
		}
	}
	for _, terms := range [][]string{{""}, {"\xff"}, {"\x00"}, {strings.Repeat("x", 129)}, {"a", "b", "c", "d", "e", "f"}} {
		if (Search{Revision: 1, Limit: 16, AnyText: terms}).Validate() == nil {
			t.Fatal("invalid union terms", terms)
		}
	}
	if (Search{Revision: 1, Limit: 16, AnyText: []string{"a"}, Text: "b"}).Validate() == nil {
		t.Fatal("mixed search modes")
	}
	if (Search{Revision: 1, Limit: 16, AnyText: []string{`%_\Ä`, "foo"}}).Validate() != nil {
		t.Fatal("literal union rejected")
	}
	if ValidateLookup(-1, nil) == nil || ValidateLookup(0, nil) != nil || ValidateLookup(1, []string{"id", "id"}) != nil {
		t.Fatal("lookup contract")
	}
}
