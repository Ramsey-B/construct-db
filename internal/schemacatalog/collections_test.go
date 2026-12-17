package schemacatalog

import (
	"strings"
	"testing"
)

func TestCollectionSearchBounds(t *testing.T) {
	for _, s := range []CollectionSearch{
		{Limit: 1}, {Limit: 100, Text: "%_\\", FieldText: "Äpfel"},
		{Limit: 1, DescriptionText: "Dissolved oxygen %_\\"},
		{Limit: 5, AfterCollection: strings.Repeat("x", 4096)},
		{Limit: 1, ExactCollection: "A/Ü%_"}, {Limit: 1, ExactCollection: strings.Repeat("x", 4096)},
	} {
		if s.Validate("tenant") != nil {
			t.Fatal("valid search refused", s)
		}
	}
	for _, s := range []CollectionSearch{
		{}, {Limit: 101}, {Limit: -1}, {Limit: 1, Text: strings.Repeat("x", 257)},
		{Limit: 1, FieldText: strings.Repeat("x", 257)}, {Limit: 1, Text: "\xff"},
		{Limit: 1, FieldText: "\x00"}, {Limit: 1, AfterCollection: "\xff"},
		{Limit: 1, AfterCollection: strings.Repeat("x", 4097)},
		{Limit: 1, ExactCollection: "a", Text: "a"},
		{Limit: 1, ExactCollection: "a", FieldText: "id"},
		{Limit: 1, ExactCollection: "a", DescriptionText: "oxygen"},
		{Limit: 1, DescriptionText: strings.Repeat("x", 257)},
		{Limit: 1, DescriptionText: "\xff"}, {Limit: 1, DescriptionText: "\x00"},
		{Limit: 1, ExactCollection: "a", AfterCollection: "a"},
		{Limit: 1, ExactCollection: "\xff"}, {Limit: 1, ExactCollection: strings.Repeat("x", 4097)},
	} {
		if s.Validate("tenant") == nil {
			t.Fatal("invalid search accepted", s)
		}
	}
	if (CollectionSearch{Limit: 1}).Validate("") == nil {
		t.Fatal("empty tenant accepted")
	}
}
