package schemacatalog

import (
	"reflect"
	"strings"
	"testing"
)

func TestCollectionTagsNormalization(t *testing.T) {
	got, err := NormalizeCollectionTags([]string{" Devices ", "devices", "Intune", "Équipe"})
	if err != nil || !reflect.DeepEqual(got, []string{"devices", "intune", "équipe"}) {
		t.Fatal(got, err)
	}
	for _, bad := range [][]string{{""}, {" "}, {"a\nb"}, {"\xff"}, {strings.Repeat("x", 65)}, make([]string, 65)} {
		if _, err := NormalizeCollectionTags(bad); err == nil {
			t.Fatal("accepted invalid tags", bad)
		}
	}
	if err := (CollectionSearch{Limit: 1, Tags: []string{"devices"}}).Validate("t"); err != nil {
		t.Fatal(err)
	}
	if err := (CollectionSearch{Limit: 1, ExactCollection: "c", Tags: []string{"devices"}}).Validate("t"); err == nil {
		t.Fatal("mixed exact/filter")
	}
}
