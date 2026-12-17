package authority

import (
	"reflect"
	"testing"
)

func TestWindowChanges(t *testing.T) {
	bs := []Batch{{Changes: []Change{{ID: "z", Revision: 1, Data: `[null,0.123456789123456781]`}, {ID: "a", Revision: 1}}},
		{Changes: []Change{{ID: "z", Revision: 2, Deleted: true}}},
		{Changes: []Change{{ID: "z", Revision: 3, Data: `[null,0.123456789123456781]`}, {ID: "a", Revision: 2, Deleted: true}}}}
	want := []Change{bs[2].Changes[1], bs[2].Changes[0]}
	if got := windowChanges(bs); !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
	if bs[0].Changes[0].Revision != 1 {
		t.Fatal("mutated immutable envelopes")
	}
}
