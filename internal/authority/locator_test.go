package authority

import (
	"context"
	"testing"
)

func TestLocatorValidation(t *testing.T) {
	for _, items := range [][]RecordLocation{nil, make([]RecordLocation, 1025), {{ID: "x", Key: 0}}, {{ID: "x", Key: -1}}, {{ID: "", Key: 1}}, {{ID: "x", Key: 1}, {ID: "x", Key: 2}}, {{ID: "x", Key: 1, Deleted: true}}} {
		if validateLocations(items, true) == nil {
			t.Fatal("invalid locations accepted", items)
		}
	}
	if validateLocations([]RecordLocation{{ID: "opaque/id", Key: 7}}, false) != nil {
		t.Fatal("valid key rejected")
	}
	if validateLocations([]RecordLocation{{ID: "x", Deleted: true}}, true) != nil {
		t.Fatal("delete rejected")
	}
	if validateLocations([]RecordLocation{{ID: "x", Deleted: true}}, false) == nil {
		t.Fatal("tombstone in backfill")
	}
	l := &Locator{}
	if _, err := l.Resolve(context.Background(), "s", "a", 1, nil); err != ErrInvalid {
		t.Fatal(err)
	}
	if err := l.Advance(context.Background(), "s", "a", 0, 1, []RecordLocation{{ID: "x", Key: 1}}); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := CreateLocator(context.Background(), nil, "locator_x", "x"); err != ErrInvalid {
		t.Fatal(err)
	}
}
