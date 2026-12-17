package relationshipsketch

import (
	"fmt"
	"reflect"
	"sort"
	"testing"
)

func TestRoutingHashes(t *testing.T) {
	s, _ := New(Field{"t", "left", "id", "string"}, 16)
	r, _ := New(Field{"t", "right", "foreign", "string"}, 16)
	other, _ := New(Field{"other", "right", "foreign", "string"}, 16)
	for i := 0; i < 1000; i++ {
		v := fmt.Sprint(i)
		s.Observe(v)
		r.Observe(v)
		other.Observe(v)
	}
	h := s.RoutingHashes()
	if len(h) != 16 || !sort.StringsAreSorted(h) || !reflect.DeepEqual(h, r.RoutingHashes()) {
		t.Fatal("unbounded/uncoordinated routing")
	}
	if reflect.DeepEqual(h, other.RoutingHashes()) {
		t.Fatal("tenant hashes reused")
	}
	h[0] = "changed"
	if s.RoutingHashes()[0] == "changed" {
		t.Fatal("mutable routing export")
	}
	var missing *Sketch
	if len(missing.RoutingHashes()) != 0 {
		t.Fatal("nil routing")
	}
}
