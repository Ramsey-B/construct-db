package relationshipsketch

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCheckpointCodec(t *testing.T) {
	for _, n := range []int{0, 10, 1000} {
		s := build(t, testField, 32)
		for i := 0; i < n; i++ {
			observe(t, s, i)
			observe(t, s, i)
		}
		encoded, err := s.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		restored, err := Restore(encoded, testField, 32)
		if err != nil {
			t.Fatal(err)
		}
		equivalent(t, s, restored)
		if _, err := Restore(encoded, testField, 64); err == nil {
			t.Fatal("capacity mismatch")
		}
		other := testField
		other.Collection = "other"
		if _, err := Restore(encoded, other, 32); err == nil {
			t.Fatal("field mismatch")
		}
		for _, bad := range [][]byte{append(append([]byte(nil), encoded...), '\n'), bytes.Replace(encoded, []byte(`"Version":1`), []byte(`"Version":1,"Version":1`), 1), bytes.Replace(encoded, []byte(`"Version":1`), []byte(`"Version":2`), 1)} {
			if _, err := Restore(bad, testField, 32); err == nil {
				t.Fatal("noncanonical/versioned corruption accepted")
			}
		}
	}
	s := build(t, testField, 16)
	for i := 0; i < 100; i++ {
		observe(t, s, i)
	}
	encoded, _ := s.MarshalBinary()
	for _, mutate := range []func(*savedSketch){
		func(w *savedSketch) { w.Entries[0].Count = 0 },
		func(w *savedSketch) { w.Entries[0].Hash = w.Cutoff },
		func(w *savedSketch) { w.Entries[1] = w.Entries[0] },
		func(w *savedSketch) { w.Observed = 0 },
		func(w *savedSketch) { w.Cutoff = "invalid" },
		func(w *savedSketch) { w.Entries = w.Entries[:15] },
	} {
		var w savedSketch
		_ = json.Unmarshal(encoded, &w)
		mutate(&w)
		bad, _ := json.Marshal(w)
		if _, err := Restore(bad, testField, 16); err == nil {
			t.Fatal("invalid persisted evidence accepted")
		}
	}
}
