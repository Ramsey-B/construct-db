package querywork

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCompleteCostCheckpoint(t *testing.T) {
	valid := []CompleteCostRung{{8192, "complete_query_1", strings.Repeat("a", 64), 36}, {32768, "complete_query_2", strings.Repeat("b", 64), 36}, {131072, "complete_query_3", "", 0}}
	wire, _ := json.Marshal(valid)
	if _, err := CompleteCostCheckpoint(wire); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func([]CompleteCostRung){
		func(r []CompleteCostRung) { r[0].Copies++ },
		func(r []CompleteCostRung) { r[1].Namespace = r[0].Namespace },
		func(r []CompleteCostRung) { r[0].Namespace = "other" },
		func(r []CompleteCostRung) { r[0].Proof = "" },
		func(r []CompleteCostRung) { r[1].QueryArms = 35 },
		func(r []CompleteCostRung) { r[2].QueryArms = 1 },
		func(r []CompleteCostRung) { r[2].Proof = strings.Repeat("a", 64) },
	} {
		r := append([]CompleteCostRung(nil), valid...)
		change(r)
		wire, _ := json.Marshal(r)
		if _, err := CompleteCostCheckpoint(wire); err == nil {
			t.Fatal("accepted invalid checkpoint", string(wire))
		}
	}
	for _, wire := range []string{"null", "[]", "[", `{}`} {
		if _, err := CompleteCostCheckpoint([]byte(wire)); err == nil {
			t.Fatal("accepted malformed checkpoint", wire)
		}
	}
}
