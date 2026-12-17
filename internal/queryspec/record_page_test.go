package queryspec

import (
	"strings"
	"testing"
)

func TestRecordPageWindowContract(t *testing.T) {
	p := Plan{Version: JoinTreeV1, Collection: "records", Output: "records", Mode: "records"}
	w := RecordPageRequest{Limits: Limits{Rows: 2, Bytes: 4096}}
	for _, id := range []string{"", "id' OR 1=1 --", "é", "e\u0301", strings.Repeat("a", 4096)} {
		w.AfterID = id
		if err := w.Validate(p); err != nil {
			t.Fatal(id, err)
		}
	}
	for _, id := range []string{"a\x00b", string([]byte{0xff}), strings.Repeat("a", 4097)} {
		w.AfterID = id
		if w.Validate(p) == nil {
			t.Fatal("invalid boundary accepted")
		}
	}
	w.AfterID = ""
	for _, limits := range []Limits{{0, 1}, {1, 0}, {-1, 1}, {1001, 1}, {1, 8<<20 + 1}} {
		bad := w
		bad.Limits = limits
		if bad.Validate(p) == nil {
			t.Fatal("invalid page budget accepted")
		}
	}
	for _, mode := range []string{"count", "sum"} {
		p.Mode = mode
		if w.Validate(p) == nil {
			t.Fatal("aggregate accepted as a truncated record page")
		}
	}
}
