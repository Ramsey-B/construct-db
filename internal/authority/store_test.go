package authority

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestNormalize(t *testing.T) {
	for _, raw := range []string{`{"x":1,"x":2}`, `{"x":"\ud800"}`, `{"x":NaN}`, ``, strings.Repeat(" ", records.MaxRecordBytes+1)} {
		_, _, err := normalize("t", []records.Input{{RecordID: "r", Data: json.RawMessage(raw)}}, false, "")
		if !errors.Is(err, ErrInvalid) {
			t.Fatalf("accepted invalid input: %v", err)
		}
	}
	a, hashA, err := normalize("t", []records.Input{{RecordID: "r", Data: json.RawMessage(`{"n":0.123456789123456781,"a":[null,1,1]}`)}}, false, "")
	if err != nil {
		t.Fatal(err)
	}
	_, hashB, err := normalize("t", []records.Input{{RecordID: "r", Data: json.RawMessage(`{"a":[null,1.0,1e0],"n":123456789123456781e-18}`)}}, false, "")
	if err != nil || hashA != hashB {
		t.Fatalf("exact canonical equivalence: %v", err)
	}
	if !strings.Contains(string(a[0].Data), "123456789123456781") {
		t.Fatal("number rounded")
	}
	_, _, err = normalize("t", []records.Input{{RecordID: "r"}, {RecordID: "r"}}, true, "")
	if !errors.Is(err, ErrInvalid) {
		t.Fatal("duplicate delete IDs accepted")
	}
	oversize := make([]records.Input, 9)
	large := json.RawMessage(`"` + strings.Repeat("a", records.MaxRecordBytes-2) + `"`)
	for i := range oversize {
		oversize[i] = records.Input{RecordID: string(rune('a' + i)), Data: large}
	}
	if _, _, err := normalize("t", oversize, false, ""); !errors.Is(err, ErrInvalid) {
		t.Fatal("aggregate input bound missing")
	}
}
