package fileplane

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestHydrationCompilerAndIDs(t *testing.T) {
	encode := func(ids ...string) [][]json.RawMessage {
		var out [][]json.RawMessage
		for _, id := range ids {
			b, _ := json.Marshal(id)
			out = append(out, []json.RawMessage{b})
		}
		return out
	}
	ids, e := selectedRecordIDs(encode("z", "a'雪"))
	if e != nil || len(ids) != 2 || ids[0] != "a'雪" {
		t.Fatal(ids, e)
	}
	for _, rows := range [][][]json.RawMessage{encode("a", "a"), encode(""), encode("\x00"), encode(strings.Repeat("x", 4097)), make([][]json.RawMessage, 65), {{json.RawMessage("null")}}, {{json.RawMessage(`"a"`), json.RawMessage(`"extra"`)}}} {
		if _, e := selectedRecordIDs(rows); e == nil {
			t.Fatal("invalid IDs accepted", rows)
		}
	}
	sql, e := hydrationSQL("fp_1", "a'", "c", 7, map[string]string{"z": "slice2", "a'雪": "slice1"})
	if e != nil || !strings.Contains(sql, "raw FOR VERSION AS OF 7") || !strings.Contains(sql, "tenant='a'''") || !strings.Contains(sql, "slice='slice1' AND id IN ('a''雪')") || strings.Contains(sql, "json_extract") {
		t.Fatal(sql, e)
	}
	for _, routes := range []map[string]string{nil, {"": "x"}, {"id": ""}} {
		if _, e := hydrationSQL("fp_1", "a", "c", 7, routes); e == nil {
			t.Fatal(routes)
		}
	}
	rows := encode("a'雪", "z")
	for i := range rows {
		rows[i] = append(rows[i], json.RawMessage(`"{}"`))
	}
	if e := verifyHydratedIDs(rows, ids); e != nil {
		t.Fatal(e)
	}
	if e := verifyHydratedIDs(rows[:1], ids); e == nil {
		t.Fatal("missing raw row accepted")
	}
	rows[1][0] = rows[0][0]
	if e := verifyHydratedIDs(rows, ids); e == nil {
		t.Fatal("duplicate raw row accepted")
	}
}
