package authority

import (
	"jsonstorage/internal/records"
	"reflect"
	"strings"
	"testing"
)

func TestMetadataSelectorIdentityAndSQL(t *testing.T) {
	path := []records.Segment{{Key: "n"}}
	a := MetadataSelector{"account": "a", "a/b~": "x' OR true --"}
	key, _, err := describeSelectorProjection("t", a, path)
	if err != nil {
		t.Fatal(err)
	}
	b := MetadataSelector{"a/b~": "x' OR true --", "account": "a"}
	other, _, _ := describeSelectorProjection("t", b, path)
	if key != other {
		t.Fatal("map order changed identity")
	}
	other, _, _ = describeSelectorProjection("other", b, path)
	if key == other {
		t.Fatal("tenant collision")
	}
	b["account"] = "b"
	other, _, _ = describeSelectorProjection("t", b, path)
	if key == other {
		t.Fatal("selector collision")
	}
	sql, args := selectionSQL("t", nil, a)
	if strings.Contains(sql, "OR true") || !strings.Contains(sql, "json_type") || !reflect.DeepEqual(args, []any{"t", "/a~1b~0", "x' OR true --", "/account", "a"}) {
		t.Fatal(sql, args)
	}
	for _, bad := range []MetadataSelector{nil, {}, {"a": strings.Repeat("x", 2049)}, {strings.Repeat("x", 257): "a"}, {"a": string([]byte{255})}, {"1": "", "2": "", "3": "", "4": "", "5": "", "6": "", "7": "", "8": "", "9": ""}} {
		if validateSelector(bad) == nil {
			t.Fatal("invalid selector accepted")
		}
	}
	largePath := make([]records.Segment, records.MaxDepth)
	for i := range largePath {
		largePath[i].Key = strings.Repeat("k", 2048)
	}
	if _, _, err := describeSelectorProjection("t", a, largePath); err != ErrCapacity {
		t.Fatal("descriptor cap bypassed", err)
	}
}
