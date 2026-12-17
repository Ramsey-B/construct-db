package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestQueryNarrowExactValues(t *testing.T) {
	fields := []QueryField{
		{Path: []string{"n"}},
		{Array: []string{"a"}, Path: []string{"x"}},
		{Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"id"}},
		{Path: []string{"literal/\"~\\", "0"}},
	}
	m, err := queryMaskFor(fields)
	if err != nil {
		t.Fatal(err)
	}
	raw := `{"n":9007199254740993,"unused":"drop","a":[{"x":null,"payload":"drop","children":[{"id":9223372036854775807,"unused":true},{},null]},{},{"x":1.00},{"x":1e3},null,17],"literal/\"~\\":{"0":"value","unused":false}}`
	want := `{"a":[{"children":[{"id":9223372036854775807},{},null],"x":null},{},{"x":1.00},{"x":1e3},null,17],"literal/\"~\\":{"0":"value"},"n":9007199254740993}`
	got, err := m.prune(json.RawMessage(raw))
	if err != nil || string(got) != want {
		t.Fatalf("%s %v", got, err)
	}
	// A root witness and a whole selected value must not be trimmed further.
	for _, f := range []QueryField{{Array: []string{}, Path: []string{}}, {Path: []string{}}} {
		mask, e := queryMaskFor([]QueryField{f})
		if e != nil {
			t.Fatal(e)
		}
		for _, v := range []string{`[]`, `[null,{},[],9007199254740993]`, `null`, `{"x":1}`} {
			want := v
			if f.Array != nil && v == `{"x":1}` {
				want = `{}`
			}
			got, e := mask.prune(json.RawMessage(v))
			if e != nil || string(got) != want {
				t.Fatal(v, string(got), e)
			}
		}
	}
}

func TestQueryNarrowPlanIsolation(t *testing.T) {
	f := &queryStager{}
	exec := f.Executor().RowContextExecutor
	var wg sync.WaitGroup
	for _, key := range []string{"a", "b"} {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			spec, _ := json.Marshal([]QueryField{{Path: []string{key}}})
			want := `{"` + key + `":1}`
			for i := 0; i < 20; i++ {
				raw := []byte(`{"a":1,"b":1}`)
				got, err := exec(context.Background(), []driver.Value{raw, fmt.Sprintf("%x", sha256.Sum256(raw)), false, string(spec)})
				if err != nil || got != want {
					t.Errorf("%v %v", got, err)
				}
			}
		}(key)
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := exec(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
