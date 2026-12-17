package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// Independent test-only oracle: the previous full-container implementation.
func referenceQueryProjection(m *queryMask, raw json.RawMessage) (json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil, ErrQueryCoverage
	}
	if m.keep {
		return raw, nil
	}
	switch raw[0] {
	case '{':
		var object map[string]json.RawMessage
		if err := json.Unmarshal(raw, &object); err != nil {
			return nil, err
		}
		for k, v := range object {
			child := m.keys[k]
			if child == nil {
				delete(object, k)
				continue
			}
			value, err := referenceQueryProjection(child, v)
			if err != nil {
				return nil, err
			}
			object[k] = value
		}
		return json.Marshal(object)
	case '[':
		var array []json.RawMessage
		if err := json.Unmarshal(raw, &array); err != nil {
			return nil, err
		}
		child := m.element
		if child == nil {
			child = &queryMask{}
		}
		for i, v := range array {
			value, err := referenceQueryProjection(child, v)
			if err != nil {
				return nil, err
			}
			array[i] = value
		}
		return json.Marshal(array)
	default:
		return raw, nil
	}
}

func projectionOracle(t testing.TB, raw []byte, fields []QueryField) {
	t.Helper()
	if !json.Valid(raw) {
		t.Fatal("oracle requires valid JSON")
	}
	mask, err := queryMaskFor(fields)
	if err != nil {
		t.Fatal(err)
	}
	want, err := referenceQueryProjection(mask, raw)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mask.pruneContext(context.Background(), raw)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("fields=%+v raw=%s got=%s want=%s err=%v", fields, raw, got, want, err)
	}
}

func TestQueryProjectionSpans(t *testing.T) {
	fields := []QueryField{{Path: []string{"n"}}, {Array: []string{"a"}, Path: []string{"x"}}, {Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"id"}}, {Path: []string{"escaped\"/\\~", "value"}}}
	cases := []string{
		`{"n":9007199254740993,"a":[{"x":1e3},{"x":1.00},{"x":null},{},[],null,true]}`,
		`{"n":1,"\u006e":9223372036854775807,"a":[{"x":"old","\u0078":"new"}]}`,
		`{"unused":{"quoted":"\\\"}]","nested":[{},[],[1,2]]},"a":[{"x":"<>&\u2028","children":[{"id":-9223372036854775808}]}]}`,
		`{"escaped\"/\\~":{"value":"quoted\\\"text"},"a":{"x":"not an array"},"n":null}`,
		` {"a":[{"children":[{"id":1},null,[],{"id":2}],"x":false}],"unused":1} `,
		`{"a":[{"x":"\ud800"}],"\ud800":1,"\ufffd":2}`,
		`null`, `true`, `1.00`, `9007199254740993`, `"hello"`, `[]`, `{}`, `[{},[],null,1,[{"x":"a"}]]`,
		`{"a":[{"payload":"` + strings.Repeat("abcdef", 1<<15) + `","x":"yes"}]}`,
		`{"unused":` + strings.Repeat("[", 1000) + `"quoted\\\""` + strings.Repeat("]", 1000) + `,"n":7}`,
	}
	for _, raw := range cases {
		for _, f := range [][]QueryField{fields, nil, {{Path: []string{}}}, {{Array: []string{}, Path: []string{"x"}}}, {{Array: []string{}, Path: []string{}}}} {
			projectionOracle(t, []byte(raw), f)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (&queryMask{}).pruneContext(ctx, []byte(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, raw := range []string{"", `{`, `[`, `{"x"`, `{"x":`, `{"x":[]`, `"unterminated`, `{} {}`} {
		if _, err := (&queryMask{}).pruneContext(context.Background(), []byte(raw)); err == nil {
			t.Fatal("unsafe truncated span accepted", raw)
		}
	}
}

func FuzzQueryProjectionSpans(f *testing.F) {
	for _, s := range []string{`{"a":[{"x":9007199254740993,"children":[{"id":true}]}],"n":1}`, `null`, `[{},[],1,"x",null]`, `{"x":1,"\u0078":2}`, `{"a":{"x":"\\\""}}`} {
		f.Add(s, uint8(0), "x")
	}
	f.Fuzz(func(t *testing.T, raw string, mode uint8, key string) {
		if !json.Valid([]byte(raw)) {
			return
		}
		fields := []QueryField{{Path: []string{key}}, {Path: []string{"n"}}, {Array: []string{"a"}, Path: []string{"x"}}, {Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"id"}}}
		switch mode % 4 {
		case 1:
			fields = nil
		case 2:
			fields = []QueryField{{Array: []string{}, Path: []string{key}}}
		case 3:
			fields = []QueryField{{Path: []string{}}}
		}
		projectionOracle(t, []byte(raw), fields)
	})
}

func BenchmarkQueryProjectionWideArray(b *testing.B) {
	raw := []byte(`{"a":[{"payload":"` + strings.Repeat("abcdefgh", 8192) + `","x":"yes"}],"n":9007199254740993}`)
	m, _ := queryMaskFor([]QueryField{{Array: []string{"a"}, Path: []string{"x"}}, {Path: []string{"n"}}})
	for _, name := range []string{"reference", "spans"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for i := 0; i < b.N; i++ {
				var err error
				if name == "reference" {
					_, err = referenceQueryProjection(m, raw)
				} else {
					_, err = m.pruneContext(context.Background(), raw)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
