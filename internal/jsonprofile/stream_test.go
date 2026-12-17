package jsonprofile

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestStreamedProfileMatchesBufferedEvidence(t *testing.T) {
	source := Source{Collection: Collection{TenantID: "tenant", CollectionID: "records"}, Slice: "stream", Snapshot: "current"}
	for _, raw := range []string{
		`{"nested":[{"rank":17,"label":"東京😀"},null,{"rank":-9223372036854775808}],"escaped":"\u0061\ud83d\ude00","kind":false,"zero":0,"exp":1.2e-3}`,
		`[{},[],true,null,1E+5,-0,0.01,"","\t"]`,
		`{"oversize":"` + strings.Repeat("a", 30000) + `","n":9}`,
		`{"n":1` + strings.Repeat("0", 30000) + `,"end":18}`,
	} {
		buffered, _ := New(source, DefaultLimits())
		streamed, _ := New(source, DefaultLimits())
		if err := buffered.Observe([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		if err := streamed.ObserveReader(context.Background(), strings.NewReader(raw)); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(buffered.SummaryWithExamples(), streamed.SummaryWithExamples()) ||
			!reflect.DeepEqual(buffered.DiscoverySignatures(), streamed.DiscoverySignatures()) {
			t.Fatalf("stream and buffered evidence differ for %q", raw[:min(80, len(raw))])
		}
	}
}

func TestStreamedProfileRejectsInvalidOrAmbiguousValues(t *testing.T) {
	source := Source{Collection: Collection{TenantID: "tenant", CollectionID: "records"}, Slice: "stream", Snapshot: "current"}
	for _, raw := range []string{
		"", "{}", " `{}` ", "null null", "1.", "0.", "0e", "0e-", "01", "+1", "1e+x",
		`{"n":1,}`, `{"n" 1}`, `{"n":[1,]}`, `{"n":true}}`, `{"n":}`, `[1 2]`, `{"n":"bad`, `{"n":"\u00xx"}`,
		`{"n":"\ud800"}`, `{"n":"\ud800x"}`, `{"n":"\udfff"}`, `{"x":1,"\u0078":2}`,
		"\"\xff\"", `{"n":"` + strings.Repeat("a", 30000) + "\\q\"}",
	} {
		buffered, _ := New(source, DefaultLimits())
		streamed, _ := New(source, DefaultLimits())
		want := buffered.Observe([]byte(raw))
		err := streamed.ObserveReader(context.Background(), strings.NewReader(raw))
		if (want == nil) != (err == nil) || want != nil && streamed.Summary().RecordsProfiled != 0 {
			t.Fatalf("raw prefix %q, buffered error=%v streamed error=%v", raw[:min(80, len(raw))], want, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p, _ := New(source, DefaultLimits())
	if err := p.ObserveReader(ctx, strings.NewReader("{}")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestValidateReaderMatchesRawAdmission(t *testing.T) {
	for _, raw := range []string{
		`{"x":1,"x":2,"y":"\ud800"}`, `"-"`, `0e10`, `[true,null,[],{}]`, `"tab\t東京"`,
		"", "0e", "0e+", "tr", `"unterminated`, `"\`, "1. ", "0 1", "\xff", "\"\xff\"",
		strings.Repeat("[", 10000) + strings.Repeat("]", 10000),
		strings.Repeat("[", 10001) + strings.Repeat("]", 10001),
	} {
		want := utf8.ValidString(raw) && json.Valid([]byte(raw))
		err := ValidateReader(context.Background(), strings.NewReader(raw))
		if (err == nil) != want {
			t.Fatalf("raw %q validity=%t, err=%v", raw[:min(80, len(raw))], want, err)
		}
	}
}

func FuzzStreamAdmissionParity(f *testing.F) {
	for _, raw := range []string{`{"a":[1,-0.2e+3,true,null,"東京\u0061","\ud800"]}`, `{"x":1,"x":2}`, `[1,]`, "0e", `"short`, "true false", "{}"} {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		want := utf8.ValidString(raw) && json.Valid([]byte(raw))
		err := ValidateReader(context.Background(), strings.NewReader(raw))
		if (err == nil) != want {
			t.Fatalf("admission mismatch valid=%t error=%v", want, err)
		}
	})
}

type repeatJSONByte struct{ left int64 }

func (r *repeatJSONByte) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.left))
	for i := range p[:n] {
		p[i] = 'x'
	}
	r.left -= int64(n)
	return n, nil
}

func TestStreamedProfileInspectsLateFields(t *testing.T) {
	bytes := int64(9 << 20)
	if os.Getenv("PROFILE_STREAM_1_GIB") == "1" {
		bytes = 1 << 30
	}
	source := Source{Collection: Collection{TenantID: "tenant", CollectionID: "records"}, Slice: "stream", Snapshot: "current"}
	p, _ := New(source, DefaultLimits())
	const prefix, suffix = `{"blob":"`, `","late":[{"score":9007199254740993},{"score":17}]}`
	raw := io.MultiReader(strings.NewReader(prefix), &repeatJSONByte{left: bytes - int64(len(prefix)+len(suffix))}, strings.NewReader(suffix))
	if err := p.ObserveReader(context.Background(), raw); err != nil {
		t.Fatal(err)
	}
	summary := p.SummaryWithExamples()
	if !summary.Complete || summary.RecordsProfiled != 1 {
		t.Fatal("incomplete structure", summary.Reasons)
	}
	payload := field(t, summary, `$["blob"]`)
	if payload.Types["string"] != 1 || payload.ValueCoverageComplete || payload.Cardinality.InspectedOccurrences != 0 {
		t.Fatal("large uninspected value was misrepresented", payload.Types, payload.Cardinality)
	}
	score := field(t, summary, `$["late"][]["score"]`)
	if !score.ExactInt64() || score.Occurrences != 2 || len(score.ArrayAncestors) != 1 ||
		score.Examples == nil || score.Examples.ExactInt64Maximum == nil || *score.Examples.ExactInt64Maximum != 9007199254740993 {
		t.Fatal("late integer or array evidence lost", score)
	}
	t.Logf("profiled %d input bytes through EOF", bytes)
}
