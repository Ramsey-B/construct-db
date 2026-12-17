package jsonprofile

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestExactBoundedValueDomainIsPrivateAndMergeable(t *testing.T) {
	p := newTestProfiler(t, DefaultLimits())
	for i := 0; i < DomainCapacity; i++ {
		observe(t, p, fmt.Sprintf(`{"state":"s%02d"}`, i))
	}
	private := field(t, p.SummaryWithExamples(), `$["state"]`)
	if private.Domain == nil || private.Domain.Kind != "string" || private.Domain.Coverage != "complete" ||
		len(private.Domain.JSON) != DomainCapacity {
		t.Fatal(private.Domain)
	}
	public, _ := json.Marshal(p.Summary())
	if strings.Contains(string(public), "value_domain") || strings.Contains(string(public), `"s00"`) {
		t.Fatal("exact domain leaked through public summary")
	}
	evidence, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := evidence.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeEvidence(wire)
	if err != nil || !reflect.DeepEqual(decoded.SummaryWithExamples(), p.SummaryWithExamples()) {
		t.Fatal("domain codec changed evidence", err)
	}

	observe(t, p, `{"state":"overflow"}`)
	if domain := field(t, p.SummaryWithExamples(), `$["state"]`).Domain; domain != nil {
		t.Fatal("overflowed values exposed as exact domain", domain)
	}
}

func TestValueDomainRejectsMixedIncompleteAndLegacyEvidence(t *testing.T) {
	for name, records := range map[string][]string{
		"mixed":                  {`{"v":"one"}`, `{"v":1}`},
		"non-integer":            {`{"v":1}`, `{"v":1.5}`},
		"oversized":              {`{"v":"` + strings.Repeat("x", ExampleBytes+1) + `"}`},
		"oversized-after-short":  {`{"v":"short"}`, `{"v":"` + strings.Repeat("x", ExampleBytes+1) + `"}`},
		"oversized-before-short": {`{"v":"` + strings.Repeat("x", ExampleBytes+1) + `"}`, `{"v":"short"}`},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestProfiler(t, DefaultLimits())
			for _, record := range records {
				observe(t, p, record)
			}
			if domain := field(t, p.SummaryWithExamples(), `$["v"]`).Domain; domain != nil {
				t.Fatal(domain)
			}
		})
	}
	p := newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"v":1}`)
	evidence, _ := p.Evidence("")
	wire, _ := evidence.EncodePrivate()
	decoded, err := DecodeEvidence(wire)
	if err != nil {
		t.Fatal(err)
	}
	decoded.p.fields[`$["v"]`].domain = domainState{unknown: true}
	if decoded.SummaryWithExamples().Fields[1].Domain != nil {
		t.Fatal("unknown legacy state upgraded to exact domain")
	}
}
