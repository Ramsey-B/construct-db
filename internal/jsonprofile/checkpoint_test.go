package jsonprofile

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

func TestCheckpointExactBindingAndIsolation(t *testing.T) {
	e := rangeEvidence(t, FieldRange{}, rangeSource, DefaultLimits(), `{"id":"one","members":[{"id":"two"}],"cost":9007199254740993}`)
	want, err := e.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	c, err := e.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := c.Match(want); !ok || got != e {
		t.Fatal("trusted binding missing")
	}
	if _, err = json.Marshal(c); err == nil {
		t.Fatal("private handle serialized")
	}
	copy := c.Bytes()
	copy[0] = 'x'
	if _, ok := c.Match(copy); ok {
		t.Fatal("mutated encoding matched")
	}
	if !bytes.Equal(c.Bytes(), want) {
		t.Fatal("returned bytes alias handle")
	}
	input := bytes.Clone(want)
	d, err := DecodeCheckpoint(input)
	if err != nil {
		t.Fatal(err)
	}
	input[0] = 'x'
	if _, ok := d.Match(want); !ok {
		t.Fatal("decoder retained mutable input")
	}
	if _, err = DecodeCheckpoint(input); err == nil {
		t.Fatal("corrupt bytes accepted")
	}
	for _, missing := range []*Checkpoint{nil, {}} {
		if _, ok := missing.Match(want); ok {
			t.Fatal("empty authority matched")
		}
	}
	// Every exported view must remain independent of immutable evidence.
	s := e.SummaryWithExamples()
	for i := range s.Fields {
		s.Fields[i].Types["forged"] = 100
		if s.Fields[i].Examples != nil && len(s.Fields[i].Examples.JSON) > 0 {
			s.Fields[i].Examples.JSON[0] = `"forged"`
		}
		if len(s.Fields[i].ArrayAncestors) > 0 {
			s.Fields[i].ArrayAncestors[0] = "forged"
		}
	}
	for _, signature := range e.DiscoverySignatures() {
		if len(signature.Hashes) > 0 {
			signature.Hashes[0] = 0
		}
	}
	h := e.Header()
	if h.Fields != nil {
		t.Fatal("header materialized fields")
	}
	summary := e.Summary()
	summary.Fields = nil
	if !reflect.DeepEqual(h, summary) {
		t.Fatal("header changed coverage")
	}
	h.Range.After = "forged"
	p, err := e.ResumeLeaf()
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"extra":true}`)); err != nil {
		t.Fatal(err)
	}
	after, err := e.EncodePrivate()
	if err != nil || !bytes.Equal(want, after) {
		t.Fatal("mutable view changed evidence", err)
	}
}
