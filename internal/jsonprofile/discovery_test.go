package jsonprofile

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestDiscoverySignaturesArePrivateTypedBoundedAndCurrent(t *testing.T) {
	p, _ := New(Source{Collection: Collection{"t", "c"}, Slice: "s", Snapshot: "1"}, DefaultLimits())
	for i := 0; i < 300; i++ {
		if err := p.Observe([]byte(fmt.Sprintf(`{"id":"v-%d","n":%d,"numeric_string":"%d","status":"active","flag":true,"mixed":%v}`, i, i, i, i))); err != nil {
			t.Fatal(err)
		}
	}
	s := p.DiscoverySignatures()
	if len(s) != 5 {
		t.Fatal("unexpected eligible fields", len(s))
	}
	for _, v := range s {
		if !v.Valid() || (len(v.Hashes) != 128 && len(v.Hashes) != 1) || v.Sampled != (len(v.Hashes) == 128) {
			t.Fatal(v)
		}
	}
	b, _ := json.Marshal(p.SummaryWithExamples())
	if strings.Contains(string(b), `"hashes"`) {
		t.Fatal("private hashes leaked into schema")
	}
	e, _ := p.Evidence("")
	data, _ := e.EncodePrivate()
	copy, err := DecodeEvidence(data)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := json.Marshal(s)
	b2, _ := json.Marshal(copy.DiscoverySignatures())
	if string(b1) != string(b2) {
		t.Fatal("checkpoint lost discovery evidence")
	}
	s[0].Hashes[0] = 0
	b2, _ = json.Marshal(p.DiscoverySignatures())
	if string(b1) != string(b2) {
		t.Fatal("signature aliases mutable profile")
	}
	if err = p.Observe([]byte(`{"mixed":"string"}`)); err != nil {
		t.Fatal(err)
	}
	if len(p.DiscoverySignatures()) != 4 {
		t.Fatal("mixed types remained eligible")
	}
	if err = p.Observe([]byte(`{"id":1,"id":2}`)); err == nil {
		t.Fatal("ambiguous fixture accepted")
	}
	if len(p.DiscoverySignatures()) != 0 {
		t.Fatal("incomplete profile produced candidates")
	}
}

func TestSmallStringDomainsAreIndexedButRemainPrivateEvidence(t *testing.T) {
	p, _ := New(Source{Collection: Collection{"t", "c"}, Slice: "s", Snapshot: "1"}, DefaultLimits())
	for i := 0; i < 16; i++ {
		if err := p.Observe([]byte(fmt.Sprintf(`{"x":"scope-%d","id":"id-%d","constant":"active","boolean":%t}`, i%2, i, i%2 == 0))); err != nil {
			t.Fatal(err)
		}
	}
	s := p.DiscoverySignatures()
	if len(s) != 3 {
		t.Fatal(s)
	}
	low, high := 0, 0
	for _, v := range s {
		if !v.Valid() {
			t.Fatal(v)
		}
		if v.GlobalEligible() {
			high++
		} else {
			low++
			if len(v.Hashes) != 2 && len(v.Hashes) != 1 {
				t.Fatal(v)
			}
		}
	}
	if low != 0 || high != 3 {
		t.Fatal(s)
	}
	e, _ := p.Evidence("")
	b, _ := e.EncodePrivate()
	copy, err := DecodeEvidence(b)
	if err != nil || len(copy.DiscoverySignatures()) != 3 {
		t.Fatal("scope evidence lost on restart", err)
	}
}
