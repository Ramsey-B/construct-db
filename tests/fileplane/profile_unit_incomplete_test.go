package fileplane

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestNativeUnitIncompleteEvidenceRemainsIncomplete(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "t", Slice: "s", Prefix: "a", Generation: 1}
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "objects"}, Slice: "s", Snapshot: "unit:key"}
	p, err := jsonprofile.New(source, profileLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"ok":1}`)); err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"x":1,"x":2}`)); !errors.Is(err, jsonprofile.ErrIncomplete) {
		t.Fatal("duplicate keys did not mark incomplete coverage", err)
	}
	e, err := p.Evidence(a.Prefix)
	if err != nil {
		t.Fatal(err)
	}
	private, err := e.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal([]json.RawMessage{private})
	if err != nil {
		t.Fatal(err)
	}
	wire, err := json.Marshal(profileProgressEnvelope{Payload: payload, Digest: fmt.Sprintf("%x", sha256.Sum256(payload))})
	if err != nil {
		t.Fatal(err)
	}
	units, err := decodeProfileUnit(a, "key", wire)
	if err != nil || len(units) != 1 {
		t.Fatal("typed incomplete evidence rejected", err)
	}
	source.Snapshot = "fp_1@1"
	merged, err := jsonprofile.MergeLeafSources(source, a.Prefix, units)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := profileEvidenceSummary(a, map[string]*jsonprofile.Evidence{"objects": merged})
	if err != nil {
		t.Fatal(err)
	}
	s := summary.Collections[0]
	if summary.Complete || s.Complete || s.RecordsSeen != 2 || s.RecordsProfiled != 1 || len(s.Reasons) != 1 || s.Reasons[0] != "duplicate_object_keys" {
		t.Fatal("incomplete evidence became complete or lost counts/reason", summary)
	}
	if _, err = decodeProfileUnit(a, "other-key", wire); err == nil {
		t.Fatal("accepted wrong source binding")
	}
	wire[len(wire)/2] ^= 1
	if _, err = decodeProfileUnit(a, "key", wire); err == nil {
		t.Fatal("accepted corrupt evidence")
	}
}
