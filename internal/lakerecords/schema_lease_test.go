package lakerecords

import (
	"testing"
	"time"
)

func TestSchemaSourceLeaseTracksStepTimeout(t *testing.T) {
	s, err := NewSchemaSource(&QueryReader{protectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	if s.workLease != time.Minute {
		t.Fatal("default work lease", s.workLease)
	}
	configured, err := s.WithStepTimeout(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if configured.workLease != 5*time.Minute+15*time.Second || s.workLease != time.Minute {
		t.Fatal("configured work lease", configured.workLease, s.workLease)
	}
	for _, timeout := range []time.Duration{29 * time.Second, 10*time.Minute + time.Second} {
		if _, err = s.WithStepTimeout(timeout); err == nil {
			t.Fatal("invalid step timeout", timeout)
		}
	}
}
