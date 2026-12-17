package backgroundwork

import "testing"

func TestSchedulingGroupDoesNotChangeIdentity(t *testing.T) {
	s := JobSpec{Tenant: "t", Kind: "validate", Target: "pair", HandlerVersion: 1, PolicyRevision: "v1", Inputs: []Revision{{Name: "source", Value: "one"}}}
	a, err := s.ID()
	if err != nil {
		t.Fatal(err)
	}
	s.SchedulingGroup = "collection"
	s.ServiceWeight = 4
	b, err := s.ID()
	if err != nil || a != b {
		t.Fatal("fairness hint must not duplicate durable work", a, b, err)
	}
	s.SchedulingGroup = "bad\nkey"
	if s.Validate() == nil {
		t.Fatal("invalid scheduling group accepted")
	}
	s.SchedulingGroup = "collection"
	s.ServiceWeight = 17
	if s.Validate() == nil {
		t.Fatal("unbounded service weight accepted")
	}
}
