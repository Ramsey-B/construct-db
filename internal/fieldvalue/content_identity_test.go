package fieldvalue

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestMetadataContentIdentity(t *testing.T) {
	m := validMembershipSource("devices", "raw-1", "posting-1")
	m.ContentRevision = "publication-1"
	c := CountSummarySource{Coverage: m.Coverage, Occurrences: m.Postings, ContentRevision: m.ContentRevision}
	mp, _ := MembershipSourceProof([]MembershipSource{m})
	cp, _ := CountSummarySourceProof([]CountSummarySource{c})
	// Equivalent rewrites/shared-shard writes change only physical read handles.
	m.Postings.Snapshot = "posting-2"
	c.Occurrences.Snapshot = "occurrence-2"
	if p, _ := MembershipSourceProof([]MembershipSource{m}); p != mp {
		t.Fatal("physical rebase invalidated membership")
	}
	if p, _ := CountSummarySourceProof([]CountSummarySource{c}); p != cp {
		t.Fatal("physical rebase invalidated count summary")
	}
	// Serialization/restart retains the actual old/new snapshot, not a fabricated
	// snapshot equal to the logical revision.
	wire, _ := json.Marshal(m)
	var restored MembershipSource
	if err := json.Unmarshal(wire, &restored); err != nil || !reflect.DeepEqual(restored, m) {
		t.Fatal(restored, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*MembershipSource, *CountSummarySource)
	}{
		{"replacement", func(m *MembershipSource, c *CountSummarySource) {
			m.ContentRevision = "publication-2"
			c.ContentRevision = "publication-2"
		}},
		{"raw source", func(m *MembershipSource, c *CountSummarySource) {
			m.Coverage.Source.Snapshot = "raw-2"
			c.Coverage.Source.Snapshot = "raw-2"
		}},
		{"delete", func(m *MembershipSource, c *CountSummarySource) {
			m.Coverage.ExpectedRecords--
			m.Coverage.IndexedRecords--
			c.Coverage = m.Coverage
		}},
		{"table", func(m *MembershipSource, c *CountSummarySource) {
			m.Postings.TableUUID = "new-table"
			c.Occurrences.TableUUID = "new-table"
		}},
		{"tenant", func(m *MembershipSource, c *CountSummarySource) {
			m.Coverage.Tenant = "other"
			c.Coverage.Tenant = "other"
		}},
		{"key", func(m *MembershipSource, c *CountSummarySource) {
			m.Coverage.DigestKeyID = "new-key"
			c.Coverage.DigestKeyID = "new-key"
		}},
		{"legacy", func(m *MembershipSource, c *CountSummarySource) { m.ContentRevision = ""; c.ContentRevision = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm, cc := m, c
			tc.change(&mm, &cc)
			if p, _ := MembershipSourceProof([]MembershipSource{mm}); p == mp {
				t.Fatal("changed membership authority accepted")
			}
			if p, _ := CountSummarySourceProof([]CountSummarySource{cc}); p == cp {
				t.Fatal("changed count authority accepted")
			}
		})
	}
	m.ContentRevision = ""
	c.ContentRevision = ""
	mp, _ = MembershipSourceProof([]MembershipSource{m})
	cp, _ = CountSummarySourceProof([]CountSummarySource{c})
	m.Postings.Snapshot = "another"
	c.Occurrences.Snapshot = "another"
	if p, _ := MembershipSourceProof([]MembershipSource{m}); p == mp {
		t.Fatal("legacy membership allowed rebase")
	}
	if p, _ := CountSummarySourceProof([]CountSummarySource{c}); p == cp {
		t.Fatal("legacy count allowed rebase")
	}
}
