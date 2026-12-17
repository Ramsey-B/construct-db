package lakerecords

import (
	"reflect"
	"testing"
)

func TestNominationProbeDigestsAreUniqueAndStable(t *testing.T) {
	got := nominationProbeDigests([][]string{{"c", "a", "c"}, {"b", "a"}})
	if !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("unexpected probe digest set: %v", got)
	}
	if got := nominationProbeDigests(nil); len(got) != 0 {
		t.Fatalf("empty nomination acquired probes: %v", got)
	}
}

func TestNominationProbeGroupsPreserveCompleteBoundedSetInOneScan(t *testing.T) {
	probes := []string{
		"018a5c7b3f4d2e109876543210abcdef018a5c7b3f4d2e109876543210abcdef",
		"11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff",
		"22334455667788990011aabbccddeeff22334455667788990011aabbccddeeff",
		"33445566778899001122aabbccddeeff33445566778899001122aabbccddeeff",
		"44556677889900112233aabbccddeeff44556677889900112233aabbccddeeff",
		"55667788990011223344aabbccddeeff55667788990011223344aabbccddeeff",
	}
	groups := nominationProbeGroups(probes, 32)
	if len(groups) != 1 || !reflect.DeepEqual(groups[0], probes) {
		t.Fatalf("nomination split or changed bounded probes: %v", groups)
	}
	if fallback := nominationProbeGroups(probes, 0); len(fallback) != 1 || !reflect.DeepEqual(fallback[0], probes) {
		t.Fatalf("compatibility grouping changed probes: %v", fallback)
	}
	if got := nominationProbeGroups(nil, 32); got != nil {
		t.Fatalf("empty probes created a scan: %v", got)
	}
}
