package planner

import "testing"

func TestEqualityContract(t *testing.T) {
	for _, tc := range []struct {
		name, question string
		literals       []string
		groups         map[string][]int
		ok             bool
	}{
		{"version range", "Notepad++ older than version 8.6.2", []string{"Notepad++", "<8.6.2"}, nil, false},
		{"range with grounded literal", "version older than 8.6.2", []string{"8.6.2"}, nil, false},
		{"fabricated value", "count state active", []string{"true"}, nil, false},
		{"substring", "account a01", []string{"a0"}, nil, false},
		{"sentence period", "version 8.6.2.", []string{"8.6.2"}, nil, true},
		{"version prefix", "version 8.6.2.1", []string{"8.6.2"}, nil, false},
		{"exact version", "Notepad++ version 8.6.2 installed", []string{"Notepad++", "8.6.2"}, map[string][]int{"apps": {2}}, true},
		{"quoted cue", `count labels equal to "older than"`, []string{"older than"}, nil, true},
		{"wrong conjunction", "widget-A and backordered whether or not it is widget-A", []string{"widget-A", "backordered"}, map[string][]int{"items": {2}}, false},
		{"separate groups", "widget-A and backordered whether or not it is widget-A", []string{"widget-A", "backordered"}, map[string][]int{"items": {1, 1}}, true},
		{"wrong independent", "x and y on same element", []string{"x", "y"}, map[string][]int{"items": {1, 1}}, false},
		{"mixed scope", "x on same element and possibly different y", nil, map[string][]int{"items": {2}}, false},
		{"multiple arrays", "possibly different elements", nil, map[string][]int{"x": {1}, "y": {1}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckEqualityContract(tc.question, EqualityContract{Literals: tc.literals, Groups: tc.groups})
			if (err == nil) != tc.ok {
				t.Fatalf("got %v, want accepted=%v", err, tc.ok)
			}
		})
	}
}
