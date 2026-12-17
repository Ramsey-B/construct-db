package lakerecords

import "testing"

func TestPositionDeleteUnitApplicability(t *testing.T) {
	data := &schemaFile{Sequence: 3, Spec: 0, Partition: `{"bucket":2}`}
	for _, tt := range []struct {
		name string
		del  schemaFile
		want bool
	}{
		{"same commit", schemaFile{Sequence: 3, Spec: 0, Partition: data.Partition}, true},
		{"newer delete", schemaFile{Sequence: 4, Spec: 0, Partition: data.Partition}, true},
		{"older delete", schemaFile{Sequence: 2, Spec: 0, Partition: data.Partition}, false},
		{"different spec", schemaFile{Sequence: 4, Spec: 1, Partition: data.Partition}, false},
		{"different value", schemaFile{Sequence: 4, Spec: 0, Partition: `{"bucket":3}`}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if positionDeleteApplies(data, &tt.del) != tt.want {
				t.Fatal("wrong delete scope")
			}
		})
	}
}
