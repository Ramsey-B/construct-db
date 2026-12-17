package schemafixture

import (
	"fmt"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestOracleKnownFacts(t *testing.T) {
	f := Facts(map[string]string{"a": `{"a.b":[1,1.0,"1",null],"date":"2026-10-12"}`, "b": `{"a.b":[true],"date":"2026-02-30"}`})
	v := f[`$["a.b"][]`]
	if len(f) != 4 || v.Documents != 2 || v.Occurrences != 5 || v.Eligible != 4 || len(v.Distinct) != 3 || len(v.Examples) != 4 || f[`$["date"]`].Formats["iso-date"] != 1 {
		t.Fatal(f)
	}
	for _, d := range Domains() {
		for i := 0; i < 8; i++ {
			if got := d.Matches(d.Document(17, i, 0)); got != (i%2 == 0) {
				t.Fatal(d.Name, i, got)
			}
		}
	}
}

func TestCrossDomainProfiles(t *testing.T) {
	checks := 0
	for _, seed := range []int64{17, 41, 97} {
		for _, d := range Domains() {
			t.Run(fmt.Sprintf("%s/%d", d.Name, seed), func(t *testing.T) {
				records := map[string]string{}
				ids := map[string]string{}
				for epoch := 0; epoch < 3; epoch++ {
					for i := 0; i < 8; i++ {
						id := fmt.Sprint(i)
						if epoch == 1 && i == 1 {
							delete(records, id)
						} else if epoch != 1 || i == 0 || i == 2 || i == 5 {
							records[id] = d.Document(seed, i, epoch)
						}
					}
					p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "reference", CollectionID: d.Name}, Slice: "current", Snapshot: fmt.Sprint(epoch)}, jsonprofile.DefaultLimits())
					if err != nil {
						t.Fatal(err)
					}
					for _, id := range IDs(records) {
						if err := p.Observe([]byte(records[id])); err != nil {
							t.Fatal(err)
						}
					}
					s := p.SummaryWithExamples()
					if !s.Complete || s.RecordsProfiled != int64(len(records)) {
						t.Fatal("coverage", s.Reasons)
					}
					if err := CheckFields(s.Fields, records, true); err != nil {
						t.Fatal(err)
					}
					for _, f := range s.Fields {
						if old := ids[f.Path]; old != "" && old != f.ID {
							t.Fatal("identity drift", f.Path)
						}
						ids[f.Path] = f.ID
					}
					checks++
				}
			})
		}
	}
	if checks != 54 {
		t.Fatal(checks)
	}
	t.Logf("%d independently checked schema generations across six shapes and three fixed seeds", checks)
}
