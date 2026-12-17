package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type chunkCatalog struct {
	schemacatalog.Catalog
	source jsonprofile.Source
	calls  int
	drift  bool
}

func (r *chunkCatalog) Lookup(_ context.Context, _ jsonprofile.Collection, revision int64, ids []string) (schemacatalog.Generation, error) {
	r.calls++
	if len(ids) > 32 {
		return schemacatalog.Generation{}, schemacatalog.ErrSearch
	}
	if r.drift && r.calls == 2 {
		revision++
	}
	g := schemacatalog.Generation{Revision: revision, Profile: jsonprofile.Summary{Source: r.source, Version: jsonprofile.Version, Complete: true}}
	for _, id := range ids {
		g.Profile.Fields = append(g.Profile.Fields, jsonprofile.Field{ID: id})
	}
	return g, nil
}
func TestTreeFieldLookupChunksPreserveGeneration(t *testing.T) {
	cut := QueryCut{tenant: "t", reader: &QueryReader{}, tables: map[string]TableSnapshot{"c": {SnapshotID: 1}}}
	source, _ := cut.SchemaIdentity("c")
	ids := []string{}
	for i := 0; i < 70; i++ {
		ids = append(ids, fmt.Sprintf("field-%d", i))
	}
	for _, drift := range []bool{false, true} {
		repo := &chunkCatalog{source: source, drift: drift}
		a := &CollectionAPI{repo: repo}
		got, err := a.relationGeneration(context.Background(), cut, "c", 7, ids)
		if drift {
			if !errors.Is(err, schemacatalog.ErrConflict) || len(got.Profile.Fields) != 0 {
				t.Fatal(got, err)
			}
		} else if err != nil || len(got.Profile.Fields) != 70 || got.Revision != 7 || repo.calls != 3 {
			t.Fatal(got, err, repo.calls)
		}
	}
}
