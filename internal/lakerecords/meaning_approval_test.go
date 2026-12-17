package lakerecords

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type approvalCatalog struct {
	schemacatalog.Catalog
	generations map[string]schemacatalog.Generation
}

func (r *approvalCatalog) Lookup(_ context.Context, c jsonprofile.Collection, _ int64, _ []string) (schemacatalog.Generation, error) {
	return r.generations[c.CollectionID], nil
}

func TestDeclaredApprovalUsesPublishedContractsWhileMeasurementRequiresExactCut(t *testing.T) {
	ctx := context.Background()
	cut := QueryCut{tenant: "tenant", reader: &QueryReader{}, tables: map[string]TableSnapshot{
		"devices": {SnapshotID: 2, TableUUID: "devices"}, "people": {SnapshotID: 3, TableUUID: "people"},
	}}
	repo := &approvalCatalog{generations: map[string]schemacatalog.Generation{}}
	for col, raw := range map[string]string{
		"devices": `{"owners":[{"person":"a","realm":"r"}]}`,
		"people":  `{"id":"a","realm":"r"}`,
	} {
		source, err := cut.SchemaIdentity(col)
		if err != nil {
			t.Fatal(err)
		}
		source.Snapshot = "published-before-append-or-rewrite"
		p, err := jsonprofile.New(source, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err = p.Observe([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		repo.generations[col] = schemacatalog.Generation{Revision: 1, Profile: p.Summary()}
	}
	field := func(col, path string) string {
		return jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: "tenant", CollectionID: col}, path)
	}
	d := schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "devices", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "people", Generation: 1},
		KeyMode: schemacatalog.ElementTupleV1,
		Pairs: []schemacatalog.RelationPair{
			{Left: field("devices", `$["owners"][]["person"]`), Right: field("people", `$["id"]`), Type: "string"},
			{Left: field("devices", `$["owners"][]["realm"]`), Right: field("people", `$["realm"]`), Type: "string"},
		},
	}
	a := &CollectionAPI{repo: repo}
	bindings, err := a.declaredRelationBindings(ctx, cut, d)
	if err != nil || len(bindings) != 2 || len(bindings[0].Left.ArrayPaths) != 1 {
		t.Fatal("complete compound contract rejected after source advance", bindings, err)
	}
	li, _ := pairIDs(d)
	if _, err = a.relationGeneration(ctx, cut, "devices", 1, li); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("exact statistical measurement accepted stale source", err)
	}
	current, _ := cut.SchemaIdentity("devices")
	if !queryCollection(repo.generations["devices"], current).ValidateTypes {
		t.Fatal("stale contract lost execution-time validation")
	}
	for _, tc := range []struct {
		name   string
		change func(*schemacatalog.Generation)
	}{
		{"incomplete", func(g *schemacatalog.Generation) { g.Profile.Complete = false }},
		{"other tenant", func(g *schemacatalog.Generation) { g.Profile.Source.TenantID = "other" }},
		{"other population", func(g *schemacatalog.Generation) { g.Profile.Source.Slice = "partial" }},
		{"different revision", func(g *schemacatalog.Generation) { g.Revision++ }},
		{"missing fields", func(g *schemacatalog.Generation) { g.Profile.Fields = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := repo.generations["devices"]
			changed := original
			tc.change(&changed)
			repo.generations["devices"] = changed
			defer func() { repo.generations["devices"] = original }()
			if _, err := a.declaredRelationBindings(ctx, cut, d); err == nil {
				t.Fatal("invalid contract approved")
			}
		})
	}
	d.Pairs[0].Type = "integer"
	if _, err := a.declaredRelationBindings(ctx, cut, d); err == nil {
		t.Fatal("wrong declared key type approved")
	}
}
