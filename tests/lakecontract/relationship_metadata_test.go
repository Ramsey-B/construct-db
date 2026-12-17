package lakecontract

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sync/atomic"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeMetadataRelationshipValidation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated bucket fixture only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	f.seed("left", map[string]string{"a": `{"ref":"A","ambiguous":"A"}`, "b": `{"ref":"B","ambiguous":"A"}`, "c": `{"ref":"C","ambiguous":"B"}`})
	f.seed("right", map[string]string{"b": `{"key":"B"}`, "c": `{"key":"C"}`})
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "left", Generation: f.generations["left"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "right", Generation: f.generations["right"].Generation}, Pairs: []schemacatalog.RelationPair{{Left: f.fields["left"][`$["ref"]`], Right: f.fields["right"][`$["key"]`], Type: "string"}}}
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "left"}
	ctx := context.Background()
	validate := func(ports *lakerecords.CollectionAPI, request collectionapi.RelationshipValidationRequest) (collectionapi.RelationshipValidation, map[string]int, error) {
		phases := map[string]int{}
		traced := lakerecords.WithQueryPhaseObserver(ctx, func(e lakerecords.QueryPhaseEvent) {
			if e.End {
				phases[e.Phase]++
			}
		})
		v, err := ports.ValidateRelationship(traced, c, request)
		return v, phases, err
	}
	request := collectionapi.RelationshipValidationRequest{Definition: d}
	v, phases, err := validate(h.ports, request)
	if err != nil || !v.Complete || v.Evidence.JoinPairs != "2" || v.Evidence.Left.MatchedRecords != 2 || phases["relationship_observe"] != 1 || phases["capture_register"] != 0 || phases["source_check"] != 0 {
		t.Fatal("metadata proof did not avoid file work", v, phases, err)
	}
	// Hide domains and cache to force an independent whole-population SQL arm.
	sqlPorts, err := lakerecords.NewCollectionAPI(a, h.r, domainCostCatalog{Catalog: h.repo, strip: true})
	if err != nil {
		t.Fatal(err)
	}
	scanned, phases, err := validate(sqlPorts, request)
	if err != nil || !reflect.DeepEqual(v.Evidence, scanned.Evidence) || phases["capture_register"] != 1 || phases["source_check"] == 0 {
		t.Fatal("SQL evidence differs or lost protection", v, scanned, phases, err)
	}
	// Retention blocks new file captures, not catalog/schema-only observations.
	reservation, err := a.ReserveRetention(ctx, c, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseRetention(context.Background(), reservation)
	v, phases, err = validate(h.ports, request)
	if err != nil || v.Cache != "hit" || phases["relationship_observe"] != 1 || phases["capture_register"] != 0 {
		t.Fatal("metadata-only validation blocked or skipped fresh check", v, phases, err)
	}
	receipt := request
	receipt.After = []collectionapi.After{{RecordID: "a", OperationID: "unissued"}}
	if _, phases, err := validate(h.ports, receipt); err == nil || phases["capture_register"] != 1 || phases["relationship_observe"] != 0 {
		t.Fatal("receipt request bypassed protected capture", phases, err)
	}
	fallback := request
	fallback.Definition.Pairs = []schemacatalog.RelationPair{{Left: f.fields["left"][`$["ambiguous"]`], Right: d.Pairs[0].Right, Type: "string"}}
	if _, phases, err := validate(h.ports, fallback); err == nil || phases["capture_register"] != 1 || phases["relationship_observe"] != 0 {
		t.Fatal("unknown frequencies bypassed protected capture", phases, err)
	}
	if err := a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	var mode, loads atomic.Int32
	load := lakeQueryLoader(t, warehouse)
	reader, err := lakerecords.NewQueryReader(a, func(ctx context.Context, table string) (lakerecords.TableSnapshot, error) {
		loads.Add(1)
		if mode.Load() == 2 {
			return lakerecords.TableSnapshot{}, errors.New("injected catalog failure")
		}
		s, e := load(ctx, table)
		if mode.Load() == 1 {
			s.SnapshotID++
		}
		return s, e
	}, lakerecords.QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ports, err := lakerecords.NewCollectionAPI(a, reader, h.repo)
	if err != nil {
		t.Fatal(err)
	}
	if v, _, e := validate(ports, request); e != nil || v.Cache != "hit" || loads.Load() != 2 {
		t.Fatal("cache hit did not load both fresh sources", v, e, loads.Load())
	}
	for _, m := range []int32{1, 2} {
		mode.Store(m)
		if out, _, e := validate(ports, request); e == nil || out.Complete || out.LeftSource != "" {
			t.Fatal("stale/unavailable catalog reused proof", m, out, e)
		}
	}
	if out, e := h.ports.ValidateRelationship(ctx, jsonprofile.Collection{TenantID: "other", CollectionID: "left"}, request); e == nil || out.Complete {
		t.Fatal("cross-tenant proof reused", out, e)
	}
	// A changed population invalidates both the old generation and cached proof.
	m := h.write("primary", "left", "c", `{"ref":"X","ambiguous":"B"}`, false)
	g := h.ready("primary", "left", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	if out, _, e := validate(h.ports, request); e == nil || out.Complete {
		t.Fatal("old generation accepted after replacement", out, e)
	}
	request.Definition.Left.Generation = g.Generation
	v, _, err = validate(h.ports, request)
	if err != nil || v.Cache == "hit" || v.Evidence.JoinPairs != "1" {
		t.Fatal("replacement reused old counts", v, err)
	}
	m = h.write("primary", "right", "b", "", true)
	g = h.ready("primary", "right", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	request.Definition.Right.Generation = g.Generation
	v, _, err = validate(h.ports, request)
	if err != nil || v.Cache == "hit" || v.Evidence.JoinPairs != "0" {
		t.Fatal("delete reused old counts", v, err)
	}
	t.Log("exact metadata equals SQL; no file pin/read; fresh sources on cache hit; reservation/receipt/fallback boundaries; stale catalog, tenant, replacement and delete checks pass")
}
