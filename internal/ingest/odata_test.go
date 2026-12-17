package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"jsonstorage/internal/sourcesim"
)

func TestODataReferenceReaderMatchesOracleAndResumes(t *testing.T) {
	world, server := startSim(t, sourcesim.Scenario{Seed: 3, People: 30, Devices: 40, Token: "sim"})
	defer server.Close()
	oracle := intuneOracle(t, world)
	adapter := OData{}
	cfg := config(server.URL, 2)
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "managedDevices", IDField: "id"}
	handle := Handle{Authorization: "Bearer sim"}
	store := &memStore{}
	writer := &memRecords{}
	tokens := &memTokens{}

	first, err := Apply(context.Background(), adapter, ReadRequest{
		Config: cfg, Handle: handle, Partition: "managedDevices", MaxPages: 1,
	}, spec, writer, tokens, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.FullListing || first.Written == 0 || first.Written >= len(oracle) {
		t.Fatalf("first page wrote %d of %d, full %v", first.Written, len(oracle), first.FullListing)
	}
	if _, ok, _ := store.Get(context.Background(), "managedDevices"); !ok {
		t.Fatal("checkpoint missing after a durable page")
	}

	writer.failAt = writer.accepted + 1
	if _, err := Apply(context.Background(), adapter, ReadRequest{
		Config: cfg, Handle: handle, Partition: "managedDevices",
	}, spec, writer, tokens, store, nil); !errors.Is(err, ErrBackpressure) {
		t.Fatalf("backpressure: %v", err)
	}
	held := store.state

	writer.failAt = 0
	done, err := Apply(context.Background(), adapter, ReadRequest{
		Config: cfg, Handle: handle, Partition: "managedDevices",
	}, spec, writer, tokens, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !done.FullListing || done.SourceTotal == nil || *done.SourceTotal != int64(len(oracle)) {
		t.Fatalf("complete %+v, oracle %d", done, len(oracle))
	}
	if len(writer.recs) != len(oracle) {
		t.Fatalf("wrote %d records, oracle %d", len(writer.recs), len(oracle))
	}
	for id, raw := range writer.recs {
		want, ok := oracle[id]
		if !ok {
			t.Fatalf("unexpected record %s", id)
		}
		var got struct {
			Name string `json:"deviceName"`
		}
		if json.Unmarshal(raw, &got) != nil || got.Name != want {
			t.Fatalf("record %s name %q, oracle %q", id, got.Name, want)
		}
	}
	if store.state == held {
		t.Fatal("resume did not advance the checkpoint")
	}
	if writer.issues != len(oracle) {
		t.Fatalf("issued %d tokens for %d records", writer.issues, len(oracle))
	}

	issued := writer.issues
	replay, err := Apply(context.Background(), adapter, ReadRequest{
		Config: cfg, Handle: handle, Partition: "managedDevices", State: `{"next":""}`,
	}, spec, writer, tokens, nil, nil)
	if err != nil || !replay.FullListing || len(writer.recs) != len(oracle) {
		t.Fatalf("replay %+v err %v", replay, err)
	}
	if writer.issues != issued {
		t.Fatalf("replay minted tokens: %d then %d", issued, writer.issues)
	}
}

func TestExpiredCursorDoesNotAdvanceAndRateLimitWritesNothing(t *testing.T) {
	world, server := startSim(t, sourcesim.Scenario{
		Seed: 3, People: 20, Devices: 20, Token: "sim", CursorTTL: -time.Second,
	})
	defer server.Close()
	adapter := OData{}
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "managedDevices"}
	store := &memStore{}
	writer := &memRecords{}
	result, err := Apply(context.Background(), adapter, ReadRequest{
		Config: config(server.URL, 1), Handle: Handle{Authorization: "Bearer sim"}, Partition: "managedDevices",
	}, spec, writer, &memTokens{}, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.FullListing || store.state != `{"next":""}` {
		t.Fatalf("expired cursor result %+v state %s", result, store.state)
	}
	if writer.accepted == 0 || writer.accepted >= len(intuneOracle(t, world)) {
		t.Fatalf("expired cursor wrote %d", writer.accepted)
	}

	_, limited := startSim(t, sourcesim.Scenario{
		Seed: 3, People: 10, Devices: 10, Token: "sim", Faults: sourcesim.Faults{RateLimitPercent: 100, RetryAfter: 1},
	})
	defer limited.Close()
	blocked := &memRecords{}
	none := &memStore{}
	result, err = Apply(context.Background(), adapter, ReadRequest{
		Config: config(limited.URL, 2), Handle: Handle{Authorization: "Bearer sim"}, Partition: "managedDevices",
	}, spec, blocked, &memTokens{}, none, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.FullListing || blocked.accepted != 0 || none.have {
		t.Fatalf("rate limit wrote %d full %v checkpoint %v", blocked.accepted, result.FullListing, none.have)
	}
}

func TestValidateRejectsASecretlessBadConfig(t *testing.T) {
	if err := (OData{}).Validate(json.RawMessage(`{"base_url":"ftp://x","path":"devices","page_size":1}`)); err == nil {
		t.Fatal("accepted a non-http base url")
	}
	world, server := startSim(t, sourcesim.Scenario{Seed: 1, People: 5, Devices: 5, Token: "sim"})
	defer server.Close()
	_ = world
	if err := (OData{}).Check(context.Background(), config(server.URL, 1), Handle{}); err == nil {
		t.Fatal("check succeeded without a token")
	}
}

func startSim(t *testing.T, scenario sourcesim.Scenario) (*sourcesim.World, *httptest.Server) {
	t.Helper()
	world, err := sourcesim.New(scenario)
	if err != nil {
		t.Fatal(err)
	}
	return world, httptest.NewServer(world.Handler())
}

func config(base string, page int) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{
		"base_url": base, "path": "/v1.0/deviceManagement/managedDevices", "page_size": page,
	})
	return raw
}

func intuneOracle(t *testing.T, world *sourcesim.World) map[string]string {
	t.Helper()
	target := world.Counts()["managedDevices"]
	out := map[string]string{}
	for i := int64(0); int64(len(out)) < target; i++ {
		item, ok := world.Record("managedDevices", i)
		if !ok {
			if i > world.Scenario.Devices*2+64 {
				t.Fatalf("oracle scan found %d of %d", len(out), target)
			}
			continue
		}
		raw, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			ID   string `json:"id"`
			Name string `json:"deviceName"`
		}
		if json.Unmarshal(raw, &doc) != nil || doc.ID == "" {
			t.Fatalf("record %d has no id", i)
		}
		out[doc.ID] = doc.Name
	}
	return out
}

type memStore struct {
	state string
	have  bool
}

func (m *memStore) Put(_ context.Context, _, state string) error {
	m.state = state
	m.have = true
	return nil
}

func (m *memStore) Get(_ context.Context, _ string) (string, bool, error) {
	return m.state, m.have, nil
}
