package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeRetrievalLoad(t *testing.T)     { runRetrievalLoad(t, false) }
func TestLakeRetrievalLoadLive(t *testing.T) { runRetrievalLoad(t, true) }

// Finite no-provider diagnostic: same real catalog, no loaded qualification claim.
func TestLakeRetrievalPreparation(t *testing.T) {
	for _, lane := range []string{"retrieval-diagnostic", "retrieval-diagnostic-described"} {
		t.Run(lane, func(t *testing.T) { runLakeQuestionWideFields(t, false, lane) })
	}
}

func retrievalQuestion(ctx context.Context, endpoint, question string) sustainedReply {
	return followupLoadRequest(ctx, endpoint, map[string]string{"question": question})
}

func TestRetrievalQuestionOnlyWire(t *testing.T) {
	seen := make(chan map[string]json.RawMessage, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		seen <- body
		w.WriteHeader(http.StatusOK)
	}))
	defer s.Close()
	out := retrievalQuestion(context.Background(), s.URL, "Count the consignments.")
	if out.err != nil || out.status != 200 {
		t.Fatal(out.err, out.status)
	}
	body := <-seen
	if len(body) != 1 || string(body["question"]) != `"Count the consignments."` {
		t.Fatal("request must omit scope, discovery flag and limits", body)
	}
}

type measuredPublishedFixture struct{ collectionapi.Catalog }

func (measuredPublishedFixture) Schema(context.Context, jsonprofile.Collection, []collectionapi.After) (collectionapi.Schema, error) {
	panic("measurement wrapper must not reintroduce data-readiness reads")
}

func (measuredPublishedFixture) PublishedSchema(context.Context, jsonprofile.Collection) (collectionapi.Schema, error) {
	return collectionapi.Schema{State: "ready", Generation: 7, Complete: true, Source: "published"}, nil
}

func TestMeasuredCatalogPreservesPublishedPort(t *testing.T) {
	observed := 0
	m := &measuredQuestionCatalog{Catalog: measuredPublishedFixture{}, observe: func(_ jsonprofile.Collection, g collectionapi.Schema) {
		observed++
		if g.Source != "published" {
			t.Fatal(g)
		}
	}}
	g, err := m.PublishedSchema(context.Background(), jsonprofile.Collection{TenantID: "t", CollectionID: "c"})
	if err != nil || g.Generation != 7 || m.schemas.Load() != 1 || observed != 1 {
		t.Fatal(g, err, observed)
	}
}

func runRetrievalLoad(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit isolated qualification")
	}
	if os.Getenv("LAKE_INGEST_RATE") != "1" || capacityFile("cpu.max") != "200000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("frozen 1-write/s, 2CPU/2GiB retrieval trial required")
	}
	for _, lane := range []string{"retrieval-load", "retrieval-load-described"} {
		if !t.Run(lane, func(t *testing.T) { runLakeQuestionWideFields(t, live, lane) }) {
			return // diagnose, rather than spending another live lane after failure
		}
	}
}

func seedRetrievalCatalog(t *testing.T, h *acceptanceHTTP) {
	t.Helper()
	h.metadata("primary", "PUT", "descriptions/current-consignments", schemacatalog.DescriptionWrite{
		Scope: schemacatalog.DescriptionScope{Collections: []string{"parcels"}},
		Text:  "Current cold-chain consignments. Each record is a parcel in active shipping operations, with measurements and insured value. This collection excludes archival shipping receipts.",
	}, 200)
	for i := 0; i < 97; i++ {
		col := fmt.Sprintf("archive_%s_%03d", []string{"parcels", "routes", "teams", "invoices", "research", "devices"}[i%6], i)
		raw := `{"historical":true,"zzCost":999,"zzReadings":[{"sensor":"alpha","value":99}],"zzEnabled":true}`
		m := h.write("primary", col, "old", raw, false)
		h.ready("primary", col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
		if i < 6 {
			h.metadata("primary", "PUT", fmt.Sprintf("descriptions/archive-consignments-%d", i), schemacatalog.DescriptionWrite{
				Scope: schemacatalog.DescriptionScope{Collections: []string{col}},
				Text:  "Historical cold-chain consignments: archival shipping receipts only. Not current operations. Retained for audit, not the live parcel population.",
			}, 200)
		}
	}
	after, total := "", 0
	for {
		b := h.metadata("primary", "POST", "collections/search", schemacatalog.CollectionSearch{Limit: 100, AfterCollection: after}, 200)
		var page schemacatalog.CollectionPage
		if json.Unmarshal(b, &page) != nil {
			t.Fatal("catalog page")
		}
		total += len(page.Collections)
		if page.NextCollection == "" {
			break
		}
		if page.NextCollection <= after {
			t.Fatal("catalog did not advance")
		}
		after = page.NextCollection
	}
	if total != 100 {
		t.Fatal("catalog must contain 100 actual inferred collections", total)
	}
	t.Logf("retrieval_fixture collections=%d target_padding_fields=512 distractors=97 semantic_near_matches=6 question_only=true", total)
}
