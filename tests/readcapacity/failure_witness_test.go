package readcapacity

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

// Capture once, only after an answer has already failed the exactness gate.
// Ordinary cursor cleanup otherwise removes the physical plan before diagnosis.
// No retry, refreshed query, signing key, operation token or payload is retained.
type failureWitness struct {
	Plan                     queryspec.Plan
	Limits                   queryspec.Limits
	Sources                  []collectionapi.CollectionVersion
	ExpectedIDs, ReturnedIDs []string
	CapturedState            json.RawMessage `json:",omitempty"`
	CaptureError             string          `json:",omitempty"`
}

func retainFailureWitness(ctx context.Context, cut cut, q collectionapi.Query, answer collectionapi.Result) *failureWitness {
	w := &failureWitness{Plan: q.Plan, Limits: q.Limits, Sources: cut.Sources}
	expected := cut.Raw
	if q.Plan.Mode == "records" && cut.SelectedRaw != nil {
		expected = cut.SelectedRaw
	}
	for id := range expected {
		w.ExpectedIDs = append(w.ExpectedIDs, id)
	}
	for _, r := range answer.Records {
		w.ReturnedIDs = append(w.ReturnedIDs, r.ID)
	}
	sort.Strings(w.ExpectedIDs)
	sort.Strings(w.ReturnedIDs)
	parts := strings.Split(strings.TrimPrefix(cut.Token, "qs1."), ".")
	if len(parts) != 3 || len(parts[0]) != 48 {
		w.CaptureError = "invalid synthetic snapshot reference"
		return w
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable")
	if err == nil {
		defer db.Close()
		err = db.QueryRowContext(ctx, `SELECT jsonb_build_object('Tables',convert_from(state,'UTF8')::jsonb->'Tables',
'Catalog',convert_from(state,'UTF8')::jsonb->'Catalog',
'Scope',convert_from(state,'UTF8')::jsonb->'Scope',
'Metadata',jsonb_build_object('SchemaReferences',true,'Schemas',convert_from(state,'UTF8')::jsonb->'Metadata'->'Schemas')) FROM lake_admission.record_cursors
WHERE namespace='trino_application' AND tenant=$1 AND id=$2`, os.Getenv("CAPACITY_TENANT"), parts[0]).Scan(&w.CapturedState)
	}
	if err != nil {
		w.CaptureError = err.Error()
	}
	return w
}
