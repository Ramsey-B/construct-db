package lakecontract

import (
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

type retiredSeed struct {
	Tenant  string
	Records []struct{ Collection, ID, Raw string }
}
type retiredCase struct {
	Name, Domain, Question, Mode, Sum string
	Count                             int64
	IDs                               []string
	Abstain                           bool
}

func retiredPipeline(t *testing.T) (retiredSeed, []retiredCase) {
	t.Helper()
	var seed retiredSeed
	b, err := os.ReadFile("../nativejson/testdata/pipeline-seed-v1.json")
	if err != nil || json.Unmarshal(b, &seed) != nil || len(seed.Records) != 10 {
		t.Fatal("retained seed", err)
	}
	var suite struct{ Cases []retiredCase }
	b, err = os.ReadFile("../nativejson/testdata/pipeline-v1.json")
	if err != nil || json.Unmarshal(b, &suite) != nil || len(suite.Cases) != 10 {
		t.Fatal("retained cases", err)
	}
	return seed, suite.Cases
}

func TestRetiredOracleFixtures(t *testing.T) {
	seed, cases := retiredPipeline(t)
	for _, r := range seed.Records {
		if !json.Valid([]byte(r.Raw)) || r.ID == "" || r.Collection == "" {
			t.Fatal("invalid original record")
		}
	}
	for _, c := range cases {
		if c.Name == "" || c.Question == "" {
			t.Fatal("invalid original question")
		}
	}
	files, err := filepath.Glob("../nativejson/testdata/*.json")
	if err != nil || len(files) != 9 {
		t.Fatal("missing retained fixtures", len(files), err)
	}
	for _, file := range files {
		b, e := os.ReadFile(file)
		if e != nil || !json.Valid(b) {
			t.Fatal(file, e)
		}
	}
}

func TestRetiredBackendAbsent(t *testing.T) {
	err := filepath.WalkDir("../nativejson", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		name := entry.Name()
		switch filepath.Ext(name) {
		case ".go", ".mod", ".sum", ".yaml", ".yml", ".sql", ".example":
			t.Error("retired executable/configuration restored", path)
		}
		if strings.HasPrefix(name, "Dockerfile") {
			t.Error("retired deployment restored", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Scripted plans verify the preserved engine-independent result contracts.
// This is not an NL/model evaluation or an adoption of old unsupported limits.
func TestLakeRetiredPipelineOracles(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_RETIRED_ORACLES") != "1" {
		t.Skip("explicit retained-oracle qualification")
	}
	seed, cases := retiredPipeline(t)
	warehouse, _, store, a, _ := queueFixture(t)
	ctx := context.Background()
	byCollection := map[string][]lakerecords.Write{}
	for _, r := range seed.Records {
		c := jsonprofile.Collection{TenantID: seed.Tenant, CollectionID: r.Collection}
		byCollection[r.Collection] = append(byCollection[r.Collection], newQueueWrite(t, a, c, r.ID, r.Raw))
	}
	for name, writes := range byCollection {
		if err := store.EnsureCollection(ctx, jsonprofile.Collection{TenantID: seed.Tenant, CollectionID: name}); err != nil {
			t.Fatal(err)
		}
		publishQueue(t, a, writes...)
	}
	field := func(path, typ string) lakerecords.QueryField {
		return lakerecords.QueryField{Path: []string{path}, Type: typ}
	}
	cat := lakerecords.QueryCatalog{Tenant: seed.Tenant, Collections: map[string]lakerecords.QueryCollection{
		"intune_devices": {Fields: map[string]lakerecords.QueryField{"deviceName": field("deviceName", "string"), "userId": field("userId", "string"), "account": field("account", "string"), "name": {Array: []string{"detectedApps"}, Path: []string{"displayName"}, Type: "string"}, "version": {Array: []string{"detectedApps"}, Path: []string{"version"}, Type: "string"}}},
		"entra_users":    {Fields: map[string]lakerecords.QueryField{"id": field("id", "string"), "account": field("account", "string")}},
		"orders":         {Fields: map[string]lakerecords.QueryField{"customerId": field("customerId", "string"), "status": field("status", "string"), "amountCents": field("amountCents", "integer")}},
		"customers":      {Fields: map[string]lakerecords.QueryField{"id": field("id", "string")}},
	}, Relations: map[string]lakerecords.QueryRelation{
		"owner":     {Left: "intune_devices", Right: "entra_users", Pairs: []lakerecords.QueryPair{{Left: "userId", Right: "id"}, {Left: "account", Right: "account"}}},
		"purchaser": {Left: "orders", Right: "customers", Pairs: []lakerecords.QueryPair{{Left: "customerId", Right: "id"}}},
	}}
	eq := func(f, v string) lakerecords.QueryPredicate {
		b, _ := json.Marshal(v)
		return lakerecords.QueryPredicate{Side: "left", Field: f, Op: "eq", Value: b}
	}
	apps := []lakerecords.QueryPredicate{eq("name", "Notepad++"), eq("version", "8.6")}
	paid := []lakerecords.QueryPredicate{eq("status", "paid")}
	plans := map[string]lakerecords.QueryPlan{
		"it-count-including-orphan":  {Collection: "intune_devices", Output: "left", Mode: "count", Predicates: apps},
		"it-related-users":           {Relation: "owner", Output: "right", Mode: "records", Predicates: apps},
		"it-raw-device":              {Collection: "intune_devices", Output: "left", Mode: "records", Predicates: []lakerecords.QueryPredicate{eq("deviceName", "Ramsey-Laptop")}},
		"commerce-count":             {Collection: "orders", Output: "left", Mode: "count", Predicates: paid},
		"commerce-sum":               {Collection: "orders", Output: "left", Mode: "sum", SumField: "amountCents", Predicates: paid},
		"commerce-related-customers": {Relation: "purchaser", Output: "right", Mode: "records", Predicates: paid},
	}
	r := lakeQueryReader(t, a, warehouse)
	cut, err := r.Capture(ctx, seed.Tenant, []string{"intune_devices", "entra_users", "orders", "customers"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if c.Abstain {
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			out, e := r.Execute(ctx, cut, cat, plans[c.Name], lakerecords.QueryLimits{Rows: 20, Bytes: 16384})
			if e != nil || !out.Complete {
				t.Fatal(out, e)
			}
			if c.Mode == "records" {
				var ids []string
				for _, record := range out.Records {
					ids = append(ids, record.ID)
					found := false
					for _, original := range seed.Records {
						if original.ID == record.ID && original.Raw == record.Raw {
							found = true
						}
					}
					if !found {
						t.Fatal("raw bytes not preserved", record.ID)
					}
				}
				sort.Strings(ids)
				if !reflect.DeepEqual(ids, c.IDs) {
					t.Fatal(ids, c.IDs)
				}
			} else if out.Count != c.Count || c.Mode == "sum" && (out.Sum == nil || *out.Sum != c.Sum) {
				t.Fatal(out, c)
			}
		})
	}
	t.Logf("RETIRED_ORACLES_RESULT warehouse=%s exact_cases=6 original_records=10", warehouse)
}
