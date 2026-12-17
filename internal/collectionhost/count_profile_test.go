package collectionhost

import "testing"

func TestCountSummaryProfiles(t *testing.T) {
	for _, mode := range []string{"", "duckdb"} {
		c := envConfig(t, map[string]string{"COLLECTION_COUNT_SUMMARY_WORKER": mode})
		if c.ExternalCountSummary || c.TrinoCountSummary {
			t.Fatal("lightweight profile changed")
		}
	}
	if !envConfig(t, map[string]string{"COLLECTION_COUNT_SUMMARY_WORKER": "external"}).ExternalCountSummary {
		t.Fatal("external worker selection ignored")
	}
	c := envConfig(t, map[string]string{"COLLECTION_COUNT_SUMMARY_WORKER": "trino", "COLLECTION_TRINO_ENDPOINT": "http://trino:8080"})
	if !c.TrinoCountSummary || !c.ExternalCountSummary || c.TrinoControlCatalog != "control" {
		t.Fatal("Trino profile failed")
	}
	for _, overrides := range []map[string]string{
		{"COLLECTION_COUNT_SUMMARY_WORKER": "legacy"},
		{"COLLECTION_COUNT_SUMMARY_WORKER": "typo"},
		{"COLLECTION_COUNT_SUMMARY_WORKER": "trino"},
		{"COLLECTION_COUNT_SUMMARY_WORKER": "trino", "COLLECTION_TRINO_ENDPOINT": "http://trino:8080", "COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS": "true"},
	} {
		if _, err := FromEnv(func(k string) string { return overrides[k] }); err == nil {
			t.Fatal("invalid or retired profile accepted", overrides)
		}
	}
}
