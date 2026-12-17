package collectionhost

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestForegroundRecoveryWithoutBackground(t *testing.T) {
	c := Config{DisableBackgroundWorkers: true}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	want := errors.New("recovery stopped")
	worker := c.readProfileWorkers(func(context.Context) error { t.Error("optional discovery ran"); return nil }, func(context.Context) error { return want })
	if err := worker(ctx); !errors.Is(err, want) {
		t.Fatal("recovery suppressed or failure hidden", err)
	}
}

func TestForegroundQueryProfiles(t *testing.T) {
	for _, count := range []string{"duckdb", "external", "trino"} {
		for _, query := range []string{"", "duckdb", "trino"} {
			c := envConfig(t, map[string]string{"COLLECTION_COUNT_SUMMARY_WORKER": count, "COLLECTION_QUERY_EXECUTOR": query, "COLLECTION_TRINO_ENDPOINT": "http://trino:8080"})
			if c.TrinoQueries != (query == "trino") || c.TrinoCountSummary != (count == "trino") {
				t.Fatal("foreground and count profiles coupled", count, query)
			}
		}
	}
	for _, query := range []string{"trino", "typo", "external"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_QUERY_EXECUTOR" {
				return query
			}
			return ""
		}); err == nil {
			t.Fatal("invalid foreground profile accepted", query)
		}
	}
}
