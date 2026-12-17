package collectionhost

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBackgroundWorkerConfiguration(t *testing.T) {
	if envConfig(t, nil).DisableBackgroundWorkers {
		t.Fatal("default changed")
	}
	if envConfig(t, map[string]string{"COLLECTION_BACKGROUND_WORKERS": "all"}).DisableBackgroundWorkers {
		t.Fatal("all disabled")
	}
	if !envConfig(t, map[string]string{"COLLECTION_BACKGROUND_WORKERS": "none"}).DisableBackgroundWorkers {
		t.Fatal("API-only ignored")
	}
	for _, value := range []string{"false", "0", "schema", "ALL", "all,none"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_BACKGROUND_WORKERS" {
				return value
			}
			return ""
		}); err == nil {
			t.Fatal("invalid mode", value)
		}
	}
}

func TestRelationshipWorkerConfiguration(t *testing.T) {
	c := envConfig(t, nil)
	if got := c.RelationshipWorkers; got != 2 {
		t.Fatal("default relationship workers", got)
	}
	if c.RelationshipStepTimeout != time.Minute {
		t.Fatal("default relationship step timeout", c.RelationshipStepTimeout)
	}
	if got := envConfig(t, map[string]string{"COLLECTION_RELATIONSHIP_WORKERS": "7"}).RelationshipWorkers; got != 7 {
		t.Fatal("configured relationship workers", got)
	}
	if got := envConfig(t, map[string]string{"COLLECTION_RELATIONSHIP_WORKERS": "0"}).RelationshipWorkers; got != 0 {
		t.Fatal("disabled relationship workers", got)
	}
	if got := envConfig(t, map[string]string{"COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS": "90"}).RelationshipStepTimeout; got != 90*time.Second {
		t.Fatal("configured relationship step timeout", got)
	}
	for _, value := range []string{"-1", "17", "many"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_RELATIONSHIP_WORKERS" {
				return value
			}
			return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
		}); err == nil {
			t.Fatal("invalid relationship worker count", value)
		}
	}
	for _, value := range []string{"29", "301", "slow"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS" {
				return value
			}
			return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
		}); err == nil {
			t.Fatal("invalid relationship step timeout", value)
		}
	}
}

func TestSchemaStepTimeoutConfiguration(t *testing.T) {
	if got := envConfig(t, nil).SchemaStepTimeout; got != 45*time.Second {
		t.Fatal("default schema step timeout", got)
	}
	if got := envConfig(t, map[string]string{"COLLECTION_SCHEMA_STEP_TIMEOUT_SECONDS": "300"}).SchemaStepTimeout; got != 5*time.Minute {
		t.Fatal("configured schema step timeout", got)
	}
	for _, value := range []string{"29", "601", "slow"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_SCHEMA_STEP_TIMEOUT_SECONDS" {
				return value
			}
			return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
		}); err == nil {
			t.Fatal("invalid schema step timeout", value)
		}
	}
}

func TestDuckDBHTTPDiagnosticConfiguration(t *testing.T) {
	if got := envConfig(t, nil).DuckDBHTTPLogDir; got != "" {
		t.Fatal("HTTP diagnostics enabled by default", got)
	}
	if got := envConfig(t, map[string]string{"COLLECTION_DUCKDB_HTTP_LOG_DIR": "/tmp/constructdb-http"}).DuckDBHTTPLogDir; got != "/tmp/constructdb-http" {
		t.Fatal("HTTP diagnostic directory ignored", got)
	}
	for _, value := range []string{"relative", "./logs"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_DUCKDB_HTTP_LOG_DIR" {
				return value
			}
			return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
		}); err == nil {
			t.Fatal("invalid HTTP diagnostic directory", value)
		}
	}
}

func TestMembershipProjectionTempConfiguration(t *testing.T) {
	defaults := envConfig(t, nil)
	if defaults.MembershipProjectionTempDir != "/var/lib/collection-runtime/membership" ||
		defaults.MembershipProjectionThreads != 2 || defaults.MembershipProjectionStepTimeout != 2*time.Hour {
		t.Fatal("unexpected membership projection defaults", defaults.MembershipProjectionTempDir,
			defaults.MembershipProjectionThreads, defaults.MembershipProjectionStepTimeout)
	}
	configured := envConfig(t, map[string]string{"COLLECTION_MEMBERSHIP_TEMP_DIR": "/tmp/membership",
		"COLLECTION_MEMBERSHIP_THREADS": "7", "COLLECTION_MEMBERSHIP_STEP_TIMEOUT_SECONDS": "14400"})
	if configured.MembershipProjectionTempDir != "/tmp/membership" || configured.MembershipProjectionThreads != 7 ||
		configured.MembershipProjectionStepTimeout != 4*time.Hour {
		t.Fatal("membership projection configuration ignored", configured.MembershipProjectionTempDir,
			configured.MembershipProjectionThreads, configured.MembershipProjectionStepTimeout)
	}
	for _, value := range []string{"relative", "./membership"} {
		if _, err := FromEnv(func(k string) string {
			if k == "COLLECTION_MEMBERSHIP_TEMP_DIR" {
				return value
			}
			return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
		}); err == nil {
			t.Fatal("invalid membership projection temp directory", value)
		}
	}
	for key, values := range map[string][]string{
		"COLLECTION_MEMBERSHIP_THREADS":              {"0", "9", "many"},
		"COLLECTION_MEMBERSHIP_STEP_TIMEOUT_SECONDS": {"59", "21601", "many"},
	} {
		for _, value := range values {
			if _, err := FromEnv(func(k string) string {
				if k == key {
					return value
				}
				return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
			}); err == nil {
				t.Fatalf("invalid %s=%q accepted", key, value)
			}
		}
	}
}

func TestFieldValueWorkerConfiguration(t *testing.T) {
	c := envConfig(t, nil)
	if c.FieldValueWorkers != 1 || c.FieldValueBuckets != 16 || c.FieldValueShards != 16 || c.FieldValueTable != "occurrences_v2" || c.FieldValueRetainValues || c.FieldValueStepTimeout != 10*time.Minute {
		t.Fatalf("unexpected defaults workers=%d buckets=%d shards=%d retain=%t", c.FieldValueWorkers, c.FieldValueBuckets, c.FieldValueShards, c.FieldValueRetainValues)
	}
	c = envConfig(t, map[string]string{
		"COLLECTION_FIELD_VALUE_WORKERS":              "4",
		"COLLECTION_FIELD_VALUE_TABLE":                "occurrences_v3",
		"COLLECTION_FIELD_VALUE_BUCKETS":              "32",
		"COLLECTION_FIELD_VALUE_SHARDS":               "8",
		"COLLECTION_FIELD_VALUE_RETAIN_VALUES":        "1",
		"COLLECTION_FIELD_VALUE_STEP_TIMEOUT_SECONDS": "900",
	})
	if c.FieldValueWorkers != 4 || c.FieldValueBuckets != 32 || c.FieldValueShards != 8 || c.FieldValueTable != "occurrences_v3" || !c.FieldValueRetainValues || c.FieldValueStepTimeout != 15*time.Minute {
		t.Fatalf("configured field values ignored: %+v", c)
	}
	if got := envConfig(t, map[string]string{"COLLECTION_FIELD_VALUE_WORKERS": "0"}).FieldValueWorkers; got != 0 {
		t.Fatal("disabled field-value workers", got)
	}
	for key, values := range map[string][]string{
		"COLLECTION_FIELD_VALUE_TABLE":                {"Occurrences", "3bad", "bad-name"},
		"COLLECTION_FIELD_VALUE_WORKERS":              {"-1", "17", "many"},
		"COLLECTION_FIELD_VALUE_BUCKETS":              {"0", "1025", "many"},
		"COLLECTION_FIELD_VALUE_SHARDS":               {"0", "1025", "many"},
		"COLLECTION_FIELD_VALUE_RETAIN_VALUES":        {"false", "2", "yes"},
		"COLLECTION_FIELD_VALUE_STEP_TIMEOUT_SECONDS": {"59", "1801", "many"},
	} {
		for _, value := range values {
			if _, err := FromEnv(func(k string) string {
				if k == key {
					return value
				}
				return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
			}); err == nil {
				t.Fatalf("invalid %s=%q accepted", key, value)
			}
		}
	}
}

func TestBackgroundWorkerLifecycle(t *testing.T) {
	c := envConfig(t, map[string]string{"COLLECTION_BACKGROUND_WORKERS": "none"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	called := make(chan struct{}, 1)
	go func() { done <- c.RunBackground(ctx, func(context.Context) error { called <- struct{}{}; return nil }) }()
	select {
	case err := <-done:
		t.Fatal("disabled worker exited before shutdown", err)
	case <-called:
		t.Fatal("disabled worker constructed dependencies")
	case <-time.After(10 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("disabled worker did not drain")
	}
	select {
	case <-called:
		t.Fatal("disabled worker ran")
	default:
	}
	want := errors.New("worker failed")
	c.DisableBackgroundWorkers = false
	if err := c.RunBackground(context.Background(), func(context.Context) error { return want }); !errors.Is(err, want) {
		t.Fatal("worker error hidden", err)
	}
	if err := c.RunBackground(context.Background(), nil); err == nil {
		t.Fatal("nil enabled worker")
	}
}
