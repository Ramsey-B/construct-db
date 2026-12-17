package collectionhost

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const testToken = "local-test-token-not-a-secret-2026"

func TestPlannerConfigurationIsOptIn(t *testing.T) {
	if envConfig(t, nil).Planner != nil {
		t.Fatal("provider enabled implicitly")
	}
	if envConfig(t, map[string]string{"PLANNER_PROVIDER": "llama_cpp", "PLANNER_MODEL": "local-fixture"}).Planner == nil {
		t.Fatal("configured provider missing")
	}
}

func TestEmbeddingConfigurationIsOptInAndBudgeted(t *testing.T) {
	if c := envConfig(t, nil); c.Embeddings != nil || c.EmbeddingBudget.DailyRequests != 0 {
		t.Fatal("embeddings enabled implicitly")
	}
	values := map[string]string{
		"EMBEDDING_PROVIDER": "openai_compatible", "EMBEDDING_MODEL": "fixture",
		"EMBEDDING_BASE_URL":            "http://127.0.0.1:9999/v1",
		"EMBEDDING_DAILY_REQUEST_LIMIT": "7", "EMBEDDING_DAILY_PROMPT_TOKEN_LIMIT": "1234",
		"EMBEDDING_GLOBAL_DAILY_REQUEST_LIMIT": "70", "EMBEDDING_GLOBAL_DAILY_PROMPT_TOKEN_LIMIT": "12340",
	}
	c := envConfig(t, values)
	if c.Embeddings == nil || c.EmbeddingBudget.DailyRequests != 7 || c.EmbeddingBudget.DailyPromptTokens != 1234 ||
		c.EmbeddingBudget.GlobalDailyRequests != 70 || c.EmbeddingBudget.GlobalDailyPromptTokens != 12340 {
		t.Fatal("embedding budget configuration", c.EmbeddingBudget)
	}
	for key, value := range map[string]string{
		"EMBEDDING_DAILY_REQUEST_LIMIT": "0", "EMBEDDING_DAILY_PROMPT_TOKEN_LIMIT": "invalid",
		"EMBEDDING_GLOBAL_DAILY_REQUEST_LIMIT": "6", "EMBEDDING_GLOBAL_DAILY_PROMPT_TOKEN_LIMIT": "1233",
	} {
		bad := map[string]string{}
		for k, v := range values {
			bad[k] = v
		}
		bad[key] = value
		if _, err := FromEnv(func(k string) string {
			base := map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}
			if bad[k] != "" {
				return bad[k]
			}
			return base[k]
		}); err == nil {
			t.Fatal("invalid embedding budget accepted", key)
		}
	}
}

func TestScalarProjectionConfiguration(t *testing.T) {
	if envConfig(t, nil).ScalarProjections != 16 {
		t.Fatal("host must enable bounded write-time scalar evidence")
	}
	for _, value := range []string{"0", "1", "16"} {
		c := envConfig(t, map[string]string{"COLLECTION_SCALAR_PROJECTIONS": value})
		if value == "0" && c.ScalarProjections != 0 {
			t.Fatal("explicit inference opt-out ignored")
		}
	}
	for _, value := range []string{"-1", "17", "invalid"} {
		_, err := FromEnv(func(key string) string {
			if key == "COLLECTION_SCALAR_PROJECTIONS" {
				return value
			}
			return ""
		})
		if err == nil || err.Error() != "invalid COLLECTION_SCALAR_PROJECTIONS" {
			t.Fatalf("invalid limit %q: %v", value, err)
		}
	}
}

func TestSubtreeProjectionConfiguration(t *testing.T) {
	if envConfig(t, nil).SubtreeProjections {
		t.Fatal("experimental format enabled implicitly")
	}
	if !envConfig(t, map[string]string{"COLLECTION_SUBTREE_PROJECTIONS": "1"}).SubtreeProjections {
		t.Fatal("opt-in ignored")
	}
	for _, value := range []string{"-1", "2", "true"} {
		_, err := FromEnv(func(key string) string {
			if key == "COLLECTION_SUBTREE_PROJECTIONS" {
				return value
			}
			return ""
		})
		if err == nil || err.Error() != "invalid COLLECTION_SUBTREE_PROJECTIONS" {
			t.Fatal(value, err)
		}
	}
}

func envConfig(t *testing.T, extra map[string]string) Config {
	t.Helper()
	v := map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}
	for k, s := range extra {
		v[k] = s
	}
	c, err := FromEnv(func(k string) string { return v[k] })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestTenantResolverAcceptsBoundedAdditionalBearerTokens(t *testing.T) {
	extra := "additional-local-token-not-secret-2026"
	c := envConfig(t, map[string]string{"COLLECTION_API_BEARER_TOKENS_JSON": `["` + extra + `"]`})
	request := httptest.NewRequest(http.MethodGet, "/v2/collections", nil)
	request.Header.Set("Authorization", "Bearer "+extra)
	if tenant, err := c.TenantResolver(request); err != nil || tenant != "local" {
		t.Fatalf("additional token did not resolve fixed tenant: %q %v", tenant, err)
	}
	request.Header.Set("Authorization", "Bearer wrong-additional-token-2026")
	if _, err := c.TenantResolver(request); err == nil {
		t.Fatal("wrong additional token was accepted")
	}
	for _, raw := range []string{`["short"]`, `["` + testToken + `"]`, `["` + extra + `","` + extra + `"]`, `{}`} {
		_, err := FromEnv(func(key string) string {
			values := map[string]string{
				"COLLECTION_API_TOKEN": testToken, "COLLECTION_API_BEARER_TOKENS_JSON": raw,
				"LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local",
			}
			return values[key]
		})
		if err == nil {
			t.Fatalf("invalid additional tokens accepted: %s", raw)
		}
	}
}

func TestAWSObjectStorageUsesRoleCredentialsOnly(t *testing.T) {
	base := map[string]string{
		"COLLECTION_API_TOKEN": testToken,
		"LAKE_CONTROL_DSN":     "local-db",
		"LAKE_S3_FLAVOR":       "aws",
		"LAKE_S3_REGION":       "us-west-2",
		"LAKE_S3_ENDPOINT":     "https://s3.us-west-2.amazonaws.com",
	}
	load := func(overrides map[string]string) (Config, error) {
		values := map[string]string{}
		for key, value := range base {
			values[key] = value
		}
		for key, value := range overrides {
			values[key] = value
		}
		return FromEnv(func(key string) string { return values[key] })
	}
	c, err := load(nil)
	if err != nil || c.S3Flavor != "aws" || c.AccessKey != "" || c.SecretKey != "" {
		t.Fatal("AWS role configuration rejected", c.S3Flavor, err)
	}
	for name, overrides := range map[string]map[string]string{
		"custom_endpoint": {"LAKE_S3_ENDPOINT": "https://objects.example.test"},
		"static_key":      {"LAKE_S3_ACCESS_KEY": "key", "LAKE_S3_SECRET_KEY": "secret"},
		"unknown_flavor":  {"LAKE_S3_FLAVOR": "other"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := load(overrides); err == nil {
				t.Fatal("unsafe AWS object configuration accepted")
			}
		})
	}
}

func TestConfigAndScopedGrants(t *testing.T) {
	for _, value := range []string{"1", "2"} {
		_, err := FromEnv(func(key string) string {
			if key == "COLLECTION_API_CONCURRENCY" {
				return value
			}
			return ""
		})
		if err == nil || err.Error() != "invalid COLLECTION_API_CONCURRENCY" {
			t.Fatal("reserved lanes require three total slots", value, err)
		}
	}
	f := strings.Repeat("a", 64)
	c := envConfig(t, map[string]string{"COLLECTION_API_EXAMPLE_GRANTS": `[{"collection":"devices","field_id":"` + f + `","audience":"caller"}]`})
	r := httptest.NewRequest("POST", "/", nil)
	r.Header.Set("Authorization", "Bearer "+testToken)
	if tenant, err := c.TenantResolver(r); err != nil || tenant != "local" {
		t.Fatal(tenant, err)
	}
	scope := jsonprofile.Collection{TenantID: "local", CollectionID: "devices"}
	if err := c.AuthorizeExamples(r, scope, f, "caller"); err != nil {
		t.Fatal(err)
	}
	for _, audience := range []string{"model", ""} {
		if c.AuthorizeExamples(r, scope, f, audience) == nil {
			t.Fatal("audience escaped grant")
		}
	}
	if c.AuthorizeExamples(r, scope, strings.Repeat("b", 64), "caller") == nil {
		t.Fatal("field escaped grant")
	}
	scope.TenantID = "other"
	if c.AuthorizeExamples(r, scope, f, "caller") == nil {
		t.Fatal("tenant escaped grant")
	}
	r.Header.Add("Authorization", "Bearer "+testToken)
	if _, e := c.TenantResolver(r); e == nil {
		t.Fatal("duplicate authorization accepted")
	}
	for k, v := range map[string]string{"COLLECTION_API_TOKEN": "short", "COLLECTION_API_POLL": "0s", "COLLECTION_API_CONCURRENCY": "999", "COLLECTION_API_CONNECTIONS": "1", "LAKE_CATALOG_URL": "http://user:pass@host", "LAKE_WAREHOUSE": "../bad", "COLLECTION_API_EXAMPLE_GRANTS": "[] {}"} {
		t.Run(k, func(t *testing.T) {
			_, e := FromEnv(func(key string) string {
				if key == k {
					return v
				}
				switch key {
				case "COLLECTION_API_TOKEN":
					return testToken
				case "LAKE_CONTROL_DSN", "LAKE_S3_ACCESS_KEY", "LAKE_S3_SECRET_KEY":
					return "local"
				}
				return ""
			})
			if e == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
}

func TestLocalOperatorMeaningPermissions(t *testing.T) {
	c := envConfig(t, nil)
	r := httptest.NewRequest("POST", "/", nil)
	for _, action := range []string{"description.write", "relationship.write", "relationship.approve", "relationship.revoke", "collection.tags.write"} {
		if _, err := c.AuthorizeMeaning(r, action); err == nil {
			t.Fatal("unauthenticated mutation", action)
		}
	}
	r.Header.Set("Authorization", "Bearer "+testToken)
	for _, action := range []string{"description.write", "relationship.write", "relationship.approve", "relationship.revoke", "collection.tags.write"} {
		if actor, err := c.AuthorizeMeaning(r, action); err != nil || actor != "local-operator" {
			t.Fatal(actor, err)
		}
	}
	if _, err := c.AuthorizeMeaning(r, "relationship.execute_sql"); err == nil {
		t.Fatal("unknown action granted")
	}
}

func TestLocalInitializationIsIdempotentAndDoesNotOverwrite(t *testing.T) {
	creates := 0
	profile := `{"type":"s3","bucket":"lake-preflight","endpoint":"http://minio:9000/","region":"us-east-1","key-prefix":"collections_local"}`
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "bootstrap"):
			w.WriteHeader(409)
		case r.Method == "GET":
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"warehouses":[{"name":"collections_local","storage-profile":` + profile + `}]}`))
		default:
			creates++
			w.WriteHeader(201)
		}
	}))
	defer s.Close()
	c := envConfig(t, map[string]string{"LAKE_CATALOG_URL": s.URL})
	for i := 0; i < 2; i++ {
		if e := c.InitLocal(context.Background()); e != nil {
			t.Fatal(e)
		}
	}
	c.Bucket = "wrong"
	if c.InitLocal(context.Background()) == nil {
		t.Fatal("mismatched profile accepted")
	}
	if creates != 0 {
		t.Fatal("overwrote existing warehouse")
	}
}

func TestServeAdmissionAndGracefulShutdown(t *testing.T) {
	c := envConfig(t, nil)
	c.Concurrent = 1
	c.Connections = 8
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Serve(ctx, l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-release; w.WriteHeader(204) }), func(ctx context.Context) error { <-ctx.Done(); close(stopped); return ctx.Err() })
	}()
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	call := func(path, auth string) int {
		r, _ := http.NewRequest("GET", "http://"+l.Addr().String()+path, nil)
		r.Header.Set("Authorization", auth)
		resp, err := client.Do(r)
		if err != nil {
			t.Error(err)
			return 0
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	if code := call("/readyz", ""); code != 204 {
		t.Fatal(code)
	}
	if code := call("/v2/nope", ""); code != 401 {
		t.Fatal(code)
	}
	requestDone := make(chan int, 1)
	go func() { requestDone <- call("/v2/anything", "Bearer "+testToken) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("request never admitted")
	}
	if code := call("/v2/another", "Bearer "+testToken); code != 429 {
		t.Fatal(code)
	}
	cancel()
	select {
	case <-stopped:
		t.Fatal("workers stopped before requests drained")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if code := <-requestDone; code != 204 {
		t.Fatal(code)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("shutdown stuck")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("worker still live")
	}
}

func TestUnexpectedWorkerExitStopsServer(t *testing.T) {
	c := envConfig(t, nil)
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	err := c.Serve(context.Background(), l, http.NotFoundHandler(), func(context.Context) error { return errors.New("sensitive driver detail") })
	if err == nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("missing or unsafe error", err)
	}
}
