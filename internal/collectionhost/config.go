// Package collectionhost wires the opt-in local collection service. Semantic
// contracts remain in collectionapi/schemacatalog, not in this deployment adapter.
package collectionhost

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/embeddingwire"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/schemacatalog"
)

type Grant struct {
	Collection string `json:"collection"`
	Field      string `json:"field_id"`
	Audience   string `json:"audience"`
}
type Config struct {
	QueryAccessKey, QuerySecretKey, TrinoQueryUser                         string
	Address, Token, Tenant, ControlDSN, CatalogURL, Warehouse              string
	BearerTokens                                                           []string
	Bucket, S3Endpoint, Region, S3Flavor, AccessKey, SecretKey, Extensions string
	DuckDBHTTPLogDir                                                       string
	SparkPreparationURL, SparkPreparationToken                             string
	MembershipProjectionTempDir                                            string
	FieldValueTable                                                        string
	Concurrent, Connections, RelationshipWorkers, FieldValueWorkers        int
	FieldValueBuckets                                                      int
	FieldValueShards                                                       int
	MembershipProjectionThreads                                            int
	CountSummaryBucketCheckpoints                                          bool
	ExternalCountSummary                                                   bool
	TrinoCountSummary                                                      bool
	TrinoQueries                                                           bool
	TrinoEndpoint, TrinoControlCatalog                                     string
	FieldValueRetainValues                                                 bool
	ScalarProjections                                                      int
	BulkMemoryMiB                                                          int
	BulkTempMiB                                                            int
	SubtreeProjections                                                     bool
	DisableBackgroundWorkers                                               bool
	RequestedMaintenance                                                   bool
	AutomaticMaintenance                                                   bool
	MaintenanceBinary                                                      string
	QueryTraceLimit                                                        int
	Poll                                                                   time.Duration
	SchemaStepTimeout                                                      time.Duration
	RelationshipStepTimeout                                                time.Duration
	FieldValueStepTimeout                                                  time.Duration
	MembershipProjectionStepTimeout                                        time.Duration
	Grants                                                                 []Grant
	IdentityScopes                                                         []schemacatalog.IdentityScope
	InferredRelationships                                                  *schemacatalog.InferredPolicy
	Planner                                                                collectionapi.ModelProvider
	Embeddings                                                             metanav.EmbeddingProvider
	EmbeddingBudget                                                        metanav.WorkBudget
	Questions                                                              collectionapi.QuestionPolicy
}

var name = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

func FromEnv(get func(string) string) (Config, error) {
	value := func(k, d string) string {
		if v := get(k); v != "" {
			return v
		}
		return d
	}
	c := Config{Address: value("COLLECTION_API_ADDR", ":8080"), Token: get("COLLECTION_API_TOKEN"), Tenant: value("COLLECTION_API_TENANT", "local"), ControlDSN: get("LAKE_CONTROL_DSN"), CatalogURL: strings.TrimRight(value("LAKE_CATALOG_URL", "http://catalog:8181"), "/"), Warehouse: value("LAKE_WAREHOUSE", "collections_local"), Bucket: value("LAKE_BUCKET", "lake-preflight"), S3Endpoint: value("LAKE_S3_ENDPOINT", "http://minio:9000"), Region: value("LAKE_S3_REGION", "us-east-1"), S3Flavor: value("LAKE_S3_FLAVOR", "minio"), AccessKey: get("LAKE_S3_ACCESS_KEY"), SecretKey: get("LAKE_S3_SECRET_KEY"), Extensions: value("LAKE_EXTENSION_DIRECTORY", "/opt/duckdb/extensions"), FieldValueTable: value("COLLECTION_FIELD_VALUE_TABLE", "occurrences_v2"), DuckDBHTTPLogDir: get("COLLECTION_DUCKDB_HTTP_LOG_DIR"), MembershipProjectionTempDir: value("COLLECTION_MEMBERSHIP_TEMP_DIR", "/var/lib/collection-runtime/membership")}
	c.SparkPreparationURL, c.SparkPreparationToken = get("COLLECTION_SPARK_PREPARATION_URL"), get("COLLECTION_SPARK_PREPARATION_TOKEN")
	if (c.SparkPreparationURL == "") != (c.SparkPreparationToken == "") {
		return c, errors.New("Spark preparation requires both endpoint and token")
	}

	if !name.MatchString(c.FieldValueTable) {
		return c, errors.New("invalid COLLECTION_FIELD_VALUE_TABLE")
	}
	if c.DuckDBHTTPLogDir != "" && (!filepath.IsAbs(c.DuckDBHTTPLogDir) || strings.ContainsRune(c.DuckDBHTTPLogDir, 0)) {
		return c, errors.New("COLLECTION_DUCKDB_HTTP_LOG_DIR must be an absolute path")
	}
	if !filepath.IsAbs(c.MembershipProjectionTempDir) || strings.ContainsRune(c.MembershipProjectionTempDir, 0) {
		return c, errors.New("COLLECTION_MEMBERSHIP_TEMP_DIR must be an absolute path")
	}
	defaultPolicy := schemacatalog.DefaultInferredPolicy()
	c.InferredRelationships = &defaultPolicy
	var err error
	if raw := get("COLLECTION_INFERRED_RELATIONSHIP_POLICY"); raw == "disabled" {
		c.InferredRelationships = nil
	} else if raw != "" {
		if len(raw) > 4096 {
			return c, errors.New("inferred policy exceeds budget")
		}
		d := json.NewDecoder(strings.NewReader(raw))
		d.DisallowUnknownFields()
		var p schemacatalog.InferredPolicy
		var shape struct {
			Weights []json.RawMessage `json:"weights"`
		}
		if json.Unmarshal([]byte(raw), &shape) != nil || len(shape.Weights) != 4 || d.Decode(&p) != nil || d.Decode(new(any)) != io.EOF || p.Validate() != nil {
			return c, errors.New("invalid inferred relationship policy")
		}
		c.InferredRelationships = &p
	}
	switch value("COLLECTION_BACKGROUND_WORKERS", "all") {
	case "all":
	case "none":
		c.DisableBackgroundWorkers = true
	default:
		return c, errors.New("invalid COLLECTION_BACKGROUND_WORKERS: use all or none")
	}
	switch value("COLLECTION_MAINTENANCE_WORKER", "disabled") {
	case "disabled":
	case "requested":
		c.RequestedMaintenance = true
	case "automatic":
		c.RequestedMaintenance, c.AutomaticMaintenance = true, true
	default:
		return c, errors.New("invalid COLLECTION_MAINTENANCE_WORKER: use disabled, requested or automatic")
	}
	c.MaintenanceBinary = value("COLLECTION_MAINTENANCE_BINARY", "/usr/local/bin/lake-compact")
	if !filepath.IsAbs(c.MaintenanceBinary) || strings.ContainsRune(c.MaintenanceBinary, 0) {
		return c, errors.New("COLLECTION_MAINTENANCE_BINARY must be an absolute executable path")
	}
	for key, target := range map[string]*int{
		"COLLECTION_QUESTION_MAX_COLLECTIONS": &c.Questions.MaxCollections,
		"COLLECTION_QUESTION_DISCOVERY_CALLS": &c.Questions.DiscoveryCalls,
		"COLLECTION_QUESTION_DEFAULT_ROWS":    &c.Questions.DefaultRows,
		"COLLECTION_QUESTION_DEFAULT_BYTES":   &c.Questions.DefaultBytes,
		"COLLECTION_QUESTION_MAX_ROWS":        &c.Questions.MaxRows,
		"COLLECTION_QUESTION_MAX_BYTES":       &c.Questions.MaxBytes,
	} {
		if raw := get(key); raw != "" {
			*target, err = strconv.Atoi(raw)
			if err != nil || *target < 1 {
				return c, errors.New("invalid " + key)
			}
		}
	}
	c.Questions, err = c.Questions.Normalize()
	if err != nil {
		return c, err
	}
	c.Concurrent, err = strconv.Atoi(value("COLLECTION_API_CONCURRENCY", "8"))
	if err != nil || c.Concurrent < 3 || c.Concurrent > 64 {
		return c, errors.New("invalid COLLECTION_API_CONCURRENCY")
	}
	c.RelationshipWorkers, err = strconv.Atoi(value("COLLECTION_RELATIONSHIP_WORKERS", "2"))
	if err != nil || c.RelationshipWorkers < 0 || c.RelationshipWorkers > 16 {
		return c, errors.New("invalid COLLECTION_RELATIONSHIP_WORKERS")
	}
	schemaStepSeconds, parseErr := strconv.Atoi(value("COLLECTION_SCHEMA_STEP_TIMEOUT_SECONDS", "45"))
	if parseErr != nil || schemaStepSeconds < 30 || schemaStepSeconds > 600 {
		return c, errors.New("invalid COLLECTION_SCHEMA_STEP_TIMEOUT_SECONDS")
	}
	c.SchemaStepTimeout = time.Duration(schemaStepSeconds) * time.Second
	relationshipStepSeconds, parseErr := strconv.Atoi(value("COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS", "60"))
	if parseErr != nil || relationshipStepSeconds < 30 || relationshipStepSeconds > 300 {
		return c, errors.New("invalid COLLECTION_RELATIONSHIP_STEP_TIMEOUT_SECONDS")
	}
	c.RelationshipStepTimeout = time.Duration(relationshipStepSeconds) * time.Second
	c.FieldValueWorkers, err = strconv.Atoi(value("COLLECTION_FIELD_VALUE_WORKERS", "1"))
	if err != nil || c.FieldValueWorkers < 0 || c.FieldValueWorkers > 16 {
		return c, errors.New("invalid COLLECTION_FIELD_VALUE_WORKERS")
	}
	fieldValueStepSeconds, parseErr := strconv.Atoi(value("COLLECTION_FIELD_VALUE_STEP_TIMEOUT_SECONDS", "600"))
	if parseErr != nil || fieldValueStepSeconds < 60 || fieldValueStepSeconds > 1800 {
		return c, errors.New("invalid COLLECTION_FIELD_VALUE_STEP_TIMEOUT_SECONDS")
	}
	c.FieldValueStepTimeout = time.Duration(fieldValueStepSeconds) * time.Second
	c.CountSummaryBucketCheckpoints, err = strconv.ParseBool(value("COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS", "false"))
	if err != nil {
		return c, errors.New("invalid COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS")
	}
	switch value("COLLECTION_COUNT_SUMMARY_WORKER", "duckdb") {
	case "duckdb":
	case "external":
		c.ExternalCountSummary = true
	case "trino":
		c.ExternalCountSummary, c.TrinoCountSummary = true, true
		c.TrinoEndpoint = get("COLLECTION_TRINO_ENDPOINT")
		c.TrinoControlCatalog = value("COLLECTION_TRINO_CONTROL_CATALOG", "control")
		if c.TrinoEndpoint == "" || c.CountSummaryBucketCheckpoints {
			return c, errors.New("trino count worker requires COLLECTION_TRINO_ENDPOINT and does not use bucket checkpoints")
		}
	default:
		return c, errors.New("invalid COLLECTION_COUNT_SUMMARY_WORKER: use duckdb, trino or external; legacy is retired")
	}
	switch value("COLLECTION_QUERY_EXECUTOR", "duckdb") {
	case "duckdb":
	case "trino":
		c.TrinoQueries = true
		c.TrinoEndpoint = get("COLLECTION_TRINO_ENDPOINT")
		if c.TrinoEndpoint == "" {
			return c, errors.New("trino foreground queries require COLLECTION_TRINO_ENDPOINT")
		}
	default:
		return c, errors.New("invalid COLLECTION_QUERY_EXECUTOR: use duckdb or trino")
	}
	c.MembershipProjectionThreads, err = strconv.Atoi(value("COLLECTION_MEMBERSHIP_THREADS", "2"))
	if err != nil || c.MembershipProjectionThreads < 1 || c.MembershipProjectionThreads > 8 {
		return c, errors.New("invalid COLLECTION_MEMBERSHIP_THREADS")
	}
	membershipStepSeconds, parseErr := strconv.Atoi(value("COLLECTION_MEMBERSHIP_STEP_TIMEOUT_SECONDS", "7200"))
	if parseErr != nil || membershipStepSeconds < 60 || membershipStepSeconds > 21600 {
		return c, errors.New("invalid COLLECTION_MEMBERSHIP_STEP_TIMEOUT_SECONDS")
	}
	c.MembershipProjectionStepTimeout = time.Duration(membershipStepSeconds) * time.Second
	c.FieldValueBuckets, err = strconv.Atoi(value("COLLECTION_FIELD_VALUE_BUCKETS", "16"))
	if err != nil || c.FieldValueBuckets < 1 || c.FieldValueBuckets > 1024 {
		return c, errors.New("invalid COLLECTION_FIELD_VALUE_BUCKETS")
	}
	c.FieldValueShards, err = strconv.Atoi(value("COLLECTION_FIELD_VALUE_SHARDS", "16"))
	if err != nil || c.FieldValueShards < 1 || c.FieldValueShards > 1024 {
		return c, errors.New("invalid COLLECTION_FIELD_VALUE_SHARDS")
	}
	switch value("COLLECTION_FIELD_VALUE_RETAIN_VALUES", "0") {
	case "0":
	case "1":
		c.FieldValueRetainValues = true
	default:
		return c, errors.New("invalid COLLECTION_FIELD_VALUE_RETAIN_VALUES")
	}
	c.QueryTraceLimit, err = strconv.Atoi(value("COLLECTION_QUERY_TRACE_LIMIT", "0"))
	if err != nil || c.QueryTraceLimit < 0 || c.QueryTraceLimit > 1000 {
		return c, errors.New("invalid COLLECTION_QUERY_TRACE_LIMIT")
	}
	c.Connections, err = strconv.Atoi(value("COLLECTION_API_CONNECTIONS", "32"))
	if err != nil || c.Connections < c.Concurrent || c.Connections > 256 {
		return c, errors.New("invalid COLLECTION_API_CONNECTIONS")
	}
	c.ScalarProjections, err = strconv.Atoi(value("COLLECTION_SCALAR_PROJECTIONS", "16"))
	if err != nil || c.ScalarProjections < 0 || c.ScalarProjections > 16 {
		return c, errors.New("invalid COLLECTION_SCALAR_PROJECTIONS")
	}
	c.BulkMemoryMiB, err = strconv.Atoi(value("COLLECTION_BULK_MEMORY_MIB", "512"))
	if err != nil || c.BulkMemoryMiB < 256 || c.BulkMemoryMiB > 32768 {
		return c, errors.New("invalid COLLECTION_BULK_MEMORY_MIB")
	}
	c.BulkTempMiB, err = strconv.Atoi(value("COLLECTION_BULK_TEMP_MIB", "2048"))
	if err != nil || c.BulkTempMiB < 512 || c.BulkTempMiB > 262144 {
		return c, errors.New("invalid COLLECTION_BULK_TEMP_MIB")
	}
	switch value("COLLECTION_SUBTREE_PROJECTIONS", "0") {
	case "0":
	case "1":
		c.SubtreeProjections = true
	default:
		return c, errors.New("invalid COLLECTION_SUBTREE_PROJECTIONS")
	}
	c.Poll, err = time.ParseDuration(value("COLLECTION_API_POLL", "250ms"))
	if err != nil || c.Poll < 10*time.Millisecond || c.Poll > time.Minute {
		return c, errors.New("invalid COLLECTION_API_POLL")
	}
	if len(c.Token) < 24 || len(c.Token) > 256 || strings.ContainsAny(c.Token, " \t\n\r") {
		return c, errors.New("COLLECTION_API_TOKEN must be 24-256 non-whitespace bytes")
	}
	if raw := strings.TrimSpace(get("COLLECTION_API_BEARER_TOKENS_JSON")); raw != "" {
		if len(raw) > 32768 || json.Unmarshal([]byte(raw), &c.BearerTokens) != nil || len(c.BearerTokens) > 100 {
			return c, errors.New("COLLECTION_API_BEARER_TOKENS_JSON must be a JSON array of at most 100 tokens")
		}
		seen := map[[32]byte]bool{sha256.Sum256([]byte(c.Token)): true}
		for _, token := range c.BearerTokens {
			hash := sha256.Sum256([]byte(token))
			if len(token) < 24 || len(token) > 256 || strings.ContainsAny(token, " \t\n\r") || seen[hash] {
				return c, errors.New("COLLECTION_API_BEARER_TOKENS_JSON contains an invalid or duplicate token")
			}
			seen[hash] = true
		}
	}
	if (jsonprofile.Collection{TenantID: c.Tenant, CollectionID: "check"}).Validate() != nil || !name.MatchString(c.Warehouse) {
		return c, errors.New("invalid tenant or warehouse")
	}
	for _, s := range []string{c.CatalogURL, c.S3Endpoint} {
		u, e := url.Parse(s)
		if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return c, errors.New("catalog/S3 endpoint must be an HTTP(S) origin")
		}
	}
	if c.ControlDSN == "" || strings.ContainsRune(c.Extensions, 0) || (c.AccessKey == "") != (c.SecretKey == "") {
		return c, errors.New("control database, bucket credentials and extension directory required")
	}
	s3URL, _ := url.Parse(c.S3Endpoint)
	c.QueryAccessKey, c.QuerySecretKey = get("LAKE_QUERY_S3_ACCESS_KEY"), get("LAKE_QUERY_S3_SECRET_KEY")
	c.TrinoQueryUser = get("COLLECTION_TRINO_QUERY_USER")
	if (c.QueryAccessKey == "") != (c.QuerySecretKey == "") || c.QueryAccessKey != "" && (c.S3Flavor != "minio" || c.QueryAccessKey == c.AccessKey) {
		return c, errors.New("query bucket credentials require a separate complete MinIO reader identity")
	}
	if c.TrinoQueryUser != "" && (!name.MatchString(c.TrinoQueryUser) || len(c.TrinoQueryUser) > 64 || c.TrinoQueryUser == "qualification") {
		return c, errors.New("invalid separate Trino query identity")
	}
	switch c.S3Flavor {
	case "minio":
		if c.AccessKey == "" {
			return c, errors.New("minio object storage requires explicit bucket credentials")
		}
	case "aws":
		if c.AccessKey != "" || s3URL.Scheme != "https" || s3URL.Host != "s3."+c.Region+".amazonaws.com" || s3URL.Path != "" {
			return c, errors.New("aws object storage requires the canonical regional endpoint and role credentials")
		}
	default:
		return c, errors.New("invalid LAKE_S3_FLAVOR: use minio or aws")
	}
	if raw := get("COLLECTION_API_EXAMPLE_GRANTS"); raw != "" {
		if len(raw) > 16384 {
			return c, errors.New("example grants exceed budget")
		}
		d := json.NewDecoder(strings.NewReader(raw))
		d.DisallowUnknownFields()
		if d.Decode(&c.Grants) != nil || len(c.Grants) > 64 {
			return c, errors.New("invalid example grants")
		}
		if d.Decode(new(any)) != io.EOF {
			return c, errors.New("invalid trailing example grants")
		}
		for _, g := range c.Grants {
			if (jsonprofile.Collection{TenantID: c.Tenant, CollectionID: g.Collection}).Validate() != nil || len(g.Field) != 64 || strings.Trim(g.Field, "0123456789abcdef") != "" || (g.Audience != "caller" && g.Audience != "model") {
				return c, errors.New("invalid scoped example grant")
			}
		}
	}
	if raw := get("COLLECTION_API_IDENTITY_SCOPES"); raw != "" {
		if len(raw) > 65536 {
			return c, errors.New("identity scopes exceed budget")
		}
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "config", CollectionID: "scopes"}, Slice: "config", Snapshot: "config"}, jsonprofile.DefaultLimits())
		if p.Observe([]byte(raw)) != nil || !p.Summary().Complete {
			return c, errors.New("ambiguous identity scopes")
		}
		d := json.NewDecoder(strings.NewReader(raw))
		d.DisallowUnknownFields()
		if d.Decode(&c.IdentityScopes) != nil || d.Decode(new(any)) != io.EOF {
			return c, errors.New("invalid identity scopes")
		}
		for i := range c.IdentityScopes {
			if c.IdentityScopes[i].Tenant == "" {
				c.IdentityScopes[i].Tenant = c.Tenant
			}
			if c.IdentityScopes[i].Tenant != c.Tenant {
				return c, errors.New("identity scope tenant mismatch")
			}
		}
		if schemacatalog.ValidateIdentityScopes(c.IdentityScopes) != nil {
			return c, errors.New("invalid identity scopes")
		}
	}
	provider, err := modelwire.FromEnv(get)
	if err != nil {
		return c, err
	}
	if provider != nil {
		c.Planner = provider
	}
	embeddings, err := embeddingwire.FromEnv(get)
	if err != nil {
		return c, err
	}
	if embeddings != nil {
		c.Embeddings = embeddings
		requests, parseErr := strconv.ParseInt(value("EMBEDDING_DAILY_REQUEST_LIMIT", "100"), 10, 64)
		if parseErr != nil || requests < 1 || requests > 1000000 {
			return c, errors.New("invalid EMBEDDING_DAILY_REQUEST_LIMIT")
		}
		tokens, parseErr := strconv.ParseInt(value("EMBEDDING_DAILY_PROMPT_TOKEN_LIMIT", "1000000"), 10, 64)
		if parseErr != nil || tokens < 1 || tokens > 1000000000000 {
			return c, errors.New("invalid EMBEDDING_DAILY_PROMPT_TOKEN_LIMIT")
		}
		globalRequests, parseErr := strconv.ParseInt(value("EMBEDDING_GLOBAL_DAILY_REQUEST_LIMIT", "1000"), 10, 64)
		if parseErr != nil || globalRequests < requests || globalRequests > 1000000 {
			return c, errors.New("invalid EMBEDDING_GLOBAL_DAILY_REQUEST_LIMIT")
		}
		globalTokens, parseErr := strconv.ParseInt(value("EMBEDDING_GLOBAL_DAILY_PROMPT_TOKEN_LIMIT", "10000000"), 10, 64)
		if parseErr != nil || globalTokens < tokens || globalTokens > 1000000000000 {
			return c, errors.New("invalid EMBEDDING_GLOBAL_DAILY_PROMPT_TOKEN_LIMIT")
		}
		c.EmbeddingBudget = metanav.WorkBudget{
			DailyRequests: requests, DailyPromptTokens: tokens,
			GlobalDailyRequests: globalRequests, GlobalDailyPromptTokens: globalTokens,
		}
	}
	return c, nil
}

func (c Config) TenantResolver(r *http.Request) (string, error) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return "", errors.New("unauthorized")
	}
	got := sha256.Sum256([]byte(strings.TrimPrefix(values[0], "Bearer ")))
	primary := sha256.Sum256([]byte(c.Token))
	matched := subtle.ConstantTimeCompare(got[:], primary[:])
	for _, token := range c.BearerTokens {
		want := sha256.Sum256([]byte(token))
		matched += subtle.ConstantTimeCompare(got[:], want[:])
	}
	if matched != 1 {
		return "", errors.New("unauthorized")
	}
	return c.Tenant, nil
}

// The opt-in local token is an operator credential, never a model tool credential.
func (c Config) AuthorizeMeaning(r *http.Request, action string) (string, error) {
	if _, e := c.TenantResolver(r); e != nil {
		return "", e
	}
	switch action {
	case "description.write", "relationship.write", "relationship.approve", "relationship.revoke", "collection.tags.write":
		return "local-operator", nil
	}
	return "", errors.New("metadata action forbidden")
}

func (c Config) AuthorizeExamples(r *http.Request, scope jsonprofile.Collection, field, audience string) error {
	if tenant, e := c.TenantResolver(r); e != nil || scope.TenantID != tenant {
		return errors.New("denied")
	}
	for _, g := range c.Grants {
		if g.Collection == scope.CollectionID && g.Field == field && g.Audience == audience {
			return nil
		}
	}
	return errors.New("denied")
}
