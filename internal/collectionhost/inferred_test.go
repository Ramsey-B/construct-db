package collectionhost

import (
	"encoding/json"
	"jsonstorage/internal/schemacatalog"
	"testing"
)

func TestInferredPolicyConfiguration(t *testing.T) {
	defaultPolicy := envConfig(t, nil).InferredRelationships
	if defaultPolicy == nil || *defaultPolicy != schemacatalog.DefaultInferredPolicy() {
		t.Fatal("qualified policy not enabled by default")
	}
	if envConfig(t, map[string]string{"COLLECTION_INFERRED_RELATIONSHIP_POLICY": "disabled"}).InferredRelationships != nil {
		t.Fatal("explicit policy disable ignored")
	}
	p := schemacatalog.InferredPolicy{ID: "test-policy", Version: schemacatalog.InferredRelationshipVersion, Weights: [4]float64{0, 0.75, 0.25, 0}, MinimumScore: 0.4}
	b, _ := json.Marshal(p)
	c := envConfig(t, map[string]string{"COLLECTION_INFERRED_RELATIONSHIP_POLICY": string(b)})
	if c.InferredRelationships == nil || *c.InferredRelationships != p {
		t.Fatal("configuration lost policy")
	}
	p.Version = schemacatalog.FrequencyInferredRelationshipVersion
	b, _ = json.Marshal(p)
	c = envConfig(t, map[string]string{"COLLECTION_INFERRED_RELATIONSHIP_POLICY": string(b)})
	if c.InferredRelationships == nil || *c.InferredRelationships != p {
		t.Fatal("frequency version rejected")
	}
	p.Version = schemacatalog.DirectInferredRelationshipVersion
	b, _ = json.Marshal(p)
	c = envConfig(t, map[string]string{"COLLECTION_INFERRED_RELATIONSHIP_POLICY": string(b)})
	if c.InferredRelationships == nil || *c.InferredRelationships != p {
		t.Fatal("direct evidence version rejected")
	}
	p.Version = schemacatalog.ScopedDirectInferredRelationshipVersion
	b, _ = json.Marshal(p)
	c = envConfig(t, map[string]string{"COLLECTION_INFERRED_RELATIONSHIP_POLICY": string(b)})
	if c.InferredRelationships == nil || *c.InferredRelationships != p {
		t.Fatal("scoped direct evidence version rejected")
	}
	for _, raw := range []string{`{}`, `null`, string(b) + ` {}`, `{"id":"x","version":"weighted-association-v1","weights":[1,0,0],"minimum_score":0.5}`, `{"id":"x","version":"weighted-association-v1","weights":[1,0,0,0,99],"minimum_score":0.5}`, `{"id":"x","version":"weighted-association-v1","weights":[1,0,0,0],"minimum_score":0}`, `{"id":"x","version":"weighted-association-v1","weights":[1,0,0,0],"minimum_score":0.5,"approve_everything":true}`} {
		_, err := FromEnv(func(k string) string {
			if k == "COLLECTION_INFERRED_RELATIONSHIP_POLICY" {
				return raw
			}
			return map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local-db", "LAKE_S3_ACCESS_KEY": "local", "LAKE_S3_SECRET_KEY": "local"}[k]
		})
		if err == nil {
			t.Fatal("invalid policy accepted", raw)
		}
	}
}
