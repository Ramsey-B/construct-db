package collectionhost

import (
	"strings"
	"testing"
)

func TestIdentityScopeConfiguration(t *testing.T) {
	raw := `[{"id":"people","members":[{"collection":"a","path":["fk"],"type":"string"},{"collection":"b","path":["id"],"type":"string"}]}]`
	c := envConfig(t, map[string]string{"COLLECTION_API_IDENTITY_SCOPES": raw})
	if len(c.IdentityScopes) != 1 || c.IdentityScopes[0].Tenant != "local" {
		t.Fatal(c.IdentityScopes)
	}
	array := strings.Replace(raw, `"path":["fk"]`, `"array_paths":[["Device","Users"]],"path":["id"]`, 1)
	ac := envConfig(t, map[string]string{"COLLECTION_API_IDENTITY_SCOPES": array})
	if len(ac.IdentityScopes[0].Members[0].ArrayPaths) != 1 || ac.IdentityScopes[0].Members[0].ArrayPaths[0][1] != "Users" {
		t.Fatal(ac.IdentityScopes)
	}
	for _, bad := range []string{strings.Replace(raw, `"id":"people"`, `"id":"people","id":"forged"`, 1), strings.Replace(raw, `"id":"people"`, `"id":"people","tenant":"other"`, 1), strings.Replace(raw, `"type":"string"`, `"type":"boolean"`, 1), raw + " {}", strings.Replace(raw, `"path":["fk"]`, `"path":null`, 1)} {
		_, e := FromEnv(func(k string) string {
			switch k {
			case "COLLECTION_API_IDENTITY_SCOPES":
				return bad
			case "COLLECTION_API_TOKEN":
				return testToken
			case "LAKE_CONTROL_DSN", "LAKE_S3_ACCESS_KEY", "LAKE_S3_SECRET_KEY":
				return "local"
			}
			return ""
		})
		if e == nil {
			t.Fatal("invalid host authority accepted", bad)
		}
	}
}
