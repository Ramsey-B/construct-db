package uihost

import (
	"net/http/httptest"
	"testing"
)

func TestFromEnvAndIdentity(t *testing.T) {
	values := map[string]string{
		"UI_DATABASE_DSN":     "postgres://example/ui",
		"UI_BEARER_TOKEN":     "01234567890123456789012345678901",
		"UI_TENANT_ID":        "tenant-a",
		"UI_USER_ID":          "user-a",
		"CONSTRUCTDB_API_URL": "http://collections:8080",
	}
	config, err := FromEnv(func(key string) string { return values[key] })
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/ui/session", nil)
	request.Header.Set("Authorization", "Bearer "+values["UI_BEARER_TOKEN"])
	identity, err := config.Identity(request)
	if err != nil {
		t.Fatal(err)
	}
	if identity.TenantID != "tenant-a" || identity.UserID != "user-a" {
		t.Fatalf("unexpected identity: %#v", identity)
	}
}

func TestIdentityRejectsAmbiguousOrWrongCredentials(t *testing.T) {
	config := Config{Token: "01234567890123456789012345678901", TenantID: "tenant", UserID: "user"}
	for name, headers := range map[string][]string{
		"missing":   nil,
		"wrong":     {"Bearer 01234567890123456789012345678902"},
		"duplicate": {"Bearer 01234567890123456789012345678901", "Bearer 01234567890123456789012345678901"},
	} {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequest("GET", "/", nil)
			for _, value := range headers {
				request.Header.Add("Authorization", value)
			}
			if _, err := config.Identity(request); err == nil {
				t.Fatal("expected authorization failure")
			}
		})
	}
}

func TestIdentityUsesConfiguredBearerIdentityWithoutBodyClaims(t *testing.T) {
	values := map[string]string{
		"UI_DATABASE_DSN":           "postgres://example/ui",
		"UI_BEARER_TOKEN":           "01234567890123456789012345678901",
		"UI_TENANT_ID":              "tenant-a",
		"UI_USER_ID":                "owner-a",
		"UI_BEARER_IDENTITIES_JSON": `[{"token":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","tenant_id":"tenant-a","user_id":"viewer-b"}]`,
	}
	config, err := FromEnv(func(key string) string { return values[key] })
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/ui/session", nil)
	request.Header.Set("Authorization", "Bearer bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	identity, err := config.Identity(request)
	if err != nil {
		t.Fatal(err)
	}
	if identity.TenantID != "tenant-a" || identity.UserID != "viewer-b" {
		t.Fatalf("unexpected identity: %#v", identity)
	}
}

func TestFromEnvRejectsDuplicateBearerIdentity(t *testing.T) {
	values := map[string]string{
		"UI_DATABASE_DSN":           "postgres://example/ui",
		"UI_BEARER_TOKEN":           "01234567890123456789012345678901",
		"UI_BEARER_IDENTITIES_JSON": `[{"token":"01234567890123456789012345678901","tenant_id":"local","user_id":"other"}]`,
	}
	if _, err := FromEnv(func(key string) string { return values[key] }); err == nil {
		t.Fatal("expected duplicate token rejection")
	}
}

func TestFromEnvRejectsInvalidBoundaries(t *testing.T) {
	base := map[string]string{
		"UI_DATABASE_DSN": "postgres://example/ui",
		"UI_BEARER_TOKEN": "01234567890123456789012345678901",
	}
	for name, change := range map[string]map[string]string{
		"missing database": {"UI_DATABASE_DSN": ""},
		"short token":      {"UI_BEARER_TOKEN": "short"},
		"token whitespace": {"UI_BEARER_TOKEN": " 01234567890123456789012345678901"},
		"API credentials":  {"CONSTRUCTDB_API_URL": "http://user:pass@example.test"},
		"invalid tenant":   {"UI_TENANT_ID": "two words"},
	} {
		t.Run(name, func(t *testing.T) {
			values := make(map[string]string, len(base)+len(change))
			for key, value := range base {
				values[key] = value
			}
			for key, value := range change {
				values[key] = value
			}
			if _, err := FromEnv(func(key string) string { return values[key] }); err == nil {
				t.Fatal("expected validation failure")
			}
		})
	}
}
