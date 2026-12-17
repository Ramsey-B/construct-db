package uihost

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

const minimumTokenBytes = 24

type Config struct {
	Address             string
	DatabaseDSN         string
	ConstructDBURL      *url.URL
	Token               string
	TenantID            string
	UserID              string
	StaticDir           string
	BearerIdentities    []BearerIdentity
	UploadBucket        string
	UploadEndpoint      string
	UploadRegion        string
	UploadAccessKey     string
	UploadSecretKey     string
	AllowFileContext    bool
	AllowVision         bool
	ModelSupportsVision bool
}

type BearerIdentity struct {
	Token    string `json:"token"`
	TenantID string `json:"tenant_id"`
	UserID   string `json:"user_id"`
}

type Identity struct {
	TenantID string `json:"tenant_id"`
	UserID   string `json:"user_id"`
}

func FromEnv(get func(string) string) (Config, error) {
	value := func(key, fallback string) string {
		if v := strings.TrimSpace(get(key)); v != "" {
			return v
		}
		return fallback
	}
	c := Config{
		UploadBucket: get("UI_UPLOAD_BUCKET"), UploadEndpoint: get("UI_UPLOAD_ENDPOINT"), UploadRegion: value("UI_UPLOAD_REGION", "us-east-1"),
		UploadAccessKey: get("UI_UPLOAD_ACCESS_KEY"), UploadSecretKey: get("UI_UPLOAD_SECRET_KEY"),
		AllowFileContext: get("UI_ALLOW_FILE_CONTEXT") == "true", AllowVision: get("UI_ALLOW_VISION") == "true",
		ModelSupportsVision: get("UI_MODEL_SUPPORTS_VISION") == "true",
		Address:             value("UI_ADDR", ":8092"),
		DatabaseDSN:         strings.TrimSpace(get("UI_DATABASE_DSN")),
		Token:               get("UI_BEARER_TOKEN"),
		TenantID:            value("UI_TENANT_ID", "local"),
		UserID:              value("UI_USER_ID", "local-operator"),
		StaticDir:           value("UI_STATIC_DIR", "ui/dist"),
	}
	if c.DatabaseDSN == "" {
		return c, errors.New("UI_DATABASE_DSN is required")
	}
	if len(c.Token) < minimumTokenBytes || strings.TrimSpace(c.Token) != c.Token {
		return c, errors.New("UI_BEARER_TOKEN must contain at least 24 non-whitespace bytes")
	}
	if !validIdentity(c.TenantID) || !validIdentity(c.UserID) {
		return c, errors.New("UI_TENANT_ID and UI_USER_ID must be stable non-empty identifiers")
	}
	if raw := strings.TrimSpace(get("UI_BEARER_IDENTITIES_JSON")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &c.BearerIdentities); err != nil {
			return c, errors.New("UI_BEARER_IDENTITIES_JSON must be a JSON array of token identities")
		}
		seen := map[[32]byte]bool{sha256.Sum256([]byte(c.Token)): true}
		for index := range c.BearerIdentities {
			candidate := &c.BearerIdentities[index]
			if candidate.TenantID == "" {
				candidate.TenantID = c.TenantID
			}
			hash := sha256.Sum256([]byte(candidate.Token))
			if len(candidate.Token) < minimumTokenBytes || strings.TrimSpace(candidate.Token) != candidate.Token ||
				!validIdentity(candidate.TenantID) || !validIdentity(candidate.UserID) || seen[hash] {
				return c, errors.New("UI_BEARER_IDENTITIES_JSON contains an invalid or duplicate token identity")
			}
			seen[hash] = true
		}
	}
	rawAPI := value("CONSTRUCTDB_API_URL", "http://127.0.0.1:8091")
	u, err := url.Parse(rawAPI)
	if err != nil || u.Scheme == "" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return c, errors.New("CONSTRUCTDB_API_URL must be an absolute HTTP(S) origin without credentials, query or fragment")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return c, errors.New("CONSTRUCTDB_API_URL must use HTTP or HTTPS")
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	c.ConstructDBURL = u
	return c, nil
}

func validIdentity(v string) bool {
	if len(v) < 1 || len(v) > 128 || strings.TrimSpace(v) != v {
		return false
	}
	for _, r := range v {
		if r < 0x21 || r == 0x7f {
			return false
		}
	}
	return true
}

func (c Config) Identity(r *http.Request) (Identity, error) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return Identity{}, errors.New("unauthorized")
	}
	got := strings.TrimPrefix(values[0], "Bearer ")
	gotHash := sha256.Sum256([]byte(got))
	matched := 0
	identity := Identity{}
	candidates := make([]BearerIdentity, 0, len(c.BearerIdentities)+1)
	candidates = append(candidates, BearerIdentity{Token: c.Token, TenantID: c.TenantID, UserID: c.UserID})
	candidates = append(candidates, c.BearerIdentities...)
	for _, candidate := range candidates {
		wantHash := sha256.Sum256([]byte(candidate.Token))
		match := subtle.ConstantTimeCompare(gotHash[:], wantHash[:])
		matched += match
		if match == 1 {
			identity = Identity{TenantID: candidate.TenantID, UserID: candidate.UserID}
		}
	}
	if matched != 1 {
		return Identity{}, errors.New("unauthorized")
	}
	return identity, nil
}
