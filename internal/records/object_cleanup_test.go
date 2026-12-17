package records

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCleanupVersioningAndRedirectGuards(t *testing.T) {
	for _, tc := range []struct {
		body    string
		status  int
		allowed bool
	}{
		{`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`, 200, true},
		{`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`, 200, false},
		{`<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`, 200, false},
		{`<Unexpected/>`, 200, false}, {``, 403, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || r.URL.Path != "/bucket" || r.URL.RawQuery != "versioning=" || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=local-key/") {
				t.Error("unexpected unsigned or expanded request")
			}
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		c := objectClient{endpoint: server.URL, key: "local-key", secret: "local-secret", region: "us-east-1"}
		err := c.checkUnversioned(context.Background(), "s3://bucket/batches")
		server.Close()
		if (err == nil) != tc.allowed {
			t.Fatalf("versioning acceptance %v: %v", tc, err)
		}
	}
	redirectCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectCalls++
		w.Header().Set("Location", "/unexpected")
		w.WriteHeader(302)
	}))
	defer server.Close()
	s := &Store{objectClient: &objectClient{endpoint: server.URL, key: "key", secret: "secret", region: "us-east-1"}}
	if err := s.deleteOwnedObject(context.Background(), "s3://bucket/batches/"+strings.Repeat("a", 32)+".parquet"); err == nil || redirectCalls != 1 {
		t.Fatalf("redirect was followed or accepted: calls=%d err=%v", redirectCalls, err)
	}
	if _, err := s.objectClient.request(context.Background(), "GET", "s3://bucket/source.json", ""); err == nil {
		t.Fatal("cleanup adapter accepted general object reads")
	}
}
