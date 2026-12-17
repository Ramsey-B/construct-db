package ingest

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProxyInjectsTheSecretAndRefusesOtherDestinations(t *testing.T) {
	secret := []byte("simulator-secret-value")
	var saw string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		saw = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	resp, err := proxy.Client().Get(server.URL + "/v1.0/users")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if saw != "Bearer "+string(secret) {
		t.Fatal("secret was not injected")
	}
	if _, err = proxy.Client().Get("http://169.254.169.254/latest/meta-data"); err == nil || strings.Contains(err.Error(), string(secret)) {
		t.Fatal("metadata request", err)
	}
	if _, err = NewProxy("http://169.254.169.254", secret, true); err == nil {
		t.Fatal("metadata destination accepted")
	}

	blocked, err := NewProxy("http://10.1.2.3", secret, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = blocked.Client().Get("http://10.1.2.3/latest"); err == nil {
		t.Fatal("private destination accepted")
	}

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("followed a redirect")
	}))
	defer other.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusFound)
	}))
	defer redirect.Close()
	local, err := NewProxy(redirect.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = local.Client().Get(redirect.URL); err == nil {
		t.Fatal("redirect left the connection host")
	}
}

func TestProxyRejectsAMetadataAddressBehindTheName(t *testing.T) {
	proxy, err := NewProxy("http://example.test", []byte("simulator-secret-value"), true)
	if err != nil {
		t.Fatal(err)
	}
	proxy.resolve = func(context.Context, string) ([]net.IP, error) {
		return []net.IP{net.ParseIP("169.254.169.254")}, nil
	}
	proxy.base = roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("request was sent")
		return nil, nil
	})
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/latest/meta-data", nil)
	if _, err = (injecting{proxy: proxy, base: proxy.base}).RoundTrip(req); err == nil {
		t.Fatal("metadata address accepted")
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
