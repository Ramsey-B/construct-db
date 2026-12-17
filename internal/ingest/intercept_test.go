package ingest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestInterceptAddsTheBearerAndChecksTheUpstreamCertificate(t *testing.T) {
	secret := []byte("simulator-secret-value")
	var saw string
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		saw = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	pool := x509.NewCertPool()
	pool.AddCert(upstream.Certificate())
	intercept, err := NewIntercept(upstream.URL, secret, true, pool)
	if err != nil {
		t.Fatal(err)
	}
	defer intercept.Wipe()
	listener, err := intercept.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go http.Serve(listener, intercept)

	client := sandboxClient(t, listener.Addr().String(), intercept.AuthorityPEM())
	resp, err := client.Get(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || saw != "Bearer "+string(secret) {
		t.Fatalf("status %d auth %q", resp.StatusCode, saw)
	}

	denied, err := client.Get("https://example.test/latest")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(denied.Body)
	denied.Body.Close()
	if denied.StatusCode != http.StatusForbidden || strings.Contains(string(body), string(secret)) {
		t.Fatalf("denied %d %s", denied.StatusCode, body)
	}

	untrusted, err := NewIntercept(upstream.URL, secret, true, x509.NewCertPool())
	if err != nil {
		t.Fatal(err)
	}
	defer untrusted.Wipe()
	bad, err := untrusted.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	go http.Serve(bad, untrusted)
	rejected, err := sandboxClient(t, bad.Addr().String(), untrusted.AuthorityPEM()).Get(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	text, _ := io.ReadAll(rejected.Body)
	rejected.Body.Close()
	if rejected.StatusCode != http.StatusBadGateway || strings.Contains(string(text), string(secret)) {
		t.Fatalf("rejected %d %s", rejected.StatusCode, text)
	}
}

func TestInterceptPausesWhenTheUpstreamReportsNoRemaining(t *testing.T) {
	secret := []byte("simulator-secret-value")
	var hits int
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", "45")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	pool := x509.NewCertPool()
	pool.AddCert(upstream.Certificate())
	intercept, err := NewIntercept(upstream.URL, secret, true, pool)
	if err != nil {
		t.Fatal(err)
	}
	defer intercept.Wipe()
	intercept.SetPace(&memPace{})
	listener, err := intercept.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go http.Serve(listener, intercept)
	client := sandboxClient(t, listener.Addr().String(), intercept.AuthorityPEM())
	first, err := client.Get(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	first.Body.Close()
	second, err := client.Get(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(second.Body)
	second.Body.Close()
	if first.StatusCode != http.StatusNoContent || second.StatusCode != http.StatusTooManyRequests || hits != 1 || strings.Contains(string(body), string(secret)) {
		t.Fatalf("first %d second %d hits %d body %q", first.StatusCode, second.StatusCode, hits, body)
	}
}

func TestInterceptStopsAtTheSharedBudget(t *testing.T) {
	secret := []byte("simulator-secret-value")
	var hits int
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	pool := x509.NewCertPool()
	pool.AddCert(upstream.Certificate())
	intercept, err := NewIntercept(upstream.URL, secret, true, pool)
	if err != nil {
		t.Fatal(err)
	}
	defer intercept.Wipe()
	intercept.SetBudget(&memBudget{}, 1, time.Minute)
	listener, err := intercept.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go http.Serve(listener, intercept)
	client := sandboxClient(t, listener.Addr().String(), intercept.AuthorityPEM())
	first, err := client.Get(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	first.Body.Close()
	second, err := client.Get(upstream.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(second.Body)
	second.Body.Close()
	if first.StatusCode != http.StatusNoContent || second.StatusCode != http.StatusTooManyRequests || hits != 1 || strings.Contains(string(body), string(secret)) {
		t.Fatalf("first %d second %d hits %d body %q", first.StatusCode, second.StatusCode, hits, body)
	}
}

func sandboxClient(t *testing.T, addr string, ca []byte) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		t.Fatal("authority was not a certificate")
	}
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
		return tls.Dial("tcp", addr, &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12})
	}}}
}
