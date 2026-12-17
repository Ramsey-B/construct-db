package ingest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"strconv"
	"time"
)

// Intercept terminates TLS for a sandboxed client and dials the real upstream
// with certificate verification. The sandbox trusts only this authority. The
// bearer token is added here and is not given to the sandbox.
type Intercept struct {
	proxy *Proxy
	roots *x509.CertPool
	cert  tls.Certificate
	caPEM []byte
}

// NewIntercept copies the secret and creates an authority the sandbox can trust.
func NewIntercept(baseURL string, secret []byte, allowPrivate bool, upstreamRoots *x509.CertPool) (*Intercept, error) {
	proxy, err := NewProxy(baseURL, secret, allowPrivate)
	if err != nil {
		return nil, err
	}
	cert, pemBytes, err := authority(proxy.host)
	if err != nil {
		proxy.Wipe()
		return nil, err
	}
	if upstreamRoots == nil {
		upstreamRoots = x509.NewCertPool()
	}
	return &Intercept{proxy: proxy, roots: upstreamRoots, cert: cert, caPEM: pemBytes}, nil
}

// Wipe clears the bearer token.
func (p *Intercept) Wipe() {
	if p != nil && p.proxy != nil {
		p.proxy.Wipe()
	}
}

// AuthorityPEM is the certificate the sandbox trusts.
func (p *Intercept) AuthorityPEM() []byte {
	if p == nil {
		return nil
	}
	return append([]byte(nil), p.caPEM...)
}

// SetLearner applies the same learned rate the native reader uses.
func (p *Intercept) SetLearner(learner Learner) {
	if p != nil && p.proxy != nil {
		p.proxy.SetLearner(learner)
	}
}

// SetClass applies the same traffic class the native reader uses.
func (p *Intercept) SetClass(class string) {
	if p != nil && p.proxy != nil {
		p.proxy.SetClass(class)
	}
}

// SetBudget applies the same request ceiling the native reader uses.
func (p *Intercept) SetBudget(budget Budget, limit int64, window time.Duration) {
	if p != nil && p.proxy != nil {
		p.proxy.SetBudget(budget, limit, window)
	}
}

// SetPace applies the same host pause the native reader uses.
func (p *Intercept) SetPace(pace Pace) {
	if p != nil && p.proxy != nil {
		p.proxy.SetPace(pace)
	}
}

// Listen serves the sandbox side on a local TLS port.
func (p *Intercept) Listen() (net.Listener, error) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return tls.NewListener(raw, &tls.Config{Certificates: []tls.Certificate{p.cert}, MinVersion: tls.VersionTLS12}), nil
}

func (p *Intercept) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	target := *r.URL
	if target.Host == "" {
		target.Scheme = "https"
		target.Host = r.Host
	}
	host, port := splitHost(&target)
	if host != p.proxy.host || port != p.proxy.port {
		http.Error(w, "destination is not allowed", http.StatusForbidden)
		return
	}
	scope := hostScope(&target)
	until, err := p.proxy.block(r.Context(), scope)
	if err != nil {
		http.Error(w, "destination request failed", http.StatusBadGateway)
		return
	}
	if !until.IsZero() {
		w.Header().Set("Retry-After", strconv.Itoa(retrySeconds(until)))
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	upstream, err := http.NewRequestWithContext(r.Context(), r.Method, target.String(), r.Body)
	if err != nil {
		http.Error(w, "destination is not allowed", http.StatusForbidden)
		return
	}
	upstream.Header = r.Header.Clone()
	upstream.Header.Del("Authorization")
	if len(p.proxy.secret) > 0 {
		upstream.Header.Set("Authorization", "Bearer "+string(p.proxy.secret))
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: p.roots, MinVersion: tls.VersionTLS12, ServerName: host,
	}}}
	resp, err := client.Do(upstream)
	if err != nil {
		http.Error(w, "upstream certificate was rejected", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if err = noteLimit(r.Context(), p.proxy.pace, scope, resp.StatusCode, resp.Header); err != nil {
		http.Error(w, "destination request failed", http.StatusBadGateway)
		return
	}
	if err = p.proxy.observe(r.Context(), scope, resp.StatusCode); err != nil {
		http.Error(w, "destination request failed", http.StatusBadGateway)
		return
	}
	for key, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func authority(host string) (tls.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "constructdb-ingest"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: host},
		NotBefore:    template.NotBefore,
		NotAfter:     template.NotAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		leaf.IPAddresses = []net.IP{ip}
	} else {
		leaf.DNSNames = []string{host}
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, template, &leafKey.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	return tls.Certificate{Certificate: [][]byte{leafDER, der}, PrivateKey: leafKey}, caPEM, nil
}
