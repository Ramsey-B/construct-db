package ingest

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Proxy is the native reader's credential boundary. It adds the bearer token
// and refuses any destination other than the connection host. Metadata
// addresses are refused even when private hosts are allowed. This is not the
// sandbox forward proxy.
type Proxy struct {
	host         string
	port         string
	allowPrivate bool
	secret       []byte
	resolve      func(context.Context, string) ([]net.IP, error)
	base         http.RoundTripper
	pace         Pace
	budget       Budget
	rateLimit    int64
	rateWindow   time.Duration
	class        string
	learner      Learner
}

// NewProxy copies the secret. Wipe it on the caller after this returns, and
// call Wipe when the run is finished.
func NewProxy(baseURL string, secret []byte, allowPrivate bool) (*Proxy, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("invalid proxy destination")
	}
	host, port := splitHost(u)
	if host == "" || metadataName(host) {
		return nil, errors.New("destination is not allowed")
	}
	return &Proxy{host: host, port: port, allowPrivate: allowPrivate, secret: append([]byte(nil), secret...)}, nil
}

// SetLearner applies a learned rate when this connection did not set one.
func (p *Proxy) SetLearner(learner Learner) {
	if p != nil {
		p.learner = learner
	}
}

// SetClass chooses interactive, sync, or background. An empty class is sync.
// Sync and background leave one fifth of the ceiling for interactive.
func (p *Proxy) SetClass(class string) {
	if p != nil {
		p.class = class
	}
}

// SetBudget limits how many requests this host may send in one window.
// The ceiling is 90% of limit. A full window is not dialed.
func (p *Proxy) SetBudget(budget Budget, limit int64, window time.Duration) {
	if p != nil {
		p.budget = budget
		p.rateLimit = limit
		p.rateWindow = window
	}
}

// SetPace makes a Retry-After on this host pause every later request that
// shares the pace. A paused host is not dialed.
func (p *Proxy) SetPace(pace Pace) {
	if p != nil {
		p.pace = pace
	}
}

// Wipe clears the secret held for request injection.
func (p *Proxy) Wipe() {
	if p != nil {
		wipe(p.secret)
	}
}

// Client returns an HTTP client that injects the secret and checks every
// request, including redirects.
func (p *Proxy) Client() *http.Client {
	dial := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errors.New("destination is not allowed")
		}
		ips, err := p.allowed(ctx, host)
		if err != nil || port != p.port {
			return nil, errors.New("destination is not allowed")
		}
		return dial.DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
	}}
	return &http.Client{Transport: injecting{proxy: p, base: transport}, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) > 5 {
			return errors.New("stopped after too many redirects")
		}
		host, port := splitHost(req.URL)
		if _, err := p.allowed(req.Context(), host); err != nil || port != p.port {
			return errors.New("destination is not allowed")
		}
		return nil
	}}
}

func splitHost(u *url.URL) (string, string) {
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return strings.ToLower(u.Hostname()), port
}

type injecting struct {
	proxy *Proxy
	base  http.RoundTripper
}

func (t injecting) RoundTrip(req *http.Request) (*http.Response, error) {
	host, port := splitHost(req.URL)
	if _, err := t.proxy.allowed(req.Context(), host); err != nil || port != t.proxy.port || (req.URL.Scheme != "http" && req.URL.Scheme != "https") {
		return nil, errors.New("destination is not allowed")
	}
	scope := hostScope(req.URL)
	until, err := t.proxy.block(req.Context(), scope)
	if err != nil {
		return nil, errors.New("destination request failed")
	}
	if !until.IsZero() {
		return pausedResponse(req, until), nil
	}
	clone := req.Clone(req.Context())
	if len(t.proxy.secret) > 0 {
		clone.Header.Set("Authorization", "Bearer "+string(t.proxy.secret))
	}
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(clone)
	if err != nil {
		return nil, errors.New("destination request failed")
	}
	if err = noteLimit(req.Context(), t.proxy.pace, scope, resp.StatusCode, resp.Header); err != nil {
		resp.Body.Close()
		return nil, errors.New("destination request failed")
	}
	if err = t.proxy.observe(req.Context(), scope, resp.StatusCode); err != nil {
		resp.Body.Close()
		return nil, errors.New("destination request failed")
	}
	return resp, nil
}

func pausedResponse(req *http.Request, until time.Time) *http.Response {
	wait := retrySeconds(until)
	return &http.Response{
		StatusCode:    http.StatusTooManyRequests,
		Status:        "429 Too Many Requests",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Retry-After": []string{strconv.Itoa(wait)}},
		Body:          io.NopCloser(strings.NewReader("")),
		ContentLength: 0,
		Request:       req,
	}
}

func (p *Proxy) allowed(ctx context.Context, host string) ([]net.IP, error) {
	host = strings.ToLower(host)
	if host == "" || host != p.host || metadataName(host) {
		return nil, errors.New("destination is not allowed")
	}
	ips, err := p.lookup(ctx, host)
	if err != nil || len(ips) == 0 {
		return nil, errors.New("destination is not allowed")
	}
	for _, ip := range ips {
		if p.reject(ip) {
			return nil, errors.New("destination is not allowed")
		}
	}
	return ips, nil
}

func (p *Proxy) lookup(ctx context.Context, host string) ([]net.IP, error) {
	if p.resolve != nil {
		return p.resolve(ctx, host)
	}
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	return net.DefaultResolver.LookupIP(ctx, "ip", host)
}

func (p *Proxy) reject(ip net.IP) bool {
	if ip == nil || ip.IsUnspecified() || ip.IsMulticast() || metadataIP(ip) {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return !p.allowPrivate
	}
	return false
}

func metadataName(host string) bool {
	switch strings.ToLower(host) {
	case "metadata.google.internal", "metadata.google.com", "169.254.169.254", "169.254.170.2", "fd00:ec2::254":
		return true
	default:
		return false
	}
}

func metadataIP(ip net.IP) bool {
	for _, bad := range []net.IP{net.ParseIP("169.254.169.254"), net.ParseIP("169.254.170.2"), net.ParseIP("fd00:ec2::254")} {
		if ip.Equal(bad) {
			return true
		}
	}
	return false
}
