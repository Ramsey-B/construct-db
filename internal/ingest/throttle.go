package ingest

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Pace remembers when a host must not be called. Retry-After pauses that host
// for every connection that uses it.
type Pace interface {
	Until(ctx context.Context, scope string) (time.Time, error)
	Set(ctx context.Context, scope string, until time.Time) error
}

// Pauses is the durable host pause. A time in the past means the host is open.
type Pauses struct {
	db        *sql.DB
	namespace string
}

// NewPauses binds host pauses for one namespace.
func NewPauses(db *sql.DB, namespace string) (*Pauses, error) {
	if db == nil || !progressNamespace.MatchString(namespace) {
		return nil, errors.New("invalid ingest pause")
	}
	return &Pauses{db: db, namespace: namespace}, nil
}

// Until reports when the host may be called again. A zero time means it is open.
func (p *Pauses) Until(ctx context.Context, scope string) (time.Time, error) {
	if p == nil || !validScope(scope) {
		return time.Time{}, errors.New("invalid ingest pause")
	}
	var until time.Time
	err := p.db.QueryRowContext(ctx, `SELECT not_before FROM lake_ingest.pauses
WHERE namespace=$1 AND scope=$2`, p.namespace, scope).Scan(&until)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !until.After(time.Now())) {
		return time.Time{}, nil
	}
	return until, err
}

// Set keeps the later of the stored time and until.
func (p *Pauses) Set(ctx context.Context, scope string, until time.Time) error {
	until, ok := clampUntil(time.Now(), until)
	if p == nil || !validScope(scope) || !ok {
		return errors.New("invalid ingest pause")
	}
	_, err := p.db.ExecContext(ctx, `INSERT INTO lake_ingest.pauses (namespace, scope, not_before)
VALUES ($1,$2,$3)
ON CONFLICT (namespace, scope) DO UPDATE
SET not_before=GREATEST(lake_ingest.pauses.not_before, EXCLUDED.not_before)`,
		p.namespace, scope, until)
	return err
}

func hostScope(u *url.URL) string {
	if u == nil {
		return ""
	}
	host, port := splitHost(u)
	if host == "" || port == "" {
		return ""
	}
	return net.JoinHostPort(host, port)
}

func validScope(scope string) bool {
	host, port, err := net.SplitHostPort(scope)
	return err == nil && host != "" && port != "" && len(scope) <= 255 && !strings.ContainsRune(scope, 0)
}

func clampUntil(now, until time.Time) (time.Time, bool) {
	if !until.After(now) {
		return time.Time{}, false
	}
	cap := now.Add(7 * 24 * time.Hour)
	if until.After(cap) {
		return cap, true
	}
	return until, true
}

// reportedUntil pauses when the response says the remaining count is at or
// below 10% of the limit. That is the 90% headroom. Without a limit, only a
// remaining count of zero pauses. The reset is seconds, a unix time, or an
// HTTP date.
func reportedUntil(now time.Time, header http.Header) (time.Time, bool) {
	until, ok := vendorUntil(now, header)
	if later, laterOK := ietfUntil(now, header); laterOK && (!ok || later.After(until)) {
		return later, true
	}
	return until, ok
}

func vendorUntil(now time.Time, header http.Header) (time.Time, bool) {
	remaining, err := strconv.ParseInt(strings.TrimSpace(header.Get("X-RateLimit-Remaining")), 10, 64)
	if err != nil || remaining < 0 {
		return time.Time{}, false
	}
	if raw := strings.TrimSpace(header.Get("X-RateLimit-Limit")); raw != "" {
		limit, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || limit <= 0 {
			return time.Time{}, false
		}
		if remaining*10 > limit {
			return time.Time{}, false
		}
	} else if remaining > 0 {
		return time.Time{}, false
	}
	return resetUntil(now, header.Get("X-RateLimit-Reset"))
}

// ietfUntil reads RateLimit and RateLimit-Policy. r is remaining, q is the
// quota, and t is the number of seconds until reset. The same 10% floor applies.
func ietfUntil(now time.Time, header http.Header) (time.Time, bool) {
	policies := ietfList(header.Get("RateLimit-Policy"))
	var until time.Time
	var ok bool
	for name, item := range ietfList(header.Get("RateLimit")) {
		remaining, hasRemaining := item["r"]
		reset, hasReset := item["t"]
		if !hasRemaining || !hasReset || remaining < 0 || reset < 1 {
			continue
		}
		quota, hasQuota := item["q"]
		if !hasQuota {
			quota, hasQuota = policies[name]["q"]
		}
		if hasQuota {
			if quota <= 0 || remaining*10 > quota {
				continue
			}
		} else if remaining > 0 {
			continue
		}
		candidate, good := clampUntil(now, now.Add(time.Duration(reset)*time.Second))
		if good && (!ok || candidate.After(until)) {
			until, ok = candidate, true
		}
	}
	return until, ok
}

func ietfList(raw string) map[string]map[string]int64 {
	out := map[string]map[string]int64{}
	for _, item := range splitIETF(raw) {
		name, params, good := parseIETFItem(item)
		if good {
			out[name] = params
		}
	}
	return out
}

func splitIETF(raw string) []string {
	var items []string
	var b strings.Builder
	quoted := false
	for _, r := range raw {
		switch {
		case r == '"':
			quoted = !quoted
			b.WriteRune(r)
		case r == ',' && !quoted:
			if item := strings.TrimSpace(b.String()); item != "" {
				items = append(items, item)
			}
			b.Reset()
		default:
			b.WriteRune(r)
		}
	}
	if quoted {
		return nil
	}
	if item := strings.TrimSpace(b.String()); item != "" {
		items = append(items, item)
	}
	return items
}

func parseIETFItem(item string) (string, map[string]int64, bool) {
	parts := strings.Split(item, ";")
	name := strings.Trim(strings.TrimSpace(parts[0]), `"`)
	if name == "" {
		return "", nil, false
	}
	params := map[string]int64{}
	for _, part := range parts[1:] {
		key, val, found := strings.Cut(strings.TrimSpace(part), "=")
		if !found {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
		if err != nil {
			continue
		}
		params[strings.ToLower(strings.TrimSpace(key))] = n
	}
	return name, params, true
}

func noteLimit(ctx context.Context, pace Pace, scope string, status int, header http.Header) error {
	if pace == nil {
		return nil
	}
	var until time.Time
	var ok bool
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		until, ok = retryUntil(time.Now(), header.Get("Retry-After"))
	}
	if later, laterOK := reportedUntil(time.Now(), header); laterOK && (!ok || later.After(until)) {
		until = later
		ok = true
	}
	if !ok {
		return nil
	}
	return pace.Set(ctx, scope, until)
}

func retryUntil(now time.Time, header string) (time.Time, bool) {
	header = strings.TrimSpace(header)
	if header == "" {
		return time.Time{}, false
	}
	if n, err := strconv.Atoi(header); err == nil {
		if n < 1 {
			return time.Time{}, false
		}
		return clampUntil(now, now.Add(time.Duration(n)*time.Second))
	}
	when, err := http.ParseTime(header)
	if err != nil {
		return time.Time{}, false
	}
	return clampUntil(now, when)
}

func resetUntil(now time.Time, header string) (time.Time, bool) {
	header = strings.TrimSpace(header)
	if header == "" {
		return time.Time{}, false
	}
	if n, err := strconv.ParseInt(header, 10, 64); err == nil {
		if n > int64((7*24*time.Hour)/time.Second) {
			return clampUntil(now, time.Unix(n, 0))
		}
		if n < 1 {
			return time.Time{}, false
		}
		return clampUntil(now, now.Add(time.Duration(n)*time.Second))
	}
	when, err := http.ParseTime(header)
	if err != nil {
		return time.Time{}, false
	}
	return clampUntil(now, when)
}
