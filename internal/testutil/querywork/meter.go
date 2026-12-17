// Package querywork provides qualification-only work accounting.
// No SQL, URLs, request headers or data values leave this collector.
// HTTP response lengths exclude network overhead. Trino physical-input bytes
// exclude connector metadata I/O; neither is total transferred bytes.
package querywork

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"jsonstorage/internal/execution/trino"
)

type HTTPWork struct {
	Connections   int64 `json:"connections"`
	GET           int64 `json:"get"`
	ParquetGET    int64 `json:"parquet_get"`
	ManifestGET   int64 `json:"manifest_get"`
	MetadataGET   int64 `json:"metadata_json_get"`
	OtherGET      int64 `json:"other_get"`
	HEAD          int64 `json:"head"`
	BodyBytes     int64 `json:"response_body_bytes"`
	ParquetBytes  int64 `json:"parquet_body_bytes"`
	MetadataBytes int64 `json:"metadata_body_bytes"`
	OtherBytes    int64 `json:"other_body_bytes"`
}
type Report struct {
	DuckDB map[string]HTTPWork  `json:"duckdb_http"`
	Trino  []trino.ProfileStats `json:"trino_statements,omitempty"`
}
type Meter struct {
	mu   sync.Mutex
	duck map[string]HTTPWork
	ids  []string
	err  error
}

func (m *Meter) fail(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = errors.Join(m.err, err)
}
func (m *Meter) Statement(id string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil || id == "" || len(m.ids) >= 256 {
		m.err = errors.Join(m.err, errors.New("missing/failed/overflowing statement accounting"))
		return
	}
	m.ids = append(m.ids, id)
}
func (m *Meter) Connection(db *sql.DB, purpose string) func() {
	// Separate diagnostic deadline preserves failed/cancelled attempt accounting.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := db.ExecContext(ctx, "CALL truncate_duckdb_logs(); CALL enable_logging('HTTP')")
	cancel()
	if err != nil {
		m.fail(errors.New("HTTP accounting initialization failed"))
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		work, err := readQueryHTTPWork(ctx, db)
		if err != nil {
			m.fail(err)
		}
		// Do not retain headers on a reused connection after checkout.
		if _, err := db.ExecContext(ctx, "CALL disable_logging(); CALL truncate_duckdb_logs()"); err != nil {
			m.fail(errors.New("HTTP accounting cleanup failed"))
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.duck == nil {
			m.duck = map[string]HTTPWork{}
		}
		v := m.duck[purpose]
		v.Connections++
		v.GET += work.GET
		v.ParquetGET += work.ParquetGET
		v.ManifestGET += work.ManifestGET
		v.MetadataGET += work.MetadataGET
		v.OtherGET += work.OtherGET
		v.HEAD += work.HEAD
		v.BodyBytes += work.BodyBytes
		v.ParquetBytes += work.ParquetBytes
		v.MetadataBytes += work.MetadataBytes
		v.OtherBytes += work.OtherBytes
		m.duck[purpose] = v
	}
}
func readQueryHTTPWork(ctx context.Context, db *sql.DB) (work HTTPWork, resultErr error) {
	// Authorization headers never leave DuckDB.
	rows, err := db.QueryContext(ctx, `SELECT request.type::VARCHAR, request.url::VARCHAR,
response.status::VARCHAR, to_json(response.headers)::VARCHAR FROM duckdb_logs_parsed('HTTP') LIMIT 100001`)
	if err != nil {
		return work, errors.New("HTTP accounting logs unavailable")
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
		if count > 100000 {
			return work, errors.New("HTTP accounting overflow")
		}
		var method, address, status, headers sql.NullString
		if err := rows.Scan(&method, &address, &status, &headers); err != nil {
			return work, errors.New("HTTP accounting record invalid")
		}
		if !method.Valid || !address.Valid || !status.Valid || !headers.Valid {
			return work, errors.New("HTTP accounting record incomplete")
		}
		if err := work.Add(method.String, address.String, status.String, headers.String); err != nil {
			return work, err
		}
	}
	if rows.Err() != nil {
		return work, errors.New("HTTP accounting scan incomplete")
	}
	return work, nil
}
func (w *HTTPWork) Add(method, address, status, headers string) error {
	if status != "OK_200" && status != "PartialContent_206" {
		return errors.New("HTTP accounting contains unsuccessful request")
	}
	switch method {
	case "HEAD":
		w.HEAD++
		return nil // Object size is not a response body.
	case "GET":
	default:
		return errors.New("unexpected foreground HTTP method")
	}
	var h map[string]string
	if json.Unmarshal([]byte(headers), &h) != nil {
		return errors.New("invalid response headers")
	}
	length, found := int64(0), false
	for key, value := range h {
		if !strings.EqualFold(key, "Content-Length") {
			continue
		}
		var err error
		length, err = strconv.ParseInt(value, 10, 64)
		if err != nil || length < 0 || found {
			return errors.New("invalid response length")
		}
		found = true
	}
	if !found || length > (1<<63-1)-w.BodyBytes {
		return errors.New("missing/overflowing response length")
	}
	u, err := url.Parse(address)
	if err != nil || u.Host == "" {
		return errors.New("invalid HTTP accounting address")
	}
	w.GET++
	w.BodyBytes += length
	switch {
	case strings.HasSuffix(u.Path, ".parquet"):
		w.ParquetGET++
		w.ParquetBytes += length
	case strings.HasSuffix(u.Path, ".avro"):
		w.ManifestGET++
		w.MetadataBytes += length
	case strings.HasSuffix(u.Path, ".json"):
		w.MetadataGET++
		w.MetadataBytes += length
	default:
		w.OtherGET++
		w.OtherBytes += length
	}
	return nil
}
func (m *Meter) Take(ctx context.Context, endpoint string) (Report, error) {
	m.mu.Lock()
	out, ids, err := Report{DuckDB: m.duck}, m.ids, m.err
	m.duck, m.ids, m.err = nil, nil, nil
	m.mu.Unlock()
	if err != nil || len(ids) == 0 {
		return out, err
	}
	client, err := trino.New(endpoint)
	if err != nil {
		return out, err
	}
	client, err = client.WithUser("constructdb_reader")
	if err != nil {
		return out, err
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			return out, errors.New("duplicate statement accounting")
		}
		seen[id] = true
		profile, err := client.Profile(ctx, id)
		if err != nil {
			return out, err
		}
		bytes := profile.Stats.PhysicalInputDataSize
		value, err := strconv.ParseInt(strings.TrimSuffix(bytes, "B"), 10, 64)
		if err != nil || !strings.HasSuffix(bytes, "B") || value < 0 {
			return out, errors.New("physical-input counter unavailable")
		}
		out.Trino = append(out.Trino, profile.Stats)
	}
	return out, nil
}
