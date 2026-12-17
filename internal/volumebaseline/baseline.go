// Package volumebaseline drives the real public collection API from a retained
// volume-world corpus. It is a measurement client, not a second import path.
package volumebaseline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jsonstorage/internal/volumeworld"
)

type Config struct {
	Dataset        string
	BaseURL        string
	Token          string
	Prefix         string
	Workers        int
	Records        int64
	WaitPublished  bool
	WaitSchema     bool
	RequestTimeout time.Duration
	OverallTimeout time.Duration
	RetryLimit     int
	RetryBase      time.Duration
}

type Percentiles struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
	Max float64 `json:"max_ms"`
}

type Result struct {
	Protocol                  string                       `json:"protocol"`
	Generator                 string                       `json:"generator"`
	DatasetDigest             string                       `json:"dataset_digest"`
	DatasetSourceObjects      int64                        `json:"dataset_source_objects"`
	DatasetLogicalBytes       int64                        `json:"dataset_logical_source_bytes"`
	DatasetCompressedBytes    int64                        `json:"dataset_compressed_source_bytes"`
	RequestedRecords          int64                        `json:"requested_records"`
	Workers                   int                          `json:"workers"`
	CollectionPrefix          string                       `json:"collection_prefix"`
	Collections               map[string]int64             `json:"collections"`
	LogicalBytes              int64                        `json:"logical_bytes"`
	AdmittedRecords           int64                        `json:"admitted_records"`
	PublishedRecords          int64                        `json:"published_records"`
	AdmissionElapsedMS        int64                        `json:"admission_elapsed_ms"`
	PublicationElapsedMS      int64                        `json:"publication_elapsed_ms,omitempty"`
	AdmissionRecordsPS        float64                      `json:"admission_records_per_second"`
	PublicationRecordsPS      float64                      `json:"publication_records_per_second,omitempty"`
	IssueRequests             int64                        `json:"issue_requests"`
	WriteRequests             int64                        `json:"write_requests"`
	ReceiptRequests           int64                        `json:"receipt_requests"`
	SchemaRequests            int64                        `json:"schema_requests"`
	HTTPRequestsPerRecord     float64                      `json:"http_requests_per_admitted_record"`
	ProjectedAdmissionHours   float64                      `json:"projected_dataset_admission_hours"`
	ProjectedPublicationHours float64                      `json:"projected_dataset_publication_hours,omitempty"`
	TransientResponses        map[string]int64             `json:"transient_responses"`
	IssueLatency              Percentiles                  `json:"issue_latency"`
	WriteLatency              Percentiles                  `json:"write_latency"`
	ReceiptLatency            Percentiles                  `json:"receipt_latency,omitempty"`
	SchemaLatency             Percentiles                  `json:"schema_latency,omitempty"`
	FirstReadySchemaMS        int64                        `json:"first_ready_schema_ms,omitempty"`
	AllReadySchemasMS         int64                        `json:"all_ready_schemas_ms,omitempty"`
	Schemas                   map[string]SchemaObservation `json:"schemas,omitempty"`
	StartedAt                 time.Time                    `json:"started_at"`
	FinishedAt                time.Time                    `json:"finished_at"`
}

type SchemaObservation struct {
	Generation      int64 `json:"generation"`
	RecordsSeen     int64 `json:"records_seen"`
	RecordsProfiled int64 `json:"records_profiled"`
	ReadyMS         int64 `json:"ready_ms"`
}

type item struct {
	collection string
	envelope   volumeworld.Envelope
}

type receipt struct {
	collection, id, operation string
}

type metrics struct {
	issueRequests, writeRequests, receiptRequests, schemaRequests atomic.Int64
	logicalBytes, admitted, published                             atomic.Int64
	mu                                                            sync.Mutex
	collections, transient                                        map[string]int64
	issueLatency, writeLatency, receiptLatency, schemaLatency     []time.Duration
}

func (c Config) normalize() (Config, error) {
	c.BaseURL = strings.TrimRight(c.BaseURL, "/")
	if c.Dataset == "" || c.BaseURL == "" || c.Token == "" || c.Prefix == "" {
		return c, errors.New("dataset, base URL, token and collection prefix are required")
	}
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" {
		return c, errors.New("base URL must be an HTTP(S) origin")
	}
	if c.Workers < 1 || c.Workers > 64 || c.Records < 1 {
		return c, errors.New("workers must be 1..64 and records must be positive")
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 30 * time.Second
	}
	if c.OverallTimeout == 0 {
		c.OverallTimeout = 30 * time.Minute
	}
	if c.RetryLimit == 0 {
		c.RetryLimit = 12
	}
	if c.RetryBase == 0 {
		c.RetryBase = 25 * time.Millisecond
	}
	if c.RequestTimeout < time.Second || c.OverallTimeout < c.RequestTimeout || c.RetryLimit < 1 || c.RetryLimit > 100 || c.RetryBase < time.Millisecond {
		return c, errors.New("invalid timeout or retry policy")
	}
	return c, nil
}

func Run(parent context.Context, input Config) (Result, error) {
	c, err := input.normalize()
	if err != nil {
		return Result{}, err
	}
	manifest, err := volumeworld.LoadManifest(c.Dataset)
	if err != nil {
		return Result{}, err
	}
	if c.Records > manifest.Summary.SourceObjects {
		return Result{}, fmt.Errorf("requested %d records, dataset has %d", c.Records, manifest.Summary.SourceObjects)
	}
	ctx, cancel := context.WithTimeout(parent, c.OverallTimeout)
	defer cancel()
	m := &metrics{collections: map[string]int64{}, transient: map[string]int64{}}
	result := Result{Protocol: "constructdb-volume-baseline-v1", Generator: manifest.Generator, DatasetDigest: manifest.ConfigDigest,
		DatasetSourceObjects: manifest.Summary.SourceObjects, RequestedRecords: c.Records, Workers: c.Workers,
		DatasetLogicalBytes: manifest.Summary.LogicalSourceBytes, DatasetCompressedBytes: manifest.Summary.CompressedBytes,
		CollectionPrefix: c.Prefix, StartedAt: time.Now().UTC()}
	client := &http.Client{Timeout: c.RequestTimeout, Transport: &http.Transport{MaxIdleConns: c.Workers * 2, MaxIdleConnsPerHost: c.Workers, MaxConnsPerHost: c.Workers}}
	items := make(chan item, c.Workers*2)
	receipts := make(chan receipt, c.Workers*8)
	produceErr := make(chan error, 1)
	go func() {
		produceErr <- produce(ctx, c, manifest, items)
		close(items)
	}()
	admissionStart := time.Now()
	publicationErr := make(chan error, 1)
	if c.WaitPublished {
		go func() {
			publicationRunErr := parallelReceipts(c.Workers, receipts, func(next receipt) error {
				return await(ctx, client, c, m, next)
			})
			if publicationRunErr != nil {
				cancel()
			}
			publicationErr <- publicationRunErr
		}()
	}
	err = parallel(c.Workers, func() error {
		for next := range items {
			op, callErr := issue(ctx, client, c, m, next.collection, next.envelope.ID)
			if callErr != nil {
				return callErr
			}
			if callErr = write(ctx, client, c, m, next.collection, next.envelope, op); callErr != nil {
				return callErr
			}
			m.logicalBytes.Add(int64(len(next.envelope.Raw)))
			m.admitted.Add(1)
			m.mu.Lock()
			m.collections[next.collection]++
			m.mu.Unlock()
			if c.WaitPublished {
				select {
				case receipts <- receipt{next.collection, next.envelope.ID, op}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return nil
	})
	producerErr := <-produceErr
	close(receipts)
	result.AdmissionElapsedMS = time.Since(admissionStart).Milliseconds()
	if err == nil {
		err = producerErr
	}
	if err != nil {
		return finish(result, m), err
	}
	if c.WaitPublished {
		err = <-publicationErr
		result.PublicationElapsedMS = time.Since(admissionStart).Milliseconds()
		if err != nil {
			return finish(result, m), err
		}
	}
	if c.WaitSchema {
		result.Schemas, result.FirstReadySchemaMS, result.AllReadySchemasMS, err = waitSchemas(ctx, client, c, m, admissionStart)
		if err != nil {
			return finish(result, m), err
		}
	}
	return finish(result, m), nil
}

func produce(ctx context.Context, c Config, manifest volumeworld.Manifest, out chan<- item) error {
	files := volumeworld.SourceFiles(manifest)
	quotas := sourceQuotas(files, c.Records)
	bySource := make(map[string][]volumeworld.FileEntry, len(quotas))
	for _, file := range files {
		bySource[file.Source] = append(bySource[file.Source], file)
	}
	sources := make([]string, 0, len(quotas))
	for source, quota := range quotas {
		if quota > 0 {
			sources = append(sources, source)
		}
	}
	sort.Strings(sources)
	var sent int64
	for _, source := range sources {
		var sourceSent int64
		for _, file := range bySource[source] {
			if sourceSent >= quotas[source] {
				break
			}
			err := volumeworld.ReadEnvelopes(ctx, c.Dataset, file, func(envelope volumeworld.Envelope) error {
				if sourceSent >= quotas[source] {
					return io.EOF
				}
				select {
				case out <- item{collection: c.Prefix + file.Source, envelope: envelope}:
					sourceSent++
					sent++
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			if err != nil {
				return err
			}
		}
		if sourceSent != quotas[source] {
			return fmt.Errorf("streamed %d %s records, wanted %d", sourceSent, source, quotas[source])
		}
	}
	if sent != c.Records {
		return fmt.Errorf("streamed %d records, wanted %d", sent, c.Records)
	}
	return nil
}

type quotaRemainder struct {
	source    string
	remainder int64
}

// sourceQuotas preserves the generated source-size distribution while giving
// every source one representative record whenever the bounded arm is large
// enough. Largest-remainder allocation makes the total exact and deterministic.
func sourceQuotas(files []volumeworld.FileEntry, records int64) map[string]int64 {
	counts := map[string]int64{}
	for _, file := range files {
		counts[file.Source] += file.Records
	}
	sources := make([]string, 0, len(counts))
	for source := range counts {
		sources = append(sources, source)
	}
	sort.Strings(sources)
	quotas := make(map[string]int64, len(sources))
	if records <= 0 || len(sources) == 0 {
		return quotas
	}
	if records < int64(len(sources)) {
		for _, source := range sources[:records] {
			quotas[source] = 1
		}
		return quotas
	}
	var total int64
	for _, source := range sources {
		quotas[source] = 1
		total += counts[source]
	}
	remaining := records - int64(len(sources))
	assigned := int64(0)
	remainders := make([]quotaRemainder, 0, len(sources))
	for _, source := range sources {
		product := remaining * counts[source]
		share := product / total
		// A bounded arm can never ask for more than the manifest population.
		share = min(share, counts[source]-1)
		quotas[source] += share
		assigned += share
		remainders = append(remainders, quotaRemainder{source: source, remainder: product % total})
	}
	sort.Slice(remainders, func(i, j int) bool {
		if remainders[i].remainder != remainders[j].remainder {
			return remainders[i].remainder > remainders[j].remainder
		}
		return remainders[i].source < remainders[j].source
	})
	left := remaining - assigned
	for left > 0 {
		progress := false
		for _, candidate := range remainders {
			if left == 0 {
				break
			}
			if quotas[candidate.source] >= counts[candidate.source] {
				continue
			}
			quotas[candidate.source]++
			left--
			progress = true
		}
		if !progress {
			break
		}
	}
	return quotas
}

func parallel(workers int, fn func() error) error {
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	return errors.Join(drainErrors(errs)...)
}

func parallelReceipts(workers int, in <-chan receipt, fn func(receipt) error) error {
	return parallel(workers, func() error {
		for r := range in {
			if err := fn(r); err != nil {
				return err
			}
		}
		return nil
	})
}

func drainErrors(in <-chan error) []error {
	var out []error
	for err := range in {
		out = append(out, err)
	}
	return out
}

func endpoint(c Config, collection, id string, suffix ...string) string {
	parts := []string{"v2", "collections", collection, "records", id}
	parts = append(parts, suffix...)
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return c.BaseURL + "/" + strings.Join(parts, "/")
}

func collectionEndpoint(c Config, collection string, suffix ...string) string {
	parts := []string{"v2", "collections", collection}
	parts = append(parts, suffix...)
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return c.BaseURL + "/" + strings.Join(parts, "/")
}

func issue(ctx context.Context, client *http.Client, c Config, m *metrics, collection, id string) (string, error) {
	var response struct {
		OperationID string `json:"operation_id"`
	}
	err := request(ctx, client, c, m, http.MethodPost, endpoint(c, collection, id, "operations"), nil, &response, &m.issueRequests, &m.issueLatency)
	if err == nil && response.OperationID == "" {
		err = errors.New("issue response omitted operation_id")
	}
	return response.OperationID, err
}

func write(ctx context.Context, client *http.Client, c Config, m *metrics, collection string, envelope volumeworld.Envelope, operation string) error {
	method, body := http.MethodPut, []byte(envelope.Raw)
	if envelope.Op == "delete" {
		method, body = http.MethodDelete, nil
	}
	return requestWithHeaders(ctx, client, c, m, method, endpoint(c, collection, envelope.ID), body, nil, map[string]string{"Idempotency-Key": operation}, &m.writeRequests, &m.writeLatency)
}

func await(ctx context.Context, client *http.Client, c Config, m *metrics, r receipt) error {
	delay := 100 * time.Millisecond
	for {
		var response struct {
			Published bool `json:"published"`
		}
		err := request(ctx, client, c, m, http.MethodGet, endpoint(c, r.collection, r.id, "operations", r.operation), nil, &response, &m.receiptRequests, &m.receiptLatency)
		if err != nil {
			return err
		}
		if response.Published {
			m.published.Add(1)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, time.Second)
	}
}

func waitSchemas(ctx context.Context, client *http.Client, c Config, m *metrics, started time.Time) (map[string]SchemaObservation, int64, int64, error) {
	m.mu.Lock()
	collections := make([]string, 0, len(m.collections))
	for collection := range m.collections {
		collections = append(collections, collection)
	}
	m.mu.Unlock()
	sort.Strings(collections)
	work := make(chan string, len(collections))
	for _, collection := range collections {
		work <- collection
	}
	close(work)
	observed := make(map[string]SchemaObservation, len(collections))
	var observedMu sync.Mutex
	err := parallel(c.Workers, func() error {
		for collection := range work {
			for {
				var response struct {
					State           string `json:"state"`
					Generation      int64  `json:"generation"`
					RecordsSeen     int64  `json:"records_seen"`
					RecordsProfiled int64  `json:"records_profiled"`
					Complete        bool   `json:"coverage_complete"`
				}
				err := request(ctx, client, c, m, http.MethodPost, collectionEndpoint(c, collection, "schema"), []byte(`{}`), &response, &m.schemaRequests, &m.schemaLatency)
				if err != nil {
					return err
				}
				if response.State == "ready" && response.Complete {
					readyMS := time.Since(started).Milliseconds()
					observedMu.Lock()
					observed[collection] = SchemaObservation{Generation: response.Generation, RecordsSeen: response.RecordsSeen, RecordsProfiled: response.RecordsProfiled, ReadyMS: readyMS}
					observedMu.Unlock()
					break
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		return nil
	})
	if err != nil {
		return observed, 0, 0, err
	}
	var first, all int64
	for _, observation := range observed {
		if first == 0 || observation.ReadyMS < first {
			first = observation.ReadyMS
		}
		if observation.ReadyMS > all {
			all = observation.ReadyMS
		}
	}
	return observed, first, all, nil
}

func request(ctx context.Context, client *http.Client, c Config, m *metrics, method, target string, body []byte, response any, count *atomic.Int64, latency *[]time.Duration) error {
	return requestWithHeaders(ctx, client, c, m, method, target, body, response, nil, count, latency)
}

func requestWithHeaders(ctx context.Context, client *http.Client, c Config, m *metrics, method, target string, body []byte, response any, headers map[string]string, count *atomic.Int64, latency *[]time.Duration) error {
	for attempt := 0; attempt <= c.RetryLimit; attempt++ {
		var serverDelay time.Duration
		started := time.Now()
		req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+c.Token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		for key, value := range headers {
			req.Header.Set(key, value)
		}
		count.Add(1)
		resp, err := client.Do(req)
		duration := time.Since(started)
		m.mu.Lock()
		*latency = append(*latency, duration)
		m.mu.Unlock()
		if err == nil {
			payload, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			closeErr := resp.Body.Close()
			if readErr != nil || closeErr != nil {
				return errors.Join(readErr, closeErr)
			}
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				if response != nil && (len(payload) == 0 || json.Unmarshal(payload, response) != nil) {
					return errors.New("invalid API response")
				}
				return nil
			}
			if !transient(resp.StatusCode) {
				return fmt.Errorf("%s %s: status %d: %.512s", method, target, resp.StatusCode, payload)
			}
			if resp.StatusCode == http.StatusTooManyRequests {
				if seconds, parseErr := strconv.Atoi(resp.Header.Get("Retry-After")); parseErr == nil && seconds > 0 && seconds <= 60 {
					serverDelay = time.Duration(seconds) * time.Second
				}
			}
			m.mu.Lock()
			m.transient[fmt.Sprint(resp.StatusCode)]++
			m.mu.Unlock()
		} else if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			m.mu.Lock()
			m.transient["transport"]++
			m.mu.Unlock()
		} else {
			return err
		}
		if attempt == c.RetryLimit {
			return fmt.Errorf("%s %s exhausted %d retries", method, target, c.RetryLimit)
		}
		delay := c.RetryBase << min(attempt, 5)
		if serverDelay > delay {
			delay = serverDelay
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return errors.New("unreachable retry state")
}

func transient(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusConflict || status == http.StatusTooManyRequests || status >= 500
}

func finish(result Result, m *metrics) Result {
	result.FinishedAt = time.Now().UTC()
	result.LogicalBytes, result.AdmittedRecords, result.PublishedRecords = m.logicalBytes.Load(), m.admitted.Load(), m.published.Load()
	result.IssueRequests, result.WriteRequests, result.ReceiptRequests, result.SchemaRequests = m.issueRequests.Load(), m.writeRequests.Load(), m.receiptRequests.Load(), m.schemaRequests.Load()
	m.mu.Lock()
	result.Collections, result.TransientResponses = clone(m.collections), clone(m.transient)
	result.IssueLatency, result.WriteLatency, result.ReceiptLatency, result.SchemaLatency = percentiles(m.issueLatency), percentiles(m.writeLatency), percentiles(m.receiptLatency), percentiles(m.schemaLatency)
	m.mu.Unlock()
	if result.AdmittedRecords > 0 {
		result.HTTPRequestsPerRecord = float64(result.IssueRequests+result.WriteRequests+result.ReceiptRequests+result.SchemaRequests) / float64(result.AdmittedRecords)
	}
	if result.AdmissionElapsedMS > 0 {
		result.AdmissionRecordsPS = float64(result.AdmittedRecords) * 1000 / float64(result.AdmissionElapsedMS)
		result.ProjectedAdmissionHours = float64(result.DatasetSourceObjects) / result.AdmissionRecordsPS / 3600
	}
	if result.PublicationElapsedMS > 0 {
		result.PublicationRecordsPS = float64(result.PublishedRecords) * 1000 / float64(result.PublicationElapsedMS)
		result.ProjectedPublicationHours = float64(result.DatasetSourceObjects) / result.PublicationRecordsPS / 3600
	}
	return result
}

func clone(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func percentiles(values []time.Duration) Percentiles {
	if len(values) == 0 {
		return Percentiles{}
	}
	copyValues := append([]time.Duration(nil), values...)
	sort.Slice(copyValues, func(i, j int) bool { return copyValues[i] < copyValues[j] })
	at := func(q float64) float64 {
		i := int(float64(len(copyValues)-1)*q + .5)
		return float64(copyValues[i].Microseconds()) / 1000
	}
	return Percentiles{P50: at(.50), P95: at(.95), P99: at(.99), Max: float64(copyValues[len(copyValues)-1].Microseconds()) / 1000}
}
