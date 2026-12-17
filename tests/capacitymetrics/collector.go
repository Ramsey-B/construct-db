// Package capacitymetrics accounts for a finite local Compose experiment. It is
// test infrastructure, not an application dependency or a monitoring service.
package capacitymetrics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const project = "json-storage-count-stream-test"

type identity struct {
	ID           string
	RestartCount int
	State        struct {
		Running, OOMKilled bool
		StartedAt          string
	}
	Config struct {
		Image  string
		Labels map[string]string
		Env    []string
	}
	HostConfig struct{ NanoCPUs, Memory, MemorySwap int64 }
}

type containerStats struct {
	ID   string    `json:"id"`
	Read time.Time `json:"read"`
	CPU  struct {
		Usage struct {
			Total uint64 `json:"total_usage"`
		} `json:"cpu_usage"`
		Throttle struct {
			Time uint64 `json:"throttled_time"`
		} `json:"throttling_data"`
	} `json:"cpu_stats"`
	Memory struct{ Usage, Limit uint64 } `json:"memory_stats"`
}

type ContainerCost struct {
	ID               string            `json:"container_id"`
	Image            string            `json:"image"`
	CPULimit         float64           `json:"cpu_limit"`
	MemoryLimit      int64             `json:"memory_limit_bytes"`
	CPUSeconds       float64           `json:"cpu_seconds"`
	ThrottledSeconds float64           `json:"throttled_seconds"`
	SampledPeakBytes uint64            `json:"sampled_peak_bytes_including_cache"`
	RuntimeSettings  map[string]string `json:"runtime_settings,omitempty"`
}

// Never serialize the container environment (it can contain credentials).
// Record only explicit non-secret settings affecting storage-service work.
func runtimeSettings(env []string) map[string]string {
	out := map[string]string{}
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if ok && (key == "MINIO_MEMLIMIT" || key == "MINIO_SCANNER_SPEED" || key == "MINIO_SCANNER_IDLE_SPEED" || key == "MINIO_ILM_EXPIRATION_WORKERS" || key == "MINIO_API_REPLICATION_MAX_WORKERS" || key == "MINIO_API_REPLICATION_MAX_LRG_WORKERS" || key == "GOMAXPROCS" || key == "GOMEMLIMIT" || key == "GOGC") {
			out[key] = value
		}
	}
	return out
}

type Report struct {
	Valid                 bool                      `json:"valid"`
	Error                 string                    `json:"error,omitempty"`
	StartedAtUTC          time.Time                 `json:"started_at_utc"`
	FinishedAtUTC         time.Time                 `json:"finished_at_utc"`
	WallElapsedSeconds    float64                   `json:"wall_elapsed_seconds"`
	MaxClockDiscontinuity float64                   `json:"max_clock_discontinuity_seconds"`
	ElapsedSeconds        float64                   `json:"elapsed_seconds"`
	BucketElapsedSeconds  float64                   `json:"bucket_observation_seconds"`
	Samples               int                       `json:"samples"`
	SampleIntervalSeconds float64                   `json:"sample_interval_seconds"`
	MaxSampleGapSeconds   float64                   `json:"max_sample_gap_seconds"`
	SamplingSeconds       float64                   `json:"sampling_wall_seconds"`
	CPUSeconds            float64                   `json:"whole_stack_cpu_seconds"`
	SampledPeakBytes      uint64                    `json:"whole_stack_sampled_peak_bytes_including_cache"`
	Containers            map[string]*ContainerCost `json:"containers"`
	BucketCounters        map[string]uint64         `json:"minio_s3_counter_deltas"`
}

type collector struct {
	names            []string // Explicit process topology for independent-reader screens.
	engine, bucket   *http.Client
	identities       map[string]identity
	first, last      map[string]containerStats
	bucketBefore     map[string]uint64
	metricsURL       string
	report           Report
	started, sampled time.Time
	bucketStarted    time.Time
}

// Observe is opt-in. The five-minute caller test deadline still applies; each
// metrics request has a four-second deadline and bounded response size. Only
// read-only Docker HTTP requests are used. Cleanup logs failures, not zero costs.
func Observe(t *testing.T) {
	ObserveFor(t, 6*time.Minute)
}

// ObserveFor bounds accounting for a caller's frozen experiment. It does not
// change query deadlines or resource limits. Existing screens retain six minutes.
func ObserveFor(t *testing.T, timeout time.Duration) {
	t.Helper()
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" {
		return
	}
	if timeout <= 0 || timeout > 15*time.Minute {
		t.Fatal("capacity accounting requires a finite timeout of at most 15 minutes")
	}
	workers, err := strconv.Atoi(os.Getenv("TRINO_APPLICATION_EXPECT_WORKERS"))
	if err != nil || (workers != 2 && workers != 4) {
		t.Fatal("accounting requires expected workers=2 or 4")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	binary := os.Getenv("TRINO_CAPACITY_DOCKER_BINARY")
	if binary == "" {
		binary = "/usr/local/bin/docker"
	}
	dockerContext := os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT")
	if dockerContext == "" {
		t.Fatal("accounting requires explicit Docker context")
	}
	lookup, done := context.WithTimeout(ctx, 5*time.Second)
	wire, err := exec.CommandContext(lookup, binary, "context", "inspect", dockerContext, "--format", "{{.Endpoints.docker.Host}}").Output()
	done()
	if err != nil {
		t.Fatal("Docker context lookup", err)
	}
	u, err := url.Parse(strings.TrimSpace(string(wire)))
	if err != nil || u.Scheme != "unix" || u.Path == "" {
		t.Fatal("accounting requires local Unix Docker socket")
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", u.Path)
	}}
	t.Cleanup(transport.CloseIdleConnections)
	c := &collector{engine: &http.Client{Transport: transport, Timeout: 4 * time.Second}, bucket: &http.Client{Timeout: 4 * time.Second}, metricsURL: localBucketMetrics}
	if err := c.start(ctx, workers); err != nil {
		t.Fatal("capacity accounting preflight", err)
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	var samplingErr error
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				samplingErr = ctx.Err()
				return
			case <-ticker.C:
				if samplingErr = c.sample(ctx); samplingErr != nil {
					return
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-stopped
		err := c.finishAfterSampling(samplingErr)
		c.report.Valid = err == nil
		if err != nil {
			c.report.Error = err.Error()
		}
		wire, _ := json.Marshal(c.report)
		t.Logf("capacity_stack_cost %s", wire)
		if err != nil {
			t.Error("capacity accounting invalid", err)
		}
	})
}

// Expiry is still an invalid accounting window, but must not prevent the final
// counter read and turn a costly failed experiment into apparent zero usage.
// This cleanup budget does not extend the workload or its acceptance deadline.
func (c *collector) finishAfterSampling(samplingErr error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(samplingErr, c.finish(ctx))
}

func readURL(ctx context.Context, client *http.Client, endpoint string) ([]byte, error) {
	r, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(r)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("metrics HTTP %d", response.StatusCode)
	}
	wire, err := io.ReadAll(io.LimitReader(response.Body, (2<<20)+1))
	if err != nil || len(wire) > 2<<20 {
		return nil, errors.New("metrics body unavailable or oversized")
	}
	return wire, nil
}

func (c *collector) docker(ctx context.Context, path string, out any) error {
	wire, err := readURL(ctx, c.engine, "http://docker"+path)
	if err != nil {
		return err
	}
	return json.Unmarshal(wire, out)
}

func (c *collector) inventory(ctx context.Context, workers int) (map[string]identity, error) {
	if len(c.names) > 0 {
		return c.namedInventory(ctx)
	}
	filters := url.QueryEscape(`{"label":["com.docker.compose.project=` + project + `"]}`)
	var entries []struct{ ID string }
	if err := c.docker(ctx, "/containers/json?filters="+filters, &entries); err != nil {
		return nil, err
	}
	want := map[string]int{"control": 1, "catalog": 1, "objects": 1, "trino": 1, "collections-trino": 1, "trino-worker": workers}
	got := map[string]int{}
	out := map[string]identity{}
	for _, e := range entries {
		var id identity
		if err := c.docker(ctx, "/containers/"+e.ID+"/json", &id); err != nil {
			return nil, err
		}
		service := id.Config.Labels["com.docker.compose.service"]
		if !id.State.Running || id.State.OOMKilled || id.HostConfig.NanoCPUs <= 0 || id.HostConfig.Memory <= 0 {
			return nil, fmt.Errorf("unhealthy/unbounded container %s", service)
		}
		got[service]++
		out[id.ID] = id
	}
	if !reflect.DeepEqual(want, got) {
		return nil, fmt.Errorf("incomplete/unexpected accounting topology: %v want %v", got, want)
	}
	return out, nil
}

func (c *collector) start(ctx context.Context, workers int) error {
	var err error
	c.identities, err = c.inventory(ctx, workers)
	if err != nil {
		return err
	}
	c.report = Report{SampleIntervalSeconds: 2, Containers: map[string]*ContainerCost{}}
	for id, v := range c.identities {
		name := v.Config.Labels["com.docker.compose.service"] + "-" + v.Config.Labels["com.docker.compose.container-number"]
		c.report.Containers[name] = &ContainerCost{ID: id, Image: v.Config.Image, CPULimit: float64(v.HostConfig.NanoCPUs) / 1e9, MemoryLimit: v.HostConfig.Memory, RuntimeSettings: runtimeSettings(v.Config.Env)}
	}
	c.bucketStarted = time.Now()
	c.bucketBefore, err = c.bucketSnapshot(ctx)
	if err != nil {
		return err
	}
	c.started = time.Now()
	c.report.StartedAtUTC = c.started.UTC()
	if err := c.sample(ctx); err != nil {
		return err
	}
	c.first = c.last
	return nil
}

func (c *collector) sample(ctx context.Context) error {
	started := time.Now()
	previousSample := c.sampled
	if !c.sampled.IsZero() {
		c.report.MaxSampleGapSeconds = max(c.report.MaxSampleGapSeconds, started.Sub(c.sampled).Seconds())
		c.report.MaxClockDiscontinuity = max(c.report.MaxClockDiscontinuity,
			clockDiscontinuity(c.sampled, started, started.Sub(c.sampled)))
	}
	c.sampled = started
	type item struct {
		id    string
		stats containerStats
		err   error
	}
	items := make(chan item, len(c.identities))
	var wg sync.WaitGroup
	for id := range c.identities {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var s containerStats
			err := c.docker(ctx, "/containers/"+id+"/stats?stream=false&one-shot=true", &s)
			if err == nil && (s.ID != id || s.Read.IsZero() || s.CPU.Usage.Total == 0 || s.Memory.Usage == 0 || s.Memory.Limit != uint64(c.identities[id].HostConfig.Memory)) {
				err = errors.New("incomplete container metrics")
			}
			items <- item{id, s, err}
		}()
	}
	wg.Wait()
	close(items)
	next := map[string]containerStats{}
	var total uint64
	for it := range items {
		if it.err != nil {
			return fmt.Errorf("container %s: %w", it.id, it.err)
		}
		if old, ok := c.last[it.id]; ok && (it.stats.CPU.Usage.Total < old.CPU.Usage.Total || it.stats.CPU.Throttle.Time < old.CPU.Throttle.Time || it.stats.Read.Before(old.Read)) {
			return errors.New("container metrics reset")
		}
		if old, ok := c.last[it.id]; ok {
			// Docker timestamps use the guest clock. Host monotonic time can stop
			// during laptop sleep while token/lease wall deadlines keep advancing.
			c.report.MaxClockDiscontinuity = max(c.report.MaxClockDiscontinuity,
				clockDiscontinuity(old.Read, it.stats.Read, started.Sub(previousSample)))
		}
		next[it.id] = it.stats
		total += it.stats.Memory.Usage
		for _, cost := range c.report.Containers {
			if cost.ID == it.id {
				cost.SampledPeakBytes = max(cost.SampledPeakBytes, it.stats.Memory.Usage)
			}
		}
	}
	c.last = next
	c.report.Samples++
	c.report.SampledPeakBytes = max(c.report.SampledPeakBytes, total)
	c.report.SamplingSeconds += time.Since(started).Seconds()
	return nil
}

func (c *collector) finish(ctx context.Context) error {
	if err := c.sample(ctx); err != nil {
		return err
	}
	c.report.ElapsedSeconds = time.Since(c.started).Seconds()
	c.report.FinishedAtUTC = time.Now().UTC()
	c.report.WallElapsedSeconds = c.report.FinishedAtUTC.Sub(c.report.StartedAtUTC).Seconds()
	workers := len(c.identities) - 5
	end, err := c.inventory(ctx, workers)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(c.identities, end) {
		return errors.New("container identity, start time or limits changed")
	}
	c.report.CPUSeconds = 0
	for _, cost := range c.report.Containers {
		start, end := c.first[cost.ID], c.last[cost.ID]
		cost.CPUSeconds = float64(end.CPU.Usage.Total-start.CPU.Usage.Total) / 1e9
		cost.ThrottledSeconds = float64(end.CPU.Throttle.Time-start.CPU.Throttle.Time) / 1e9
		c.report.CPUSeconds += cost.CPUSeconds
	}
	after, err := c.bucketSnapshot(ctx)
	c.report.BucketElapsedSeconds = time.Since(c.bucketStarted).Seconds()
	if err != nil {
		return err
	}
	c.report.BucketCounters, err = counterDelta(c.bucketBefore, after)
	if c.report.MaxClockDiscontinuity > 5 {
		err = errors.Join(err, fmt.Errorf("clock discontinuity %.3fs exceeds 5s; token/lease and throughput windows are not comparable", c.report.MaxClockDiscontinuity))
	}
	return err
}

func clockDiscontinuity(before, after time.Time, elapsed time.Duration) float64 {
	// Round(0) explicitly strips the monotonic clock, even in tests.
	delta := after.Round(0).Sub(before.Round(0)) - elapsed
	if delta < 0 {
		delta = -delta
	}
	return delta.Seconds()
}

const localBucketMetrics = "http://127.0.0.1:19000/minio/metrics/v3/api/requests"

// LocalBucketCounters samples the same S3 counters as the capacity harness
// without starting a second whole-stack collector per isolated query.
func LocalBucketCounters(ctx context.Context) (map[string]uint64, error) {
	c := collector{bucket: &http.Client{Timeout: 4 * time.Second}, metricsURL: localBucketMetrics}
	return c.bucketSnapshot(ctx)
}

func (c *collector) bucketSnapshot(ctx context.Context) (map[string]uint64, error) {
	wire, err := readURL(ctx, c.bucket, c.metricsURL)
	if err != nil {
		return nil, err
	}
	return parseBucket(string(wire))
}

// Only the pinned v3 API counters are accepted. Labels remain intact so per-API
// request changes are visible, rather than conflating gauges/errors with requests.
func parseBucket(raw string) (map[string]uint64, error) {
	out := map[string]uint64{}
	seen := map[string]bool{}
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(line, "#") || strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) < 2 {
			return nil, errors.New("malformed bucket metric")
		}
		name, _, _ := strings.Cut(parts[0], "{")
		switch name {
		case "minio_api_requests_total", "minio_api_requests_traffic_sent_bytes", "minio_api_requests_traffic_received_bytes":
		default:
			continue
		}
		if !strings.Contains(parts[0], `type="s3"`) {
			return nil, errors.New("unexpected bucket metric labels")
		}
		if _, duplicate := out[parts[0]]; duplicate {
			return nil, errors.New("duplicate bucket metric")
		}
		value, err := strconv.ParseFloat(parts[1], 64)
		if err != nil || !(value >= 0 && value <= 9007199254740991) || float64(uint64(value)) != value {
			return nil, errors.New("invalid or inexact bucket counter")
		}
		out[parts[0]] = uint64(value)
		seen[name] = true
	}
	// This pinned MinIO version omits zero-valued metrics. On a restarted
	// read-only fixture, received bytes may not exist yet; a newly appearing
	// series therefore has a zero baseline. Require positive read-side evidence
	// to distinguish that case from an empty/unavailable metrics endpoint.
	if !seen["minio_api_requests_total"] || !seen["minio_api_requests_traffic_sent_bytes"] {
		return nil, errors.New("missing S3 request/read-traffic metrics (warm the fixture before measurement)")
	}
	return out, nil
}

func counterDelta(before, after map[string]uint64) (map[string]uint64, error) {
	out := map[string]uint64{}
	for key, value := range before {
		if got, ok := after[key]; !ok || got < value {
			return nil, errors.New("bucket counter reset/disappeared")
		}
	}
	keys := make([]string, 0, len(after))
	for key := range after {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		out[key] = after[key] - before[key]
	}
	return out, nil
}
