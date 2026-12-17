package capacitymetrics

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

const bucketFixture = `# TYPE minio_api_requests_total counter
minio_api_requests_total{name="GetObject",type="s3"} 11
minio_api_requests_total{name="PutObject",type="s3"} 2
minio_api_requests_traffic_sent_bytes{type="s3"} 1.5e+06
minio_api_requests_traffic_received_bytes{type="s3"} 100
minio_api_requests_inflight_total{name="GetObject",type="s3"} 7
`

func TestClockDiscontinuity(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		wall, elapsed time.Duration
		want          float64
	}{
		{2 * time.Second, 2 * time.Second, 0},
		{10 * time.Minute, 2 * time.Second, 598},
		{-time.Minute, 2 * time.Second, 62},
	} {
		if got := clockDiscontinuity(now, now.Add(tc.wall), tc.elapsed); got != tc.want {
			t.Fatalf("got %v want %v", got, tc.want)
		}
	}
}

func TestRuntimeSettingsExcludeSecrets(t *testing.T) {
	got := runtimeSettings([]string{"MINIO_MEMLIMIT=384MiB", "GOMAXPROCS=3", "MINIO_SCANNER_SPEED=default", "MINIO_ILM_EXPIRATION_WORKERS=1", "MINIO_API_REPLICATION_MAX_WORKERS=1", "MINIO_API_REPLICATION_MAX_LRG_WORKERS=1", "MINIO_ROOT_PASSWORD=never-log-this", "OPENAI_API_KEY=never-log-this", "unexpected"})
	want := map[string]string{"MINIO_MEMLIMIT": "384MiB", "GOMAXPROCS": "3", "MINIO_SCANNER_SPEED": "default", "MINIO_ILM_EXPIRATION_WORKERS": "1", "MINIO_API_REPLICATION_MAX_WORKERS": "1", "MINIO_API_REPLICATION_MAX_LRG_WORKERS": "1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("runtime policy whitelist mismatch")
	}
	wire, err := json.Marshal(ContainerCost{RuntimeSettings: got})
	if err != nil || strings.Contains(string(wire), "never-log") {
		t.Fatal("secret leaked")
	}
}

func TestBucketMetrics(t *testing.T) {
	got, err := parseBucket(bucketFixture)
	if err != nil || len(got) != 4 || got[`minio_api_requests_traffic_sent_bytes{type="s3"}`] != 1500000 {
		t.Fatal(got, err)
	}
	for _, invalid := range []string{"NaN", "+Inf", "-1", "0.5", "9007199254740992", "broken"} {
		t.Run(invalid, func(t *testing.T) {
			if _, err := parseBucket(strings.Replace(bucketFixture, "1.5e+06", invalid, 1)); err == nil {
				t.Fatal("invalid counter accepted")
			}
		})
	}
	for _, invalid := range []string{"", "missing value", bucketFixture + `minio_api_requests_total{name="GetObject",type="s3"} 11`, strings.ReplaceAll(bucketFixture, `type="s3"`, `type="other"`)} {
		if _, err := parseBucket(invalid); err == nil {
			t.Fatal("incomplete/duplicate/wrong metrics accepted")
		}
	}
}

func TestCounterDelta(t *testing.T) {
	readOnly := strings.Replace(bucketFixture, "minio_api_requests_traffic_received_bytes{type=\"s3\"} 100\n", "", 1)
	if _, err := parseBucket(readOnly); err != nil {
		t.Fatal("pinned MinIO omits zero receive traffic", err)
	}
	got, err := counterDelta(map[string]uint64{"a": 4}, map[string]uint64{"a": 7, "new": 2})
	if err != nil || !reflect.DeepEqual(got, map[string]uint64{"a": 3, "new": 2}) {
		t.Fatal(got, err)
	}
	for _, after := range []map[string]uint64{{"a": 3}, {"other": 9}} {
		if _, err := counterDelta(map[string]uint64{"a": 4}, after); err == nil {
			t.Fatal("reset/disappearance accepted")
		}
	}
}

// Exercise real HTTP decoding/accounting, including topology and per-container
// counters. Missing metrics must never masquerade as zero resource consumption.
func TestCollector(t *testing.T) {
	var usage uint64 = 1000000000
	var memory uint64 = 100
	var restart int
	var omit, fail bool
	services := []string{"control", "catalog", "objects", "trino", "collections-trino", "trino-worker", "trino-worker"}
	ids := map[string]identity{}
	for i, service := range services {
		id := identity{ID: strings.Repeat(string(rune('a'+i)), 64)}
		id.State.Running = true
		id.State.StartedAt = "2026-11-08T17:00:00Z"
		id.Config.Image = "fixture:1"
		id.Config.Labels = map[string]string{"com.docker.compose.service": service, "com.docker.compose.container-number": string(rune('1' + i))}
		id.HostConfig.NanoCPUs = 1000000000
		id.HostConfig.Memory = 1024
		ids[id.ID] = id
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail {
			w.WriteHeader(503)
			return
		}
		if r.URL.Path == "/bucket" {
			_, _ = w.Write([]byte(bucketFixture))
			return
		}
		if r.URL.Path == "/containers/json" {
			var out []map[string]string
			for id := range ids {
				out = append(out, map[string]string{"Id": id})
			}
			if omit {
				out = out[:len(out)-1]
			}
			_ = json.NewEncoder(w).Encode(out)
			return
		}
		parts := strings.Split(r.URL.Path, "/")
		id, ok := ids[parts[2]]
		if !ok {
			w.WriteHeader(404)
			return
		}
		if parts[3] == "json" {
			id.RestartCount = restart
			_ = json.NewEncoder(w).Encode(id)
			return
		}
		if r.URL.Query().Get("one-shot") != "true" || r.URL.Query().Get("stream") != "false" {
			t.Error("unbounded stats request")
		}
		stats := containerStats{ID: id.ID, Read: time.Now()}
		stats.CPU.Usage.Total = usage
		stats.Memory.Usage = memory
		stats.Memory.Limit = 1024
		_ = json.NewEncoder(w).Encode(stats)
	}))
	defer s.Close()
	client := s.Client()
	client.Transport = rewriteTransport{base: client.Transport, endpoint: s.URL}
	c := &collector{engine: client, bucket: s.Client(), metricsURL: s.URL + "/bucket"}
	ctx := context.Background()
	if err := c.start(ctx, 2); err != nil {
		t.Fatal(err)
	}
	usage = 2000000000
	memory = 200
	if err := c.finish(ctx); err != nil {
		t.Fatal(err)
	}
	if c.report.CPUSeconds != 7 || c.report.SampledPeakBytes != 1400 || c.report.Samples != 2 {
		t.Fatal(c.report)
	}
	// Sampling expired, but a separate bounded cleanup must still retain costs.
	// The original deadline error must survive: this is not a valid-run retry.
	usage = 3000000000
	if err := c.finishAfterSampling(context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) || c.report.CPUSeconds != 14 || c.report.BucketCounters == nil {
		t.Fatal("lost failed-run costs or cleared expiry", c.report, err)
	}
	usage = 1
	if err := c.sample(ctx); err == nil {
		t.Fatal("CPU counter reset accepted")
	}
	usage = 3000000000
	restart = 1
	if err := c.finish(ctx); err == nil {
		t.Fatal("restart accepted")
	}
	restart = 0
	omit = true
	if _, err := c.inventory(ctx, 2); err == nil {
		t.Fatal("missing service accepted")
	}
	omit = false
	// Named deployments (including a shell-less catalog) use the same HTTP
	// accounting and reject missing processes, duplicate identities and restarts.
	for id := range ids {
		c.names = append(c.names, id)
	}
	if err := c.start(ctx, 0); err != nil {
		t.Fatal(err)
	}
	usage = 4000000000
	if err := c.finish(ctx); err != nil || c.report.CPUSeconds != 7 {
		t.Fatal(err, c.report)
	}
	c.names = append(c.names, c.names[0])
	if _, err := c.inventory(ctx, 0); err == nil {
		t.Fatal("duplicate named process accepted")
	}
	c.names[len(c.names)-1] = "missing"
	if _, err := c.inventory(ctx, 0); err == nil {
		t.Fatal("missing named process accepted")
	}
	c.names = c.names[:len(c.names)-1]
	c.report.MaxClockDiscontinuity = 6
	if err := c.finish(ctx); err == nil || c.report.CPUSeconds != 7 || c.report.BucketCounters == nil {
		t.Fatal("clock-confounded run accepted or costs discarded", err, c.report)
	}
	c.report.MaxClockDiscontinuity = 0
	restart = 1
	if err := c.finish(ctx); err == nil {
		t.Fatal("named process restart accepted")
	}
	restart = 0
	memory = 0
	if err := c.sample(ctx); err == nil {
		t.Fatal("missing memory metrics accepted")
	}
	fail = true
	if _, err := c.bucketSnapshot(ctx); err == nil {
		t.Fatal("unavailable bucket accepted")
	}
}

type rewriteTransport struct {
	base     http.RoundTripper
	endpoint string
}

func (r rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	copy := req.Clone(req.Context())
	copy.URL.Host = strings.TrimPrefix(r.endpoint, "http://")
	return r.base.RoundTrip(copy)
}
