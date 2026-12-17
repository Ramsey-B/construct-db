package fileplane

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// Local qualification only. Decode no headers, bodies, query strings or credentials.
// MinIO tracing is observational (its server buffer can drop events), not admission
// control. Readiness/drain markers and positive controls detect broken collection.
type objectTraceEvent struct {
	HTTP *struct {
		Request  struct{ Method, Path string } `json:"request"`
		Response struct {
			Status int `json:"statuscode"`
		} `json:"response"`
		Stats struct {
			Output int64 `json:"outputbytes"`
		} `json:"stats"`
	} `json:"http"`
}

type objectTrace struct {
	once     sync.Once
	mu       sync.Mutex
	events   []objectTraceEvent
	err      error
	body     io.ReadCloser
	done     chan struct{}
	endpoint string
	client   *http.Client
}

func traceRequest(ctx context.Context, client *http.Client, method, endpoint string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
	if err != nil {
		return nil, err
	}
	const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	req.Header.Set("X-Amz-Content-Sha256", emptyHash)
	// Deliberately fixture credentials, never production or model credentials.
	err = v4.NewSigner().SignHTTP(ctx, aws.Credentials{AccessKeyID: "distributed-probe", SecretAccessKey: "local-distributed-only"}, req, emptyHash, "s3", "us-east-1", time.Now())
	if err != nil {
		return nil, err
	}
	return client.Do(req)
}

func startObjectTrace(ctx context.Context, endpoint string) (*objectTrace, error) {
	client := &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 10 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	r, err := traceRequest(ctx, client, "GET", endpoint+"/minio/admin/v3/trace?s3=true")
	if err != nil {
		return nil, err
	}
	if r.StatusCode != 200 {
		r.Body.Close()
		return nil, fmt.Errorf("trace HTTP status %d", r.StatusCode)
	}
	a := &objectTrace{body: r.Body, done: make(chan struct{}), endpoint: endpoint, client: client}
	go func() {
		defer close(a.done)
		d := json.NewDecoder(io.LimitReader(r.Body, 32<<20))
		for {
			var e objectTraceEvent
			err := d.Decode(&e)
			a.mu.Lock()
			if err != nil {
				a.err = err
				a.mu.Unlock()
				return
			}
			if e.HTTP != nil {
				if len(a.events) >= 10000 {
					a.err = fmt.Errorf("trace event budget")
					a.mu.Unlock()
					return
				}
				a.events = append(a.events, e)
			}
			a.mu.Unlock()
		}
	}()
	return a, nil
}

func (a *objectTrace) close() {
	a.once.Do(func() { a.body.Close(); <-a.done; a.client.CloseIdleConnections() })
}

func (a *objectTrace) barrier(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	path := fmt.Sprintf("/distributed-probe/qualification-trace-marker-%d", time.Now().UnixNano())
	r, err := traceRequest(ctx, a.client, "HEAD", a.endpoint+path)
	if err != nil {
		return err
	}
	r.Body.Close()
	if r.StatusCode != 404 {
		return fmt.Errorf("trace marker expected missing object, got %d", r.StatusCode)
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		a.mu.Lock()
		err = a.err
		seen := false
		for _, e := range a.events {
			if e.HTTP.Request.Path == path && e.HTTP.Request.Method == "HEAD" && e.HTTP.Response.Status == 404 {
				seen = true
			}
		}
		a.mu.Unlock()
		if err != nil {
			return fmt.Errorf("trace stream failed")
		}
		if seen {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("trace marker not observed")
		case <-tick.C:
		}
	}
}

type traceObject struct {
	Path        string `json:"path"`
	Method      string `json:"method"`
	Requests    int    `json:"requests"`
	OutputBytes int64  `json:"output_bytes"`
}

func (a *objectTrace) evidence(prefix string, allowed map[string]bool) (map[string]any, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return nil, fmt.Errorf("trace stream failed")
	}
	objects := map[string]*traceObject{}
	var metadataReads, dataReads, failures int
	var metadataBytes int64
	var outside []string
	for _, e := range a.events {
		h := e.HTTP
		// HTTP trace paths are escaped; Iceberg file paths contain object keys.
		// Decode exactly once (a literal %3D in a key must stay literal %3D).
		path, err := url.PathUnescape(h.Request.Path)
		if err != nil {
			return nil, fmt.Errorf("invalid escaped trace path")
		}
		if !strings.HasPrefix(path, prefix) {
			continue
		}
		method := h.Request.Method
		key := method + " " + path
		if objects[key] == nil {
			objects[key] = &traceObject{Path: path, Method: method}
		}
		objects[key].Requests++
		objects[key].OutputBytes += h.Stats.Output
		if h.Response.Status >= 400 {
			failures++
		}
		if method != "GET" && method != "HEAD" {
			continue
		}
		if strings.HasSuffix(path, ".parquet") {
			dataReads++
			if !allowed[path] {
				outside = append(outside, method+" "+path)
			}
		} else {
			metadataReads++
			metadataBytes += h.Stats.Output
		}
	}
	if metadataReads == 0 || dataReads == 0 {
		return nil, fmt.Errorf("trace missing positive metadata/data controls")
	}
	out := map[string]any{"metadata_read_requests": metadataReads, "metadata_response_bytes": metadataBytes, "data_read_requests": dataReads, "failed_requests": failures, "objects": objects, "outside_selected_files": outside, "readiness_and_drain_observed": true}
	if len(outside) > 0 {
		return out, fmt.Errorf("compaction read outside selected data/delete files: %s", outside[0])
	}
	return out, nil
}

func TestObjectTraceDropsSensitiveFieldsAndScopesEvidence(t *testing.T) {
	decode := func(path, method string, bytes int) objectTraceEvent {
		t.Helper()
		var e objectTraceEvent
		input := fmt.Sprintf(`{"http":{"request":{"path":%q,"method":%q,"headers":{"Authorization":["secret"]},"body":"secret","rawquery":"secret"},"response":{"statuscode":200,"headers":{"secret":["secret"]}},"stats":{"outputbytes":%d}}}`, path, method, bytes)
		if err := json.Unmarshal([]byte(input), &e); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(e)
		if err != nil || strings.Contains(string(b), "secret") {
			t.Fatal("sensitive trace fields retained")
		}
		return e
	}
	const prefix = "/bucket/test/"
	a := &objectTrace{events: []objectTraceEvent{decode(prefix+"m.avro", "GET", 101), decode(prefix+"tenant%3Dtarget/key%253D.parquet", "GET", 201), decode(prefix+"output.parquet", "PUT", 301), decode("/bucket/other/data.parquet", "GET", 999)}}
	e, err := a.evidence(prefix, map[string]bool{prefix + "tenant=target/key%3D.parquet": true})
	if err != nil || e["metadata_read_requests"] != 1 || e["data_read_requests"] != 1 || e["metadata_response_bytes"] != int64(101) {
		t.Fatalf("bad evidence: %v %v", e, err)
	}
	if _, err := a.evidence(prefix, nil); err == nil {
		t.Fatal("unselected file read accepted")
	}
	if _, err := a.evidence("/absent/", nil); err == nil {
		t.Fatal("missing positive controls accepted")
	}
	a.err = io.EOF
	if _, err := a.evidence(prefix, nil); err == nil {
		t.Fatal("broken trace accepted")
	}
}
