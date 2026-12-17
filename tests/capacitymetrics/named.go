package capacitymetrics

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"time"
)

// StartNamed accounts for explicitly named local containers, including images
// without a shell. It samples all processes, not just the foreground readers.
// The caller must call Finish once. It never returns environment credentials.
func StartNamed(ctx context.Context, dockerContext string, names []string) (*Observation, error) {
	lookup, cancel := context.WithTimeout(ctx, 5*time.Second)
	wire, err := exec.CommandContext(lookup, "docker", "context", "inspect", dockerContext, "--format", "{{.Endpoints.docker.Host}}").Output()
	cancel()
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(strings.TrimSpace(string(wire)))
	if err != nil || u.Scheme != "unix" || u.Path == "" || len(names) == 0 {
		return nil, errors.New("accounting needs a local Docker socket and explicit containers")
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", u.Path)
	}}
	c := &collector{names: append([]string(nil), names...), engine: &http.Client{Transport: transport, Timeout: 4 * time.Second}, bucket: &http.Client{Timeout: 4 * time.Second}, metricsURL: "http://127.0.0.1:19000/minio/metrics/v3/api/requests"}
	if err := c.start(ctx, 0); err != nil {
		transport.CloseIdleConnections()
		return nil, err
	}
	o := &Observation{c: c, transport: transport, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(o.done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-o.stop:
				return
			case <-ctx.Done():
				o.err = ctx.Err()
				return
			case <-ticker.C:
				if o.err = c.sample(ctx); o.err != nil {
					return
				}
			}
		}
	}()
	return o, nil
}

type Observation struct {
	c          *collector
	transport  *http.Transport
	stop, done chan struct{}
	err        error
}

func (o *Observation) Finish() Report {
	close(o.stop)
	<-o.done
	err := o.c.finishAfterSampling(o.err)
	o.transport.CloseIdleConnections()
	o.c.report.Valid = err == nil
	if err != nil {
		o.c.report.Error = err.Error()
	}
	return o.c.report
}

func (c *collector) namedInventory(ctx context.Context) (map[string]identity, error) {
	out := make(map[string]identity, len(c.names))
	for _, name := range c.names {
		var id identity
		if err := c.docker(ctx, "/containers/"+url.PathEscape(name)+"/json", &id); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if id.ID == "" || !id.State.Running || id.State.OOMKilled || id.HostConfig.NanoCPUs <= 0 || id.HostConfig.Memory <= 0 {
			return nil, fmt.Errorf("unhealthy/unbounded container %s", name)
		}
		if _, exists := out[id.ID]; exists {
			return nil, errors.New("duplicate accounting container")
		}
		out[id.ID] = id
	}
	return out, nil
}
