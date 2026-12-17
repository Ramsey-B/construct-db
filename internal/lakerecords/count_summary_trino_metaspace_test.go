package lakerecords

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestTrinoSummaryFixtureCatalogs(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" || os.Getenv("COUNT_TASK_CONTROL_TEST") != "1" {
		t.Skip("isolated fixture only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Query(ctx, "SHOW CATALOGS")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, row := range r.Rows {
		var name string
		if len(row) != 1 || json.Unmarshal(row[0], &name) != nil {
			t.Fatal("invalid catalog result")
		}
		names = append(names, name)
	}
	sort.Strings(names)
	if !reflect.DeepEqual(names, []string{"control", "lake", "system"}) {
		t.Fatal("fixture must expose only its configured catalogs", names)
	}
}

type trinoLoaderUsage struct {
	Loaders, Classes, ChunkBytes, BlockBytes int64
}

type trinoMetaspaceSample struct {
	Label                 string
	UsedKiB, CommittedKiB int64
	Loaded, Unloaded      int64
	Loaders               map[string]trinoLoaderUsage
	CompilerMetrics       map[string]float64
}

// Explicit local diagnostic, not a production dependency, capacity benchmark or
// forced-GC acceptance shortcut. Reuses the exact bucket-backed lifecycle oracle
// without restarting the coordinator or changing its resource settings.
func TestTrinoSummaryMetaspaceLifecycle(t *testing.T) {
	if os.Getenv("TRINO_SUMMARY_METASPACE_TEST") != "1" || os.Getenv("COUNT_TASK_CONTROL_TEST") != "1" || os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("COUNT_TASK_CATALOG_ENDPOINT") == "" {
		t.Skip("explicit local Metaspace diagnostic only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	docker := os.Getenv("TRINO_SUMMARY_DIAGNOSTIC_DOCKER")
	if docker == "" {
		docker = "/usr/local/bin/docker"
	}
	run := func(args ...string) string {
		t.Helper()
		c, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		prefix := []string{"--context", "colima-json-capacity", "exec", "json-storage-count-stream-test-trino-1"}
		b, err := exec.CommandContext(c, docker, append(prefix, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("native diagnostic %v: %v: %s", args, err, b)
		}
		return string(b)
	}
	sample := func(label string) trinoMetaspaceSample {
		t.Helper()
		s := trinoMetaspaceSample{Label: label, Loaders: map[string]trinoLoaderUsage{}, CompilerMetrics: map[string]float64{}}
		meta := regexp.MustCompile(`Metaspace\s+used (\d+)K, committed (\d+)K`).FindStringSubmatch(run("jcmd", "1", "VM.metaspace", "basic", "scale=KB"))
		if len(meta) != 3 {
			t.Fatal("missing native Metaspace counters")
		}
		s.UsedKiB, _ = strconv.ParseInt(meta[1], 10, 64)
		s.CommittedKiB, _ = strconv.ParseInt(meta[2], 10, 64)
		lines := strings.Split(strings.TrimSpace(run("jstat", "-class", "1")), "\n")
		if len(lines) != 2 {
			t.Fatal("unexpected class counter output", lines)
		}
		columns := strings.Fields(lines[1])
		if len(columns) != 5 {
			t.Fatal("unexpected class counter columns", columns)
		}
		var err error
		if s.Loaded, err = strconv.ParseInt(columns[0], 10, 64); err != nil {
			t.Fatal(err)
		}
		if s.Unloaded, err = strconv.ParseInt(columns[2], 10, 64); err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(run("jcmd", "1", "VM.classloader_stats"), "\n") {
			c := strings.Fields(line)
			if len(c) != 7 || !strings.HasPrefix(c[0], "0x") {
				continue
			}
			v := s.Loaders[c[6]]
			v.Loaders++
			for i, target := range []*int64{&v.Classes, &v.ChunkBytes, &v.BlockBytes} {
				n, e := strconv.ParseInt(c[i+3], 10, 64)
				if e != nil {
					t.Fatal(e)
				}
				*target += n
			}
			s.Loaders[c[6]] = v
		}
		if len(s.Loaders) == 0 {
			t.Fatal("missing classloader attribution")
		}
		req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), "/")+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Trino-User", "qualification")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || len(b) > 4<<20 {
			t.Fatal("metrics read", resp.StatusCode, err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			if !strings.HasPrefix(line, "trino_sql_gen") {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) != 2 {
				continue
			}
			v, e := strconv.ParseFloat(parts[1], 64)
			if e != nil {
				t.Fatal(e)
			}
			s.CompilerMetrics[parts[0]] = v
		}
		if len(s.CompilerMetrics) == 0 {
			t.Fatal("missing native compiler metrics")
		}
		wire, _ := json.Marshal(s)
		t.Logf("metaspace_sample=%s", wire)
		return s
	}
	sample("baseline")
	for round := 1; round <= 3; round++ {
		for n := 1; n <= 10; n++ {
			if !t.Run(fmt.Sprintf("round_%d/lifecycle_%02d", round, n), func(t *testing.T) { testTrinoSummaryPublicationParity(t, true) }) {
				t.Fatal("exact lifecycle failed; stop diagnostic")
			}
			s := sample(fmt.Sprintf("round_%d_lifecycle_%02d", round, n))
			if s.UsedKiB > 240*1024 || s.CommittedKiB > 252*1024 {
				t.Fatal("diagnostic memory stop threshold reached; preserve evidence before native OOM")
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
		}
	}
}
