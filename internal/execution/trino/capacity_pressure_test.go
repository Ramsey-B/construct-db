package trino

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

type capacityPressure struct {
	FullAverage10 float64 `json:"full_avg10_percent"`
	FullMicros    int64   `json:"full_stall_microseconds"`
}

func parseCapacityPressure(raw string) (capacityPressure, error) {
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "full" {
			continue
		}
		var p capacityPressure
		seen := map[string]bool{}
		for _, field := range fields[1:] {
			key, value, ok := strings.Cut(field, "=")
			if !ok || seen[key] {
				return p, fmt.Errorf("invalid memory pressure field")
			}
			seen[key] = true
			var err error
			switch key {
			case "avg10":
				p.FullAverage10, err = strconv.ParseFloat(value, 64)
			case "total":
				p.FullMicros, err = strconv.ParseInt(value, 10, 64)
			}
			if err != nil {
				return p, err
			}
		}
		if !seen["avg10"] || !seen["total"] || math.IsNaN(p.FullAverage10) || math.IsInf(p.FullAverage10, 0) || p.FullAverage10 < 0 || p.FullAverage10 > 100 || p.FullMicros < 0 {
			return p, fmt.Errorf("missing or invalid memory pressure")
		}
		return p, nil
	}
	return capacityPressure{}, fmt.Errorf("memory pressure unavailable")
}

func readCapacityPressure(t *testing.T, ctx context.Context) capacityPressure {
	t.Helper()
	dockerContext := os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT")
	if !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`).MatchString(dockerContext) {
		t.Fatal("set TRINO_CAPACITY_DOCKER_CONTEXT for mandatory bucket-pressure accounting")
	}
	binary := os.Getenv("TRINO_CAPACITY_DOCKER_BINARY")
	if binary == "" {
		binary = "/usr/local/bin/docker"
	}
	step, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(step, binary, "--context", dockerContext, "exec", "json-storage-count-stream-test-objects-1", "cat", "/sys/fs/cgroup/memory.pressure").Output()
	if err != nil {
		t.Fatal("bucket pressure unavailable", err)
	}
	p, err := parseCapacityPressure(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCapacityPressure(t *testing.T) {
	valid := "some avg10=20.0 avg60=10.0 avg300=2.0 total=123\nfull avg10=13.06 avg60=11.26 avg300=5.62 total=23598033\n"
	p, err := parseCapacityPressure(valid)
	if err != nil || p.FullAverage10 != 13.06 || p.FullMicros != 23598033 {
		t.Fatal(p, err)
	}
	for _, raw := range []string{"", "some avg10=0 total=0", "full avg10=NaN total=0", "full avg10=Inf total=0", "full avg10=101 total=0", "full avg10=0 total=-1", "full avg10=0", "full total=0", "full avg10=0 avg10=1 total=0"} {
		if _, err := parseCapacityPressure(raw); err == nil {
			t.Fatalf("accepted invalid metrics: %s", raw)
		}
	}
}
