package lakecontract

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestCountRuntimeRetiredPackaging(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
	for _, path := range []string{
		"cmd/count-summary-worker/main.go", "internal/countworker/worker.go",
		"internal/taskprocess/runner.go", "internal/collectionhost/count_pipeline.go",
		"internal/lakerecords/count_summary_runtime.go", "internal/lakerecords/count_summary_legacy_init.go",
		"internal/lakerecords/count_summary_generation.go", "scripts/count-pipeline-entrypoint.sh",
		"tests/lakecontract/compose.count-summary-stream.yaml",
	} {
		if _, err := os.Stat(filepath.Join(root, path)); !os.IsNotExist(err) {
			t.Fatalf("retired path returned: %s: %v", path, err)
		}
	}
	read := func(path string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for _, path := range []string{"tests/lakecontract/Dockerfile", "tests/lakecontract/Dockerfile.collections"} {
		s := read(path)
		for _, retired := range []string{"COPY internal/taskprocess", "COPY internal/countworker", "COPY cmd/count-summary-worker", "go build -o /usr/local/bin/count-summary-worker"} {
			if strings.Contains(s, retired) {
				t.Fatal("retired packaging", path, retired)
			}
		}
		if !strings.Contains(s, "COPY internal/execution") {
			t.Fatal("replacement adapter missing from image", path)
		}
	}
	base := read("tests/lakecontract/compose.lake-services.yaml")
	for _, retained := range []string{"name: json-storage-count-stream-test", "stream-control:/var/lib/postgresql/data", "stream-objects:/data"} {
		if !strings.Contains(base, retained) {
			t.Fatal("shared infrastructure identity changed", retained)
		}
	}
	if strings.Contains(base, "  worker:") {
		t.Fatal("obsolete worker in shared infrastructure")
	}
	for _, path := range []string{"cmd/json-collections/main.go", "scripts/run-volume-v1-questions.sh"} {
		s := read(path)
		if strings.Contains(s, "supervise-count-summary") || strings.Contains(s, "COUNT_PIPELINE_") {
			t.Fatal("retired operator orchestration", path)
		}
	}
}
