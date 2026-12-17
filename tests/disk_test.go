package tests

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProcessDiskGuardBeforeDatabaseCreation(t *testing.T) {
	binary := os.Getenv("TEST_APP_BINARY")
	if binary == "" {
		t.Skip("Compose supplies the application binary")
	}
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(os.Environ(), "PLANNER_PROVIDER=disabled", "OBJECT_STORE_ENDPOINT=", "CATALOG_PATH="+path, "LOCAL_DISK_MIN_FREE_BYTES=9223372036854775807")
	out, err := cmd.CombinedOutput()
	if err == nil || ctx.Err() != nil || !strings.Contains(string(out), "LOCAL_DISK_MIN_FREE_BYTES") {
		t.Fatalf("unexpected startup result: %s %v", out, err)
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("startup guard failed to protect database creation", err)
	}
}
