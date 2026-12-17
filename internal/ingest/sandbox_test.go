package ingest

import (
	"context"
	"strings"
	"testing"
)

func TestSandboxGetsTheProxyAndNotTheSecret(t *testing.T) {
	secret := []byte("simulator-secret-value")
	cmd, err := (Box{Proxy: "https://127.0.0.1:1", Class: "small", Args: []string{"/usr/bin/env"}, Secret: secret}).Command(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, "HTTPS_PROXY=https://127.0.0.1:1") || !strings.Contains(text, "CONSTRUCTDB_MEMORY_BYTES=67108864") || strings.Contains(text, string(secret)) {
		t.Fatalf("env %s", text)
	}
	_, err = (Box{Proxy: "https://127.0.0.1:1", Class: "small", Args: []string{"/usr/bin/env", string(secret)}, Secret: secret}).Command(context.Background())
	if err == nil || strings.Contains(err.Error(), string(secret)) {
		t.Fatal(err)
	}
}
