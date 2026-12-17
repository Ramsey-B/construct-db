package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestRuntimeIdentity(t *testing.T) {
	var rows []string
	for _, name := range []string{"coordinator-1", "worker-1", "worker-2"} {
		rows = append(rows, fmt.Sprintf(`{"name":"/json-storage-distributed-%s","project":"json-storage-distributed","image":"sha256:fixture","memory":1610612736,"nano_cpus":1000000000,"running":true}`, name))
	}
	valid := strings.Join(rows, "\n") + "\n"
	if _, err := validateRuntime([]byte(valid)); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		"", "{}", rows[0], rows[0] + "\n" + rows[0] + "\n" + rows[2],
		strings.ReplaceAll(valid, `"running":true`, `"running":false`),
		strings.ReplaceAll(valid, `"project":"json-storage-distributed"`, `"project":"production"`),
		strings.ReplaceAll(valid, "1610612736", "0"),
		strings.ReplaceAll(valid, "1000000000", "0"),
	} {
		if _, err := validateRuntime([]byte(invalid)); err == nil {
			t.Fatal("unsafe runtime accepted", invalid)
		}
	}
}
