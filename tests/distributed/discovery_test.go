package distributed

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
)

func TestAttemptBinding(t *testing.T) {
	a := taggedStatement("domain", "raw", "INSERT fixture")
	for _, other := range []string{
		taggedStatement("other", "raw", "INSERT fixture"),
		taggedStatement("domain", "items", "INSERT fixture"),
		taggedStatement("domain", "raw", "INSERT other"),
	} {
		if a == other {
			t.Fatal("attempts alias")
		}
	}
	if a != taggedStatement("domain", "raw", "INSERT fixture") {
		t.Fatal("unstable attempt binding")
	}
	// Invalid records must be rejected before touching an engine or database.
	j := &journal{domain: "domain"}
	for _, statement := range []string{"INSERT fixture", taggedStatement("other", "raw", "INSERT fixture"), a + "changed"} {
		s := journalStep{SQL: statement, Hash: fmt.Sprintf("%x", sha256.Sum256([]byte(statement)))}
		if err := j.discover(context.Background(), nil, "raw", s); err == nil {
			t.Fatal("invalid binding accepted")
		}
	}
}
