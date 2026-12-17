package authority

import (
	"context"
	"testing"
	"time"
)

func TestReaderGuardBounds(t *testing.T) {
	for _, change := range []func(*ReaderGuardConfig){func(c *ReaderGuardConfig) { c.Lifetime = 0 }, func(c *ReaderGuardConfig) { c.Lifetime = 2 * time.Minute }, func(c *ReaderGuardConfig) { c.PollInterval = 0 }, func(c *ReaderGuardConfig) { c.MetadataTimeout = 2 * time.Second }} {
		c := DefaultReaderGuardConfig()
		change(&c)
		if _, err := OpenReaderGuard(context.Background(), &Store{}, c); err != ErrInvalid {
			t.Fatal(err)
		}
	}
	if err := InitializeReaderGuard(context.Background(), &Store{}, 65); err != ErrInvalid {
		t.Fatal(err)
	}
	a, err := guardToken()
	if err != nil {
		t.Fatal(err)
	}
	b, err := guardToken()
	if err != nil || a == b || len(a) != 64 {
		t.Fatal("invalid guard capability")
	}
}
