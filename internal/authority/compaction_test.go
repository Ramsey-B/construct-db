package authority

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCompactionBounds(t *testing.T) {
	good := DefaultCompactionConfig()
	if !good.valid() {
		t.Fatal("defaults invalid")
	}
	for _, mutate := range []func(*CompactionConfig){
		func(c *CompactionConfig) { c.Interval = 0 },
		func(c *CompactionConfig) { c.Interval = 2 * time.Hour },
		func(c *CompactionConfig) { c.MinFiles = 1 },
		func(c *CompactionConfig) { c.MaxFiles = 4097 },
		func(c *CompactionConfig) { c.MaxFiles = c.MinFiles - 1 },
		func(c *CompactionConfig) { c.MaxBytes = 0 },
		func(c *CompactionConfig) { c.MaxBytes = 64<<20 + 1 },
	} {
		c := good
		mutate(&c)
		if c.valid() {
			t.Fatal("invalid budget accepted", c)
		}
		s := DefaultSupervisorConfig()
		s.Compaction = &c
		if s.valid() {
			t.Fatal("supervisor accepted invalid compaction")
		}
	}
	p := &Publisher{}
	for _, table := range []string{"", "write_fence", "write_progress", "other.current_records", "current_records'; DROP TABLE lake.current_records;--"} {
		if _, err := p.Compact(context.Background(), table, good); !errors.Is(err, ErrInvalid) {
			t.Fatal(table, err)
		}
	}
	if _, err := p.Compact(context.Background(), "current_records", good); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
}
