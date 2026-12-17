package authority

import (
	"testing"
	"time"
)

func TestRetryDelay(t *testing.T) {
	for _, v := range []struct {
		failures int
		want     time.Duration
	}{{0, time.Second}, {1, 2 * time.Second}, {3, 8 * time.Second}, {10, time.Minute}, {32, time.Minute}} {
		if got := retryDelay(time.Second, time.Minute, v.failures); got != v.want {
			t.Fatal(v.failures, got, v.want)
		}
	}
	if _, err := NewSupervisor(nil, DefaultSupervisorConfig()); err != ErrInvalid {
		t.Fatal(err)
	}
	if !DefaultSupervisorConfig().valid() {
		t.Fatal("invalid defaults")
	}
}
