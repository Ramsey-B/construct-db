package authority

import (
	"context"
	"testing"
	"time"
)

func TestCleanupPreviewBounds(t *testing.T) {
	good := DefaultCleanupPreviewConfig()
	if !good.valid() {
		t.Fatal("invalid defaults")
	}
	for _, bad := range []CleanupPreviewConfig{{0, 1}, {time.Minute, 1}, {366 * 24 * time.Hour, 1}, {time.Hour, 0}, {time.Hour, 1025}} {
		if bad.valid() {
			t.Fatal("invalid config accepted", bad)
		}
		if _, err := (&Store{}).PreviewCleanup(context.Background(), bad); err != ErrInvalid {
			t.Fatal(err)
		}
	}
	if err := InitializeMaintenanceRecovery(context.Background(), nil); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := OpenMaintenanceRecovery(context.Background(), nil); err != ErrInvalid {
		t.Fatal(err)
	}
}
