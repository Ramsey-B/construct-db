package authority

import (
	"net/url"
	"testing"
)

func TestLakeEngineStartupLimits(t *testing.T) {
	dsn, err := lakeEngineDSN(DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Path != "" || u.Query().Get("threads") != "2" || u.Query().Get("memory_limit") != "256MB" || u.Query().Get("preserve_insertion_order") != "false" {
		t.Fatal(dsn, err)
	}
	for _, bad := range []LakeEngineLimits{{0, 256}, {9, 256}, {2, 0}, {2, 513}, {-1, 256}} {
		if db, err := OpenPrivateLakeEngine(bad); err != ErrInvalid || db != nil {
			t.Fatal("invalid native limits admitted", bad, err)
		}
	}
	db, err := OpenPrivateLakeEngine(DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var threads int
	var memory string
	var preserve bool
	if err = db.QueryRow("SELECT current_setting('threads'),current_setting('memory_limit'),current_setting('preserve_insertion_order')").Scan(&threads, &memory, &preserve); err != nil {
		t.Fatal(err)
	}
	if threads != 2 || memory != "244.1 MiB" || preserve {
		t.Fatal("limits not effective at creation", threads, memory, preserve)
	}
}
