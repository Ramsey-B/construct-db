package distributed

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestRouteHashFramingAndBoundaries(t *testing.T) {
	if routeHash("a", "bc") == routeHash("ab", "c") || routeHash("a|b", "c") == routeHash("a", "b|c") {
		t.Fatal("ambiguous record identity framing")
	}
	for _, pair := range [][2]string{{"a", "id"}, {"b", "id"}, {"ténant|", "id'\n☃"}} {
		key := routeHash(pair[0], pair[1])
		s := hex.EncodeToString(key[:])
		prefix := ""
		for i := 0; i <= 256; i++ {
			lo, hi, err := routeBounds(prefix)
			if err != nil || s < lo || s >= hi || !routeMatches(prefix, key) {
				t.Fatal("prefix boundary mismatch", i, lo, hi, err)
			}
			if i < 256 {
				if (key[i/8]>>uint(7-i%8))&1 == 0 {
					prefix += "0"
				} else {
					prefix += "1"
				}
			}
		}
	}
	for _, p := range []string{"2", "01;DROP", strings.Repeat("0", 257)} {
		if _, _, err := routeBounds(p); err == nil {
			t.Fatal("invalid prefix accepted")
		}
	}
	lo, hi, _ := routeBounds("")
	if lo != strings.Repeat("0", 64) || hi != "g" {
		t.Fatal("root does not cover full hash space")
	}
}

func TestRouteShardBudgetsAndCompleteness(t *testing.T) {
	f := FileEvidence{DataFiles: 2, Bytes: 1000, Records: 2048, Manifests: 2, Snapshots: 2}
	v := shardView{Schema: "dq_123_receipt", Raw: 1, Items: 2, SourceRaw: 1, Definition: receiptProjectionVersion, Parents: 2048, Elements: 4096, RawFiles: f, ItemFiles: f}
	if err := v.admissible(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*shardView){func(v *shardView) { v.Parents++ }, func(v *shardView) { v.Elements++ }, func(v *shardView) { v.RawFiles.Bytes = (8 << 20) + 1 }, func(v *shardView) { v.ItemFiles.DataFiles = 33 }, func(v *shardView) { v.RawFiles.Manifests = 33 }, func(v *shardView) { v.RawFiles.Snapshots = 33 }} {
		q := v
		mutate(&q)
		if !errors.Is(q.admissible(), errShardBudget) {
			t.Fatal("unbounded shard accepted")
		}
	}
	for _, mutate := range []func(*shardView){func(v *shardView) { v.Raw = 0 }, func(v *shardView) { v.Items = 0 }, func(v *shardView) { v.SourceRaw = 3 }, func(v *shardView) { v.Definition = "unknown" }, func(v *shardView) { v.Schema = "user.sql" }, func(v *shardView) { v.ItemFiles = FileEvidence{} }} {
		q := v
		mutate(&q)
		if q.admissible() == nil {
			t.Fatal("unverified view accepted")
		}
	}
}

func TestRouteFixtureLeavesCoverRightHalfWithoutOverlap(t *testing.T) {
	prefixes := rightPrefixes()
	if len(prefixes) != 15 {
		t.Fatal(prefixes)
	}
	for i, p := range prefixes {
		if !strings.HasPrefix(p, "1") {
			t.Fatal("hot range invaded")
		}
		for j, q := range prefixes {
			if i != j && strings.HasPrefix(p, q) {
				t.Fatal("overlapping ranges", p, q)
			}
		}
	}
	for i := 128; i < 256; i++ {
		var key [32]byte
		key[0] = byte(i)
		matches := 0
		for _, p := range prefixes {
			if routeMatches(p, key) {
				matches++
			}
		}
		if matches != 1 {
			t.Fatal("routing gap or overlap", i)
		}
	}
}
