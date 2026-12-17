package distributed

import (
	"fmt"
	"strings"
	"testing"
)

func TestPruningBackgroundBoundsAndOverlappingKeys(t *testing.T) {
	for _, n := range []int{0, -1, 65537} {
		if _, err := pruningBackground(n); err == nil {
			t.Fatal("unbounded fixture", n)
		}
	}
	for _, n := range pruningSizes {
		s, err := pruningBackground(n)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(s, fmt.Sprintf("WHERE n<=%d", n)) || !strings.Contains(s, "sequence(0,4095)") {
			t.Fatal("fixture not bounded", s)
		}
		seen := map[string]bool{}
		below, between, above := false, false, false
		for i := 1; i <= n; i++ {
			id := fmt.Sprintf("p-%010d", (int64(i)*15485863)%1000000007)
			if seen[id] || id == pruningID1 || id == pruningID2 {
				t.Fatal("collision in deterministic fixture", id)
			}
			seen[id] = true
			below = below || id < pruningID1
			between = between || (id > pruningID1 && id < pruningID2)
			above = above || id > pruningID2
		}
		if !below || !between || !above {
			t.Fatal("background does not overlap target range", n)
		}
	}
}

func TestPruningOracleContainsTenantTrapAndDuplicateElements(t *testing.T) {
	s := pruningSeed(4096)
	if !strings.Contains(s, "'data','b',"+quote(pruningID1)) || strings.Count(s, `{"name":"tool","version":"1"}`) != 2 || !strings.Contains(s, `{"name":"other","version":"3"}`) {
		t.Fatal("missing correctness traps", s)
	}
}
