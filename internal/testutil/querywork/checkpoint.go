package querywork

import (
	"encoding/json"
	"fmt"
	"regexp"
)

// CompleteCostRung identifies immutable fixture work, not query authority.
// A resumed runner still verifies raw identity and the actual paired file proof.
type CompleteCostRung struct {
	Copies    int64  `json:"copies"`
	Namespace string `json:"namespace"`
	Proof     string `json:"proof,omitempty"`
	QueryArms int    `json:"query_arms"`
}

// CompleteCostCheckpoint accepts only the interrupted three-rung protocol:
// two fully measured rungs and one unmeasured rung. Partial/failed query arms
// cannot be skipped or replaced by a continuation.
func CompleteCostCheckpoint(wire []byte) ([]CompleteCostRung, error) {
	var rungs []CompleteCostRung
	if err := json.Unmarshal(wire, &rungs); err != nil {
		return nil, err
	}
	if len(rungs) != 3 {
		return nil, fmt.Errorf("checkpoint requires three retained rungs")
	}
	names := map[string]bool{}
	for i, copies := range []int64{8192, 32768, 131072} {
		r := rungs[i]
		if r.Copies != copies || !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(r.Namespace) || names[r.Namespace] {
			return nil, fmt.Errorf("invalid checkpoint rung %d", i)
		}
		names[r.Namespace] = true
		if i < 2 {
			if r.QueryArms != 36 || !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(r.Proof) {
				return nil, fmt.Errorf("incomplete checkpoint rung %d", i)
			}
		} else if r.QueryArms != 0 || r.Proof != "" {
			return nil, fmt.Errorf("final rung must be unmeasured")
		}
	}
	return rungs, nil
}
