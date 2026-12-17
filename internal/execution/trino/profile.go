package trino

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

// Diagnostic data only, never evidence authorizing a write/retry. Query history
// may expire. Missing metrics fail qualification instead of becoming zero cost.
type ProfileStats struct {
	PlanningTime              string `json:"planningTime"`
	AnalysisTime              string `json:"analysisTime"`
	PhysicalInputPositions    int64  `json:"physicalInputPositions"`
	PhysicalInputDataSize     string `json:"physicalInputDataSize"`
	PeakUserMemoryReservation string `json:"peakUserMemoryReservation"`
	SpilledDataSize           string `json:"spilledDataSize"`
	TotalCPUTime              string `json:"totalCpuTime"`
	TotalTasks                int    `json:"totalTasks"`
	TotalDrivers              int    `json:"totalDrivers"`
}
type Profile struct {
	Stats              ProfileStats      `json:"stats"`
	StageCount         int               `json:"stage_count"`
	SplitSourceMetrics []json.RawMessage `json:"split_source_metrics"`
}
type profileStages struct {
	OutputStageID string `json:"outputStageId"`
	Stages        []struct {
		ID    string `json:"stageId"`
		Stats struct {
			SplitSourceMetrics json.RawMessage `json:"splitSourceMetrics"`
		} `json:"stageStats"`
	} `json:"stages"`
}

func (c *Client) Profile(ctx context.Context, id string) (Profile, error) {
	// pruned=true removes child stages and would undercount the plan graph.
	// The same 2-MiB response budget still applies; oversize is not a zero cost.
	info, err := c.queryInfoWithPruning(ctx, id, false)
	if err != nil {
		return Profile{}, err
	}
	return checkedProfile(info)
}
func checkedProfile(info queryStateInfo) (out Profile, err error) {
	if info.Pruned || info.State != "FINISHED" || info.QueryStats == nil || info.QueryStats.PlanningTime == "" || info.Stages == nil || len(info.Stages.Stages) == 0 || len(info.Stages.Stages) > 256 {
		return out, errors.New("finished planning diagnostics unavailable")
	}
	seen := map[string]bool{}
	for _, stage := range info.Stages.Stages {
		if !strings.HasPrefix(stage.ID, info.QueryID+".") || seen[stage.ID] {
			return Profile{}, errors.New("invalid stage diagnostics")
		}
		seen[stage.ID] = true
		if len(stage.Stats.SplitSourceMetrics) > 0 && string(stage.Stats.SplitSourceMetrics) != "null" {
			out.SplitSourceMetrics = append(out.SplitSourceMetrics, stage.Stats.SplitSourceMetrics)
		}
	}
	if !seen[info.Stages.OutputStageID] {
		return Profile{}, errors.New("missing output stage diagnostics")
	}
	out.StageCount = len(seen)
	out.Stats = *info.QueryStats
	return out, nil
}
