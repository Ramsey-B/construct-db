package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os/exec"
	"path/filepath"
)

// CountSummaryCheckpointStore stores completed, source-bound collection units.
// Restore must install a complete private directory atomically or return a miss;
// neither method establishes query authority. The builder always deep-verifies
// restored Parquet and compares the source/input proofs before reuse.
type CountSummaryCheckpointStore interface {
	Restore(context.Context, string, string) (bool, error)
	Save(context.Context, string, string) error
}

type countSummaryCheckpointCommand struct {
	binary string
	env    []string
	prefix string
}

// NewCountSummaryCheckpointCommand keeps SDK/storage dependencies in the existing
// isolated lake adapter. Prefix and credentials are host-owned, never model input.
func NewCountSummaryCheckpointCommand(c MaintenanceCommandConfig, prefix string) (CountSummaryCheckpointStore, error) {
	if c.Binary == "" || prefix == "" {
		return nil, ErrEvidence
	}
	return &countSummaryCheckpointCommand{binary: c.Binary, env: append([]string(nil), c.Env...), prefix: prefix}, nil
}

func countSummaryCheckpointKey(sourceProof, inputProof string) string {
	digest := sha256.Sum256([]byte(countSummaryPlanVersion + "\x00" + sourceProof + "\x00" + inputProof))
	return hex.EncodeToString(digest[:])
}

func (c *countSummaryCheckpointCommand) run(ctx context.Context, action, key, dir string) (bool, error) {
	if len(key) != 64 || !filepath.IsAbs(dir) {
		return false, ErrEvidence
	}
	wire, err := json.Marshal(struct {
		Action, Prefix, Key, Directory string
	}{action, c.prefix, key, dir})
	if err != nil {
		return false, err
	}
	cmd := exec.CommandContext(ctx, c.binary, "-count-summary-checkpoint")
	cmd.Env = append([]string(nil), c.env...)
	cmd.Stdin = bytes.NewReader(wire)
	stdout, stderr := &maintenanceOutput{limit: 4096}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err = cmd.Run(); err != nil {
		// SDK errors can contain bucket paths. Do not forward child stderr into
		// logs; stage classification and the process error are sufficient here.
		return false, withBackgroundStage("count_summary_checkpoint_"+action, errors.Join(err, ctx.Err()))
	}
	var result struct {
		Key   string
		Found bool
	}
	if json.Unmarshal(stdout.Bytes(), &result) != nil || result.Key != key || action == "save" && !result.Found {
		return false, ErrEvidence
	}
	return result.Found, nil
}

func (c *countSummaryCheckpointCommand) Restore(ctx context.Context, key, dir string) (bool, error) {
	return c.run(ctx, "restore", key, dir)
}

func (c *countSummaryCheckpointCommand) Save(ctx context.Context, key, dir string) error {
	_, err := c.run(ctx, "save", key, dir)
	return err
}
