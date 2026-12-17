package schemacatalog

import (
	"context"
	"errors"
	"time"
)

// A queued refresh claim has a finite lease-backed deadline. Do not begin a new
// bucket page when too little time remains to read, profile and checkpoint it;
// cancellation would discard that page and repeat the same I/O next claim.
const minimumInferencePageBudget = 15 * time.Second

// errInferencePageBudget distinguishes an intentional lease yield from the
// ordinary ErrPending checkpoints that a retained claim should keep advancing.
// It still matches ErrPending so the queue leaves the work eligible without
// treating the yield as a failure.
var errInferencePageBudget = errors.New("schema inference page budget exhausted")

func inferencePageYield() error {
	return errors.Join(ErrPending, errInferencePageBudget)
}

func inferencePageReady(ctx context.Context) bool {
	deadline, bounded := ctx.Deadline()
	return !bounded || time.Until(deadline) >= minimumInferencePageBudget
}
