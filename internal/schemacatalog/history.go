package schemacatalog

import (
	"context"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
)

var ErrHistoryExpired = errors.New("retained schema unavailable or expired")

// History retains one immutable indexed generation shared by all its readers,
// not a full schema per query. Retain requires that revision to still be current;
// reads never substitute current metadata. A zero deadline requests a five-minute
// store-clock deadline. A supplied deadline is an upper bound: an implementation
// may shorten it to keep its five-minute store-clock bound after clock rollback.
// Callers must carry the returned deadline forward and publish the earliest one.
// Search/Lookup have the same bounded contracts as Reader. Reads never renew TTL.
type History interface {
	RetainGeneration(context.Context, jsonprofile.Collection, int64, time.Time) (Generation, time.Time, error)
	SearchGeneration(context.Context, jsonprofile.Collection, Search) (Page, error)
	LookupGeneration(context.Context, jsonprofile.Collection, int64, []string) (Generation, error)
	PruneGenerations(context.Context, int) error
}
