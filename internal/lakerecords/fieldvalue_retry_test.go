package lakerecords

import (
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

func TestFieldValueRetryDelayWaitsForSchemaDependency(t *testing.T) {
	for _, dependency := range []error{schemacatalog.ErrNotFound, schemacatalog.ErrNotReady} {
		err := errors.Join(errors.New("schema enrollment"), dependency)
		if got := fieldValueRetryDelay(err); got != time.Minute {
			t.Fatalf("fieldValueRetryDelay() = %s, want %s", got, time.Minute)
		}
	}
}
