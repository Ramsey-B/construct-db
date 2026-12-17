package authority

import (
	"errors"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// ErrLakeUnusable requires abandoning this native engine, not retrying a batch
// on the same connection. It does not authorize ownership takeover, automatic
// restart, or acknowledgment of a possibly committed publication.
var ErrLakeUnusable = errors.New("native lake engine is unusable")

func publicationErrorCode(err error) string {
	if err == nil {
		return ""
	}
	if unusableLakeError(err) {
		return "native_engine_unusable"
	}
	if errors.Is(err, ErrFenced) || errors.Is(err, ErrInvariant) || errors.Is(err, ErrInvalid) {
		return "publication_terminal"
	}
	return "publication_retry"
}

// Inspect typed driver errors, including nested joins. Never classify arbitrary
// payload text by searching for words such as "fatal" or log native diagnostics
// that may contain credentials/SQL. Internal failures are terminal conservatively.
func unusableLakeError(err error) bool {
	if errors.Is(err, ErrLakeUnusable) {
		return true
	}
	if native, ok := err.(*duckdb.Error); ok && native != nil {
		return native.Type == duckdb.ErrorTypeFatal || native.Type == duckdb.ErrorTypeInternal
	}
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			if unusableLakeError(inner) {
				return true
			}
		}
	case interface{ Unwrap() error }:
		return unusableLakeError(e.Unwrap())
	}
	return false
}
