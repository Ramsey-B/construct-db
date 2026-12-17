package authority

import (
	"errors"
	"fmt"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

func TestPublicationErrorCode(t *testing.T) {
	for _, typ := range []duckdb.ErrorType{duckdb.ErrorTypeFatal, duckdb.ErrorTypeInternal} {
		err := &duckdb.Error{Type: typ, Msg: "synthetic private connection detail"}
		for _, wrapped := range []error{err, fmt.Errorf("publish: %w", err), errors.Join(&duckdb.Error{Type: duckdb.ErrorTypeIO}, fmt.Errorf("rollback: %w", err))} {
			if publicationErrorCode(wrapped) != "native_engine_unusable" {
				t.Fatal("fatal engine scheduled for retry")
			}
		}
	}
	for _, err := range []error{&duckdb.Error{Type: duckdb.ErrorTypeTransaction}, &duckdb.Error{Type: duckdb.ErrorTypeIO}, errors.New("payload contains FATAL Error")} {
		if publicationErrorCode(err) != "publication_retry" {
			t.Fatal("transient error or text misclassified")
		}
	}
	if publicationErrorCode(nil) != "" || publicationErrorCode(ErrLakeUnusable) != "native_engine_unusable" || publicationErrorCode(fmt.Errorf("wrapped: %w", ErrFenced)) != "publication_terminal" {
		t.Fatal("sentinel classification")
	}
}
