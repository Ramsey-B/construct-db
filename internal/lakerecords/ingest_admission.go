package lakerecords

import (
	"context"
	"errors"

	"jsonstorage/internal/ingest"
	"jsonstorage/internal/jsonprofile"
)

// IngestRecords is the admission port used by internal/ingest. Tokens come from
// IssueOperation. Submit rejects a token this authority did not sign.
func IngestRecords(a *Admission) ingest.Records {
	return ingestAdmission{a}
}

type ingestAdmission struct {
	a *Admission
}

func (r ingestAdmission) Issue(ctx context.Context, key jsonprofile.RecordKey) (string, error) {
	op, err := r.a.IssueOperation(ctx, key)
	return op, admitErr(err)
}

func (r ingestAdmission) Submit(ctx context.Context, batch []ingest.RecordWrite) error {
	if len(batch) == 0 {
		return nil
	}
	writes := make([]Write, len(batch))
	for i, item := range batch {
		raw := item.Raw
		if item.Deleted {
			raw = nil
		}
		writes[i] = Write{Key: item.Key, OperationID: item.OperationID, Raw: raw, Delete: item.Deleted}
	}
	_, err := r.a.Submit(ctx, writes)
	return admitErr(err)
}

func admitErr(err error) error {
	if errors.Is(err, ErrBackpressure) {
		return ingest.ErrBackpressure
	}
	return err
}
