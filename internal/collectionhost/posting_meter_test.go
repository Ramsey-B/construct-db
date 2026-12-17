package collectionhost

import (
	"sync/atomic"

	"jsonstorage/internal/lakerecords"
)

// Serial HTTP checks measure the complete lookup (control/capture, connection,
// Iceberg metadata and posting scan). This is latency, not byte accounting.
type postingReadMeter struct {
	lookups, admitted, lookupNS, joinLookups, joinAdmitted atomic.Int64
	work                                                   queryWorkMeter
}

type postingReadSample struct{ lookups, admitted, lookupNS, joinLookups, joinAdmitted int64 }

func (m *postingReadMeter) snapshot() postingReadSample {
	return postingReadSample{m.lookups.Load(), m.admitted.Load(), m.lookupNS.Load(), m.joinLookups.Load(), m.joinAdmitted.Load()}
}
func (s postingReadSample) minus(b postingReadSample) postingReadSample {
	return postingReadSample{s.lookups - b.lookups, s.admitted - b.admitted, s.lookupNS - b.lookupNS, s.joinLookups - b.joinLookups, s.joinAdmitted - b.joinAdmitted}
}
func (m *postingReadMeter) observe(e lakerecords.QueryPhaseEvent) {
	if e.Phase == "posting_lookup" && e.End {
		m.lookups.Add(1)
		m.lookupNS.Add(int64(e.Elapsed))
	}
	if e.Phase == "posting_selection_admitted" && e.End {
		m.admitted.Add(1)
	}
	if e.Phase == "posting_join_lookup" && e.End {
		m.joinLookups.Add(1)
	}
	if e.Phase == "posting_join_selection_admitted" && e.End {
		m.joinAdmitted.Add(1)
	}
}
