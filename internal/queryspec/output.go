package queryspec

import "encoding/json"

// Output is backend-independent answer data. Snapshot receipts, execution
// authority and pagination belong to the host, not the SQL result decoder.
type Output struct {
	Count   int64    `json:"count"`
	Sum     *string  `json:"sum,omitempty"`
	Records []Record `json:"records,omitempty"`
	Groups  []Group  `json:"groups,omitempty"`
}

type Record struct {
	ID  string `json:"id"`
	Raw string `json:"raw"`
}

// Integer keys remain raw JSON, never float64; null and missing stay distinct.
type GroupKey struct {
	Type  string          `json:"type"`
	State string          `json:"state"`
	Value json.RawMessage `json:"value"`
}

type Group struct {
	Keys  []GroupKey `json:"keys"`
	Count int64      `json:"count"`
	Sum   *string    `json:"sum,omitempty"`
}
