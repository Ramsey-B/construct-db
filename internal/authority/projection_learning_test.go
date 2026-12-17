package authority

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/records"
)

func TestProjectionDescriptorAndFingerprint(t *testing.T) {
	docs := []records.SampleRecord{{ID: "b", Revision: 1, Data: json.RawMessage(`{"n":2}`)}, {ID: "a", Revision: 3, Data: json.RawMessage(`{"n":1}`)}}
	path := []records.Segment{{Key: "*"}, {Array: true}, {Key: "a/b~"}}
	key, body, err := describeProjection("t", docs, path)
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := describeProjection("t", []records.SampleRecord{docs[1], docs[0]}, path)
	if err != nil || key != other {
		t.Fatal("record ordering changed stable projection identity", err)
	}
	if strings.Contains(string(body), `"revision"`) || strings.Contains(string(body), `"data"`) {
		t.Fatal("descriptor contains content rather than scope/path")
	}
	if k, _, _ := describeProjection("other", docs, path); k == key {
		t.Fatal("tenant collision")
	}
	if k, _, _ := describeProjection("t", docs, []records.Segment{{Array: true}, {Key: "*"}, {Key: "a/b~"}}); k == key {
		t.Fatal("literal key conflated with array traversal")
	}
	fingerprint := projectionFingerprint(docs)
	docs[0].Revision++
	if projectionFingerprint(docs) == fingerprint {
		t.Fatal("replacement did not invalidate coverage")
	}
	if k, _, _ := describeProjection("t", docs, path); k != key {
		t.Fatal("replacement fragmented stable demand")
	}
	if _, _, err := describeProjection("t", []records.SampleRecord{docs[0], docs[0]}, path); err == nil {
		t.Fatal("duplicate IDs accepted")
	}
}

func TestProjectionLearningConfigBounds(t *testing.T) {
	for _, change := range []func(*LearningConfig){func(c *LearningConfig) { c.MaxEntries = 65 }, func(c *LearningConfig) { c.MaxTenantEntries = 17 }, func(c *LearningConfig) { c.MaxActiveBytes = 33 << 20 }, func(c *LearningConfig) { c.MinUses = 1 }, func(c *LearningConfig) { c.MinAge = 0 }, func(c *LearningConfig) { c.Cooldown = 0 }, func(c *LearningConfig) { c.IdleTTL = time.Millisecond }, func(c *LearningConfig) { c.TelemetryTimeout = 2 * time.Second }} {
		c := DefaultLearningConfig()
		change(&c)
		if _, err := OpenProjectionLearning(context.Background(), &Store{}, c); err != ErrInvalid {
			t.Fatal("unbounded learning policy accepted", c, err)
		}
	}
}
