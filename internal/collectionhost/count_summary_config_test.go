package collectionhost

import "testing"

func TestCountSummaryCheckpointConfiguration(t *testing.T) {
	if envConfig(t, nil).CountSummaryBucketCheckpoints {
		t.Fatal("checkpoint retention must remain opt-in until reclamation is qualified")
	}
	if !envConfig(t, map[string]string{"COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS": "true"}).CountSummaryBucketCheckpoints {
		t.Fatal("bucket checkpoint option ignored")
	}
	if _, err := FromEnv(func(key string) string {
		if key == "COLLECTION_COUNT_SUMMARY_BUCKET_CHECKPOINTS" {
			return "sometimes"
		}
		return ""
	}); err == nil {
		t.Fatal("invalid checkpoint option accepted")
	}
}
