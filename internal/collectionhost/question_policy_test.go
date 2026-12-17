package collectionhost

import "testing"

func TestQuestionPolicyConfiguration(t *testing.T) {
	c := envConfig(t, nil)
	if c.Questions.MaxCollections != 8 || c.Questions.DiscoveryCalls != 12 || c.Questions.DefaultRows != 100 || c.Questions.DefaultBytes != 1<<20 {
		t.Fatal(c.Questions)
	}
	c = envConfig(t, map[string]string{"COLLECTION_QUESTION_MAX_COLLECTIONS": "5", "COLLECTION_QUESTION_DISCOVERY_CALLS": "9", "COLLECTION_QUESTION_DEFAULT_ROWS": "20", "COLLECTION_QUESTION_DEFAULT_BYTES": "4096", "COLLECTION_QUESTION_MAX_ROWS": "50", "COLLECTION_QUESTION_MAX_BYTES": "8192"})
	if c.Questions.MaxCollections != 5 || c.Questions.DiscoveryCalls != 9 || c.Questions.DefaultRows != 20 || c.Questions.MaxRows != 50 || c.Questions.DefaultBytes != 4096 || c.Questions.MaxBytes != 8192 {
		t.Fatal(c.Questions)
	}
	if wider := envConfig(t, map[string]string{"COLLECTION_QUESTION_MAX_COLLECTIONS": "16"}); wider.Questions.MaxCollections != 16 {
		t.Fatal("wide capability was not configured")
	}
	for key, value := range map[string]string{"COLLECTION_QUESTION_MAX_COLLECTIONS": "17", "COLLECTION_QUESTION_DISCOVERY_CALLS": "33", "COLLECTION_QUESTION_DEFAULT_ROWS": "1001", "COLLECTION_QUESTION_DEFAULT_BYTES": "0", "COLLECTION_QUESTION_MAX_ROWS": "abc", "COLLECTION_QUESTION_MAX_BYTES": "-1"} {
		_, err := FromEnv(func(k string) string {
			if k == key {
				return value
			}
			switch k {
			case "COLLECTION_API_TOKEN":
				return testToken
			case "LAKE_CONTROL_DSN", "LAKE_S3_ACCESS_KEY", "LAKE_S3_SECRET_KEY":
				return "fixture"
			}
			return ""
		})
		if err == nil {
			t.Fatal("invalid deployment setting accepted", key)
		}
	}
}
