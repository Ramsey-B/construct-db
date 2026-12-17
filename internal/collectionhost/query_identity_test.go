package collectionhost

import "testing"

func TestQueryIdentityConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		vars map[string]string
		bad  bool
	}{
		{"guarded compatibility", nil, false},
		{"separate", map[string]string{"LAKE_QUERY_S3_ACCESS_KEY": "reader", "LAKE_QUERY_S3_SECRET_KEY": "reader-secret", "COLLECTION_TRINO_QUERY_USER": "constructdb_reader"}, false},
		{"missing secret", map[string]string{"LAKE_QUERY_S3_ACCESS_KEY": "reader"}, true},
		{"missing key", map[string]string{"LAKE_QUERY_S3_SECRET_KEY": "reader-secret"}, true},
		{"writer reused", map[string]string{"LAKE_QUERY_S3_ACCESS_KEY": "writer", "LAKE_QUERY_S3_SECRET_KEY": "reader-secret"}, true},
		{"invalid user", map[string]string{"COLLECTION_TRINO_QUERY_USER": "reader\n"}, true},
		{"writer user", map[string]string{"COLLECTION_TRINO_QUERY_USER": "qualification"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := map[string]string{"COLLECTION_API_TOKEN": testToken, "LAKE_CONTROL_DSN": "local", "LAKE_S3_ACCESS_KEY": "writer", "LAKE_S3_SECRET_KEY": "writer-secret"}
			for k, v := range tc.vars {
				base[k] = v
			}
			_, err := FromEnv(func(k string) string { return base[k] })
			if (err != nil) != tc.bad {
				t.Fatal(err)
			}
		})
	}
}
