package collectionapi

import (
	"net/http/httptest"
	"testing"
)

func TestAdmissionUsesMatchedRoutes(t *testing.T) {
	s := server(t, &fakePorts{})
	for _, tc := range []struct {
		method, path string
		want         AdmissionClass
	}{
		{"POST", "/v2/collections/c/records/r/operations", AdmissionWrite},
		{"PUT", "/v2/collections/c/records/r", AdmissionWrite},
		{"DELETE", "/v2/collections/c/records/r", AdmissionWrite},
		{"GET", "/v2/collections/c/records/r", AdmissionQuery},
		{"GET", "/v2/collections/c/records/r/operations/op", AdmissionControl},
		{"POST", "/v2/collections/c/schema", AdmissionControl},
		{"POST", "/v2/collections/c/fields/search", AdmissionControl},
		{"POST", "/v2/collections/c/queries/pages/close", AdmissionControl},
		{"POST", "/v2/collections/c/queries/snapshots/cl%6fse", AdmissionControl},
		{"POST", "/v2/collections/c/queries/snapshots/x%2fclose", AdmissionQuery},
		{"POST", "/v2/collections/c/queries/snapshots/execute", AdmissionQuery},
		{"POST", "/v2/collections/c/queries/pages/continue", AdmissionQuery},
		{"POST", "/v2/collections/c/relationships/validate", AdmissionQuery},
		{"POST", "/v2/questions", AdmissionQuery},
		{"GET", "/v2/collections/c/queries/pages/close", AdmissionQuery},
		{"POST", "/unknown/close", AdmissionQuery},
		{"PUT", "/v2/collections/c/queries/execute", AdmissionQuery},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			if got := s.AdmissionClass(httptest.NewRequest(tc.method, tc.path, nil)); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}
