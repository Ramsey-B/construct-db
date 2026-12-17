package api

import (
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestHTTPDiskPressureErrors(t *testing.T) {
	for _, code := range []string{"disk_pressure", "disk_space_unavailable"} {
		w := httptest.NewRecorder()
		fail(w, &records.Error{Code: code, Message: "mutation deferred"})
		if w.Code != 503 || w.Header().Get("Retry-After") != "5" || !strings.Contains(w.Body.String(), code) {
			t.Fatal(w.Code, w.Header(), w.Body.String())
		}
	}
}
