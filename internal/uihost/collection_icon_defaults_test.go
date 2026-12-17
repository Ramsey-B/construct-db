package uihost

import "testing"

func TestCollectionIconDefaultsRejectInvalidModelOutput(t *testing.T) {
	for _, raw := range []string{`{"icons":["invented"]}`, `{"icons":["alert","device"]}`, `{"icons":null}`, `{"icons":[1]}`, `not json`} {
		if _, ok := parseCollectionIconDefaults([]byte(raw), 1); ok {
			t.Fatalf("accepted invalid model output: %s", raw)
		}
	}
	icons, ok := parseCollectionIconDefaults([]byte(`{"icons":["alert","database"]}`), 2)
	if !ok || icons[0] != "alert" || icons[1] != "database" {
		t.Fatal("valid ordered icon choices rejected")
	}
}
