package collectionapi

import (
	"context"
	"jsonstorage/internal/jsonprofile"
	"net/http"
	"strings"
	"testing"
)

type automaticFake struct{ calls int }

func (a *automaticFake) ExecuteAutomatic(context.Context, jsonprofile.Collection, AutomaticQuery) (AutomaticResult, error) {
	a.calls++
	return AutomaticResult{}, nil
}
func TestAutomaticEnvelope(t *testing.T) {
	p := &fakePorts{}
	a := &automaticFake{}
	s, _ := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "t", nil }, Options{Automatic: a})
	body := `{"definition":{"left":{"collection":"a","generation":1},"right":{"collection":"b","generation":1},"pairs":[{"left":"x","right":"y","type":"string"}]},"plan":{"collection":"a","output":"left","mode":"count"},"limits":{"rows":1,"bytes":100}}`
	path := "/v2/collections/a/queries/automatic"
	if w := request(s, "POST", path, body, nil); w.Code != 200 || a.calls != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, bad := range []string{strings.Replace(body, `"definition":`, `"scope":"admin","definition":`, 1), strings.Replace(body, `"mode":"count"`, `"mode":"count","sql":"drop"`, 1), strings.Replace(body, `"mode":"count"`, `"mode":"count","relation":"revoked"`, 1), strings.Replace(body, `"generation":1`, `"Generation":1`, 1), strings.Replace(body, `"rows":1`, `"rows":0`, 1)} {
		before := a.calls
		if w := request(s, "POST", path, bad, nil); w.Code != 400 || a.calls != before {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
