package collectionapi

import (
	"net/http"
	"net/url"
	"strings"
)

// AdmissionClass describes resource isolation, not authorization. Unknown routes
// and potentially expensive work use the query lane. The host authenticates first.
type AdmissionClass uint8

const (
	AdmissionQuery AdmissionClass = iota
	AdmissionWrite
	AdmissionControl
)

func (s *Server) AdmissionClass(r *http.Request) AdmissionClass {
	_, pattern := s.mux.Handler(r)
	const base = "/v2/collections/{collection}"
	switch pattern {
	case "POST " + base + "/records/{record}/operations",
		"PUT " + base + "/records/{record}", "DELETE " + base + "/records/{record}":
		return AdmissionWrite
	case "GET " + base + "/records/{record}/operations/{operation}",
		"GET " + base + "/tags", "PUT " + base + "/tags",
		"POST " + base + "/schema", "POST " + base + "/fields/search",
		"POST /v2/collections/search", "POST /v2/descriptions/search",
		"GET /v2/descriptions/{id}", "POST /v2/relationships/search",
		"GET /v2/relationships/{id}":
		return AdmissionControl
	case "POST " + base + "/queries/pages/{action}", "POST " + base + "/queries/snapshots/{action}":
		// Decode one escaped segment, exactly as ServeMux does. Splitting Path
		// would misclassify an action containing an encoded slash as "close".
		path := r.URL.EscapedPath()
		action, err := url.PathUnescape(path[strings.LastIndexByte(path, '/')+1:])
		if err == nil && action == "close" {
			return AdmissionControl
		}
	}
	return AdmissionQuery
}
