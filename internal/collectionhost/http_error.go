package collectionhost

import (
	"regexp"
	"strings"
)

var duckDBHTTPStatus = regexp.MustCompile(`\(HTTP ([1-5][0-9]{2})\)`)

// Only fixed allowlisted labels and a three-digit response status leave the
// engine error. Never emit its URL, query string, signed headers or raw body.
func duckDBHTTPErrorClass(message string) string {
	class := "duckdb_http"
	if match := duckDBHTTPStatus.FindStringSubmatch(message); len(match) == 2 {
		class += "_" + match[1]
	}
	for _, method := range []string{"GET", "HEAD", "PUT", "POST", "DELETE", "PATCH"} {
		if strings.Contains(message, "HTTP "+method+" error") {
			class += "_" + strings.ToLower(method)
			break
		}
	}
	for _, code := range []struct{ wire, label string }{
		{"ExpiredToken", "expired_token"}, {"InvalidToken", "invalid_token"},
		{"AccessDenied", "access_denied"}, {"SignatureDoesNotMatch", "signature_mismatch"},
		{"RequestTimeout", "request_timeout"}, {"SlowDown", "slow_down"},
	} {
		if strings.Contains(message, "<Code>"+code.wire+"</Code>") {
			return class + "_" + code.label
		}
	}
	return class
}
