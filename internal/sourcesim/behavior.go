package sourcesim

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var (
	errExpiredCursor = errors.New("cursor expired")
	errBadCursor     = errors.New("bad cursor")
)

func (w *World) writeFault(rw http.ResponseWriter, r *http.Request) bool {
	code, after := w.fault(r)
	if code == 0 {
		return true
	}
	status, errCode, message, retry := presentFault(r, code, after)
	if retry > 0 {
		rw.Header().Set("Retry-After", strconv.Itoa(retry))
	}
	noteQuota(rw, r, status)
	vendorError(rw, r, status, errCode, message)
	return false
}

func presentFault(r *http.Request, code, after int) (status int, errCode, message string, retry int) {
	if code == http.StatusTooManyRequests && vendorOf(r.URL.Path) == "aws" {
		return http.StatusBadRequest, "RequestLimitExceeded", "Request limit exceeded.", 0
	}
	if code == http.StatusTooManyRequests {
		retry = after
		if retry < 1 {
			retry = 1
		}
		return code, "TooManyRequests", "The request has been throttled.", retry
	}
	return code, "ServiceUnavailable", "The service is temporarily unavailable.", 0
}

func (w *World) badCursor(rw http.ResponseWriter, r *http.Request, err error) bool {
	if err == nil || (!errors.Is(err, errExpiredCursor) && !errors.Is(err, errBadCursor)) {
		return false
	}
	if errors.Is(err, errExpiredCursor) {
		if vendorOf(r.URL.Path) == "graph" {
			vendorError(rw, r, http.StatusGone, "SyncStateNotFound", "The delta or skip token has expired.")
		} else {
			vendorError(rw, r, http.StatusBadRequest, "InvalidParameter", "The cursor has expired.")
		}
		return true
	}
	vendorError(rw, r, http.StatusBadRequest, "InvalidParameter", "The cursor is not from this service.")
	return true
}

func (w *World) credential(r *http.Request) (string, bool) {
	header := r.Header.Get("Authorization")
	switch {
	case strings.HasPrefix(header, "Bearer "):
		return strings.TrimPrefix(header, "Bearer "), true
	case strings.HasPrefix(header, "SSWS ") && strings.HasPrefix(r.URL.Path, "/api/v1"):
		return strings.TrimPrefix(header, "SSWS "), true
	case strings.Contains(header, "AWS4-HMAC-SHA256") && strings.HasPrefix(r.URL.Path, "/aws"):
		const mark = "Credential="
		i := strings.Index(header, mark)
		if i < 0 {
			return "", false
		}
		rest := header[i+len(mark):]
		slash := strings.Index(rest, "/")
		if slash < 0 {
			return "", false
		}
		return rest[:slash], true
	default:
		return "", false
	}
}

func (w *World) token() http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			vendorError(rw, r, http.StatusBadRequest, "invalid_request", "The token request is not a form.")
			return
		}
		if r.Form.Get("grant_type") != "client_credentials" {
			vendorError(rw, r, http.StatusBadRequest, "unsupported_grant_type", "grant_type must be client_credentials.")
			return
		}
		secret := r.Form.Get("client_secret")
		if w.Scenario.Token != "" && secret != w.Scenario.Token {
			vendorError(rw, r, http.StatusUnauthorized, "invalid_client", "client authentication failed")
			return
		}
		issued := w.Scenario.Token
		if issued == "" {
			issued = "sim"
		}
		writeJSON(rw, http.StatusOK, map[string]any{
			"token_type": "Bearer", "expires_in": 3600, "access_token": issued,
		})
	}
}

func vendorOf(path string) string {
	switch {
	case strings.HasPrefix(path, "/aws"):
		return "aws"
	case strings.HasPrefix(path, "/api/v1"), strings.HasPrefix(path, "/oauth2/v1"):
		return "okta"
	case strings.HasPrefix(path, "/devices"), strings.HasPrefix(path, "/spotlight"), path == "/oauth2/token":
		return "falcon"
	case strings.HasPrefix(path, "/admin/"), strings.HasPrefix(path, "/compute/"), strings.HasPrefix(path, "/v1/projects"), path == "/token":
		return "google"
	default:
		return "graph"
	}
}

func vendorError(rw http.ResponseWriter, r *http.Request, status int, code, message string) {
	noteQuota(rw, r, status)
	switch vendorOf(r.URL.Path) {
	case "okta":
		writeJSON(rw, status, map[string]any{
			"errorCode": oktaCode(status), "errorSummary": message, "errorLink": oktaCode(status),
			"errorId": "oae-source-sim", "errorCauses": []any{},
		})
	case "falcon":
		writeJSON(rw, status, map[string]any{
			"errors": []any{map[string]any{"code": status, "message": message}},
			"meta":   map[string]any{"query_time": 0.01, "powered_by": "crowdstrike-api-gateway", "trace_id": "source-sim"},
		})
	case "google":
		reason, googleStatus := googleReason(status)
		writeJSON(rw, status, map[string]any{"error": map[string]any{
			"code": status, "message": message, "status": googleStatus,
			"errors": []any{map[string]string{"domain": "global", "reason": reason, "message": message}},
		}})
	case "aws":
		awsCode := code
		if status == http.StatusUnauthorized {
			awsCode = "AuthFailure"
		}
		if wantsXML(r) {
			writeAWSErrorXML(rw, status, awsCode, message)
			return
		}
		writeJSON(rw, status, map[string]any{
			"Error": map[string]string{"Code": awsCode, "Message": message}, "RequestId": "sim-request",
		})
	default:
		if strings.Contains(r.URL.Path, "/oauth2/") || strings.Contains(r.URL.Path, "/token") {
			writeJSON(rw, status, map[string]any{"error": code, "error_description": message})
			return
		}
		writeJSON(rw, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
	}
}

func oktaCode(status int) string {
	switch status {
	case http.StatusUnauthorized:
		return "E0000011"
	case http.StatusTooManyRequests:
		return "E0000047"
	case http.StatusNotFound:
		return "E0000007"
	default:
		return "E0000001"
	}
}

func googleReason(status int) (reason, name string) {
	switch status {
	case http.StatusUnauthorized:
		return "authError", "UNAUTHENTICATED"
	case http.StatusTooManyRequests:
		return "rateLimitExceeded", "RESOURCE_EXHAUSTED"
	case http.StatusNotFound:
		return "notFound", "NOT_FOUND"
	case http.StatusServiceUnavailable:
		return "backendError", "UNAVAILABLE"
	default:
		return "badRequest", "INVALID_ARGUMENT"
	}
}

func noteQuota(rw http.ResponseWriter, r *http.Request, status int) {
	if !strings.HasPrefix(r.URL.Path, "/api/v1") {
		return
	}
	remaining := "999"
	if status == http.StatusTooManyRequests {
		remaining = "0"
	}
	rw.Header().Set("X-Rate-Limit-Limit", "1000")
	rw.Header().Set("X-Rate-Limit-Remaining", remaining)
	rw.Header().Set("X-Rate-Limit-Reset", strconv.FormatInt(time.Now().Add(time.Minute).Unix(), 10))
}

func (w *World) cursor(index int64) string {
	payload := strconv.FormatInt(index, 10)
	if w.Scenario.CursorTTL != 0 {
		payload += "|" + strconv.FormatInt(time.Now().Add(w.Scenario.CursorTTL).Unix(), 10)
	}
	return base64.RawURLEncoding.EncodeToString([]byte(payload))
}

func (w *World) opaqueLink(r *http.Request, tokenName string, next int64, limitName string, limit int64) string {
	values := url.Values{}
	values.Set(tokenName, w.cursor(next))
	values.Set(limitName, strconv.FormatInt(limit, 10))
	return "http://" + r.Host + r.URL.Path + "?" + values.Encode()
}

func (w *World) takeCursor(r *http.Request, tokenName, limitName string, fallback int64) (int64, int64, error) {
	limit := queryInt(r, limitName, fallback)
	if limit < 1 || limit > 999 {
		limit = fallback
	}
	raw := r.URL.Query().Get(tokenName)
	if raw == "" {
		return 0, limit, nil
	}
	start, err := decodeCursorErr(raw)
	return start, limit, err
}

func decodeCursorErr(token string) (int64, error) {
	if token == "" {
		return 0, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, err
	}
	payload := string(decoded)
	if cut := strings.LastIndex(payload, "|"); cut >= 0 {
		expire, expErr := strconv.ParseInt(payload[cut+1:], 10, 64)
		if expErr != nil {
			return 0, expErr
		}
		if time.Now().Unix() > expire {
			return 0, errExpiredCursor
		}
		payload = payload[:cut]
	}
	n, err := strconv.ParseInt(payload, 10, 64)
	if err != nil || n < 0 {
		return 0, errBadCursor
	}
	return n, nil
}

func (w *World) generation(rw http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		var body struct {
			Generation int64 `json:"generation"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || body.Generation < 0 {
			vendorError(rw, r, http.StatusBadRequest, "invalid", "generation must be a non-negative integer")
			return
		}
		w.SetGeneration(body.Generation)
	}
	writeJSON(rw, http.StatusOK, map[string]any{"generation": w.Scenario.Generation})
}

func (w *World) delta(collection, context string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if !w.authorize(rw, r) || !w.writeFault(rw, r) {
			return
		}
		if raw := r.URL.Query().Get("$deltatoken"); raw != "" {
			w.deltaChanges(rw, r, collection, context, raw)
			return
		}
		start, limit, _, err := pageQuery(r)
		if w.badCursor(rw, r, err) {
			return
		}
		page, err := w.Page(collection, start, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "Request_UnsupportedQuery", err.Error())
			return
		}
		if collection == collectionUsers {
			page.Value = projectRecords(page.Value, r.URL.Query().Get("$select"), graphUserDefaults)
		}
		body := map[string]any{
			"@odata.context": "https://graph.microsoft.com/v1.0/$metadata#" + context,
			"value":          page.Value,
		}
		if page.More {
			body["@odata.nextLink"] = w.nextLink(r, page.Next, limit, false)
			writeJSON(rw, http.StatusOK, body)
			return
		}
		body["@odata.deltaLink"] = w.deltaLink(r, w.Scenario.Generation)
		writeJSON(rw, http.StatusOK, body)
	}
}

func (w *World) deltaChanges(rw http.ResponseWriter, r *http.Request, collection, context, token string) {
	generation, err := decodeCursorErr(token)
	if w.badCursor(rw, r, err) {
		return
	}
	value := []any{}
	if generation != w.Scenario.Generation {
		value = w.removedRecords(collection)
	}
	writeJSON(rw, http.StatusOK, map[string]any{
		"@odata.context":   "https://graph.microsoft.com/v1.0/$metadata#" + context,
		"value":            value,
		"@odata.deltaLink": w.deltaLink(r, w.Scenario.Generation),
	})
}

func (w *World) deltaLink(r *http.Request, generation int64) string {
	return "http://" + r.Host + r.URL.Path + "?$deltatoken=" + w.cursor(generation)
}

func (w *World) removedRecords(collection string) []any {
	var out []any
	for i := int64(0); i < w.span(collection); i++ {
		if !w.removed(i) {
			continue
		}
		item, ok := w.materialize(collection, i)
		if !ok {
			continue
		}
		id := asMap(item)["id"]
		out = append(out, map[string]any{"id": id, "@removed": map[string]string{"reason": "deleted"}})
	}
	if out == nil {
		out = []any{}
	}
	return out
}

func (w *World) batch(rw http.ResponseWriter, r *http.Request) {
	if !w.authorize(rw, r) || !w.writeFault(rw, r) {
		return
	}
	var body struct {
		Requests []struct {
			ID     string `json:"id"`
			Method string `json:"method"`
			URL    string `json:"url"`
		} `json:"requests"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		vendorError(rw, r, http.StatusBadRequest, "Request_BadRequest", "The batch body is not JSON.")
		return
	}
	if len(body.Requests) == 0 || len(body.Requests) > 20 {
		vendorError(rw, r, http.StatusBadRequest, "Request_UnsupportedQuery", "A batch contains 1 to 20 requests.")
		return
	}
	mux := w.Handler()
	responses := make([]any, 0, len(body.Requests))
	for i, part := range body.Requests {
		if strings.Contains(part.URL, "$batch") || !strings.EqualFold(part.Method, http.MethodGet) {
			responses = append(responses, batchPart(part.ID, http.StatusBadRequest, map[string]any{
				"error": map[string]string{"code": "Request_BadRequest", "message": "Only GET requests are batched here."},
			}))
			continue
		}
		if i%5 == 4 {
			responses = append(responses, batchPart(part.ID, http.StatusTooManyRequests, map[string]any{
				"error": map[string]string{"code": "TooManyRequests", "message": "The request has been throttled."},
			}))
			continue
		}
		target := part.URL
		if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
			if cut := strings.Index(target, "/v1.0/"); cut >= 0 {
				target = target[cut:]
			}
		}
		if !strings.HasPrefix(target, "/v1.0/") {
			target = "/v1.0/" + strings.TrimPrefix(target, "/")
		}
		sub, err := http.NewRequest(http.MethodGet, target, nil)
		if err != nil {
			responses = append(responses, batchPart(part.ID, http.StatusBadRequest, map[string]string{"message": "bad url"}))
			continue
		}
		sub.Header.Set("Authorization", r.Header.Get("Authorization"))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, sub)
		var payload any
		if json.Unmarshal(rec.Body.Bytes(), &payload) != nil {
			payload = map[string]any{}
		}
		responses = append(responses, batchPart(part.ID, rec.Code, payload))
	}
	writeJSON(rw, http.StatusOK, map[string]any{"responses": responses})
}

func batchPart(id string, status int, body any) map[string]any {
	return map[string]any{
		"id": id, "status": status, "body": body,
		"headers": map[string]string{"Content-Type": "application/json"},
	}
}

func (w *World) crowdEntities(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	ids := r.URL.Query()["ids"]
	if len(ids) == 0 {
		vendorError(rw, r, http.StatusBadRequest, "invalid", "ids is required")
		return
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	found := map[string]any{}
	for i := int64(0); i < w.span(collectionCrowdStrike) && len(found) < len(want); i++ {
		item, ok := w.record(collectionCrowdStrike, i)
		if !ok {
			continue
		}
		device := item.(CrowdStrikeDevice)
		if want[device.DeviceID] {
			found[device.DeviceID] = device
		}
	}
	resources := []any{}
	errs := []any{}
	for _, id := range ids {
		item, ok := found[id]
		if !ok {
			errs = append(errs, map[string]any{"code": 404, "message": "Device not found", "id": id})
			continue
		}
		resources = append(resources, item)
	}
	writeJSON(rw, http.StatusOK, map[string]any{
		"meta": falconMeta(nil, int64(len(ids)), int64(len(resources)), ""), "resources": resources, "errors": errs,
	})
}
