package sourcesim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// Handler is the vendor-shaped HTTP surface plus the oracle under /_oracle/.
func (w *World) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /_oracle/counts", w.oracleCounts)
	mux.HandleFunc("GET /_oracle/generation", w.generation)
	mux.HandleFunc("POST /_oracle/generation", w.generation)
	mux.HandleFunc("GET /_oracle/{collection}/{index}", w.oracleRecord)
	mux.HandleFunc("POST /oauth2/v2.0/token", w.token())
	mux.HandleFunc("POST /organizations/oauth2/v2.0/token", w.token())
	mux.HandleFunc("POST /oauth2/token", w.token())
	mux.HandleFunc("POST /oauth2/v1/token", w.token())
	mux.HandleFunc("POST /token", w.token())
	mux.HandleFunc("GET /v1.0/users", w.collection(collectionUsers, "users"))
	mux.HandleFunc("GET /v1.0/users/delta", w.delta(collectionUsers, "users"))
	mux.HandleFunc("GET /v1.0/devices/delta", w.delta(collectionDevices, "devices"))
	mux.HandleFunc("GET /v1.0/devices", w.collection(collectionDevices, "devices"))
	mux.HandleFunc("GET /v1.0/groups", w.collection(collectionGroups, "groups"))
	mux.HandleFunc("GET /v1.0/groups/{id}/members", w.groupMembers)
	mux.HandleFunc("GET /v1.0/deviceManagement/managedDevices", w.collection(collectionIntune, "deviceManagement/managedDevices"))
	mux.HandleFunc("GET /v1.0/deviceManagement/managedDevices/delta", w.delta(collectionIntune, "deviceManagement/managedDevices"))
	mux.HandleFunc("POST /v1.0/$batch", w.batch)
	mux.HandleFunc("GET /v1.0/deviceManagement/detectedApps", w.collection(collectionDetectedApps, "deviceManagement/detectedApps"))
	mux.HandleFunc("GET /v1.0/deviceManagement/deviceConfigurations", w.collection(collectionPolicies, "deviceManagement/deviceConfigurations"))
	mux.HandleFunc("GET /v1.0/deviceManagement/deviceConfigurations/{id}/assignments", w.policyAssignments)
	mux.HandleFunc("GET /v1.0/roleManagement/directory/roleAssignments", w.collection(collectionRoleAssignments, "roleManagement/directory/roleAssignments"))
	mux.HandleFunc("GET /api/machines", w.defenderList(collectionDefender, "Machines", true))
	mux.HandleFunc("GET /api/software", w.defenderList(collectionDefenderSoftware, "Software", false))
	mux.HandleFunc("GET /api/vulnerabilities", w.defenderList(collectionVulns, "Vulnerabilities", false))
	mux.HandleFunc("GET /api/v1/users", w.oktaList(collectionOkta))
	mux.HandleFunc("GET /api/v1/groups", w.oktaGroups)
	mux.HandleFunc("GET /api/v1/groups/{id}/users", w.oktaGroupUsers)
	mux.HandleFunc("GET /admin/directory/v1/users", w.googleList(collectionWorkspace, "users"))
	mux.HandleFunc("GET /admin/directory/v1/customer/my_customer/devices/chromeos", w.googleList(collectionChromeOS, "chromeosdevices"))
	mux.HandleFunc("GET /devices/queries/devices/v1", w.crowdIDs)
	mux.HandleFunc("GET /devices/entities/devices/v2", w.crowdEntities)
	mux.HandleFunc("GET /devices/combined/devices/v1", w.crowdCombined(collectionCrowdStrike))
	mux.HandleFunc("GET /spotlight/combined/vulnerabilities/v1", w.crowdCombined(collectionCrowdVulns))
	mux.HandleFunc("GET /aws/ec2", w.awsEC2)
	mux.HandleFunc("GET /aws/iam", w.awsIAM)
	mux.HandleFunc("GET /compute/v1/projects/{project}/aggregated/instances", w.gcpInstances)
	mux.HandleFunc("GET /compute/v1/projects/{project}/global/networks", w.gcpNetworks)
	mux.HandleFunc("GET /compute/v1/projects/{project}/regions/{region}/subnetworks", w.gcpSubnets)
	mux.HandleFunc("GET /v1/projects/{project}", w.gcpIAMPolicy)
	mux.HandleFunc("POST /v1/projects/{project}", w.gcpIAMPolicy)
	return mux
}

func (w *World) oracleCounts(rw http.ResponseWriter, _ *http.Request) {
	writeJSON(rw, http.StatusOK, w.Counts())
}

func (w *World) oracleRecord(rw http.ResponseWriter, r *http.Request) {
	index, err := strconv.ParseInt(r.PathValue("index"), 10, 64)
	if err != nil || index < 0 {
		http.Error(rw, "index must be a non-negative integer", http.StatusBadRequest)
		return
	}
	item, ok := w.Record(r.PathValue("collection"), index)
	if !ok {
		http.NotFound(rw, r)
		return
	}
	writeJSON(rw, http.StatusOK, item)
}

func (w *World) collection(name, context string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if !w.authorize(rw, r) {
			return
		}
		if !w.writeFault(rw, r) {
			return
		}
		start, limit, wantCount, err := pageQuery(r)
		if w.badCursor(rw, r, err) {
			return
		}
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "Request_UnsupportedQuery", err.Error())
			return
		}
		page, err := w.Page(name, start, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "Request_UnsupportedQuery", err.Error())
			return
		}
		selected := r.URL.Query().Get("$select")
		if name == collectionUsers {
			page.Value = projectRecords(page.Value, selected, graphUserDefaults)
		} else if selected != "" && context != "" {
			page.Value = projectRecords(page.Value, selected, nil)
		}
		body := map[string]any{"value": page.Value}
		if context != "" {
			body["@odata.context"] = "https://graph.microsoft.com/v1.0/$metadata#" + context
		}
		if wantCount {
			body["@odata.count"] = page.Total
		}
		if page.More {
			body["@odata.nextLink"] = w.nextLink(r, page.Next, limit, wantCount)
		}
		writeJSON(rw, http.StatusOK, body)
	}
}

func (w *World) authorize(rw http.ResponseWriter, r *http.Request) bool {
	if w.Scenario.Token == "" {
		return true
	}
	got, ok := w.credential(r)
	if !ok || got != w.Scenario.Token {
		vendorError(rw, r, http.StatusUnauthorized, "InvalidAuthenticationToken", "Access token is empty or invalid.")
		return false
	}
	return true
}

func (w *World) fault(r *http.Request) (code, retryAfter int) {
	f := w.Scenario.Faults
	if f.OutagePercent == 0 && f.RateLimitPercent == 0 {
		return 0, 0
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%016x/%s/%s", w.Scenario.Seed, r.Method, r.URL.RequestURI())))
	n := binary.BigEndian.Uint64(sum[:8])
	if f.OutagePercent > 0 && int(n%100) < f.OutagePercent {
		return http.StatusServiceUnavailable, 0
	}
	if f.RateLimitPercent > 0 && int((n/100)%100) < f.RateLimitPercent {
		after := f.RetryAfter
		if after < 1 {
			after = 1
		}
		return http.StatusTooManyRequests, after
	}
	return 0, 0
}

func pageQuery(r *http.Request) (start, limit int64, wantCount bool, err error) {
	limit = 100
	q := r.URL.Query()
	if raw := q.Get("$top"); raw != "" {
		limit, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || limit < 1 || limit > 999 {
			return 0, 0, false, fmt.Errorf("$top must be between 1 and 999")
		}
	}
	if raw := q.Get("$skiptoken"); raw != "" {
		start, err = decodeCursorErr(raw)
		if err != nil {
			return 0, 0, false, err
		}
	}
	if q.Get("$count") == "true" {
		if !strings.EqualFold(r.Header.Get("ConsistencyLevel"), "eventual") {
			return 0, 0, false, fmt.Errorf("$count requires the ConsistencyLevel: eventual header")
		}
		wantCount = true
	}
	return start, limit, wantCount, nil
}

func (w *World) nextLink(r *http.Request, next, limit int64, wantCount bool) string {
	link := "http://" + r.Host + r.URL.Path + "?$skiptoken=" + w.cursor(next) + "&$top=" + strconv.FormatInt(limit, 10)
	if wantCount {
		link += "&$count=true"
	}
	return link
}

func writeJSON(rw http.ResponseWriter, status int, body any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(status)
	enc := json.NewEncoder(rw)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(body)
}
