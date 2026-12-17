package sourcesim

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

func (w *World) gate(rw http.ResponseWriter, r *http.Request) bool {
	if !w.authorize(rw, r) {
		return false
	}
	return w.writeFault(rw, r)
}

func (w *World) pageDense(collection string, skip, limit int64) (Page, error) {
	total, ok := w.count(collection)
	if !ok || skip < 0 || limit < 1 {
		return Page{}, fmt.Errorf("unknown collection or bad page")
	}
	page := Page{Total: total}
	var seen int64
	for i := int64(0); i < w.span(collection) && int64(len(page.Value)) < limit; i++ {
		item, keep := w.record(collection, i)
		if !keep {
			continue
		}
		if seen < skip {
			seen++
			continue
		}
		page.Value = append(page.Value, item)
	}
	if page.Value == nil {
		page.Value = []any{}
	}
	page.More = skip+int64(len(page.Value)) < total
	return page, nil
}

func (w *World) oktaList(collection string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if !w.gate(rw, r) {
			return
		}
		start, limit, curErr := w.takeCursor(r, "after", "limit", 200)
		if w.badCursor(rw, r, curErr) {
			return
		}
		noteQuota(rw, r, http.StatusOK)
		page, err := w.Page(collection, start, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if page.More {
			rw.Header().Set("Link", fmt.Sprintf(`<%s>; rel="next"`, w.opaqueLink(r, "after", page.Next, "limit", limit)))
		}
		writeJSON(rw, http.StatusOK, page.Value)
	}
}

func (w *World) oktaGroups(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	noteQuota(rw, r, http.StatusOK)
	groups := make([]OktaGroup, departments)
	for i := int64(0); i < departments; i++ {
		groups[i] = w.oktaGroup(i)
	}
	writeJSON(rw, http.StatusOK, groups)
}

func (w *World) oktaGroupUsers(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	dept, ok := w.oktaDepartment(r.PathValue("id"))
	if !ok {
		http.NotFound(rw, r)
		return
	}
	start, limit, curErr := w.takeCursor(r, "after", "limit", 200)
	if w.badCursor(rw, r, curErr) {
		return
	}
	noteQuota(rw, r, http.StatusOK)
	page := w.members(collectionOkta, dept, start, limit)
	if page.More {
		rw.Header().Set("Link", fmt.Sprintf(`<%s>; rel="next"`, w.opaqueLink(r, "after", page.Next, "limit", limit)))
	}
	writeJSON(rw, http.StatusOK, page.Value)
}

func (w *World) googleList(collection, field string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if !w.gate(rw, r) {
			return
		}
		start, limit, curErr := w.takeCursor(r, "pageToken", "maxResults", 100)
		if w.badCursor(rw, r, curErr) {
			return
		}
		page, err := w.Page(collection, start, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "invalid", err.Error())
			return
		}
		body := map[string]any{
			"kind": "admin#directory#" + field, "etag": "\"sim-" + field + "\"", field: page.Value,
		}
		if page.More {
			body["nextPageToken"] = w.cursor(page.Next)
		}
		writeJSON(rw, http.StatusOK, body)
	}
}

func (w *World) defenderList(name, context string, emptyIsMissing bool) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if !w.gate(rw, r) {
			return
		}
		skip := queryInt(r, "$skip", 0)
		limit := queryInt(r, "$top", 100)
		if limit < 1 || limit > 10000 {
			vendorError(rw, r, http.StatusBadRequest, "InvalidArgument", "$top must be between 1 and 10000")
			return
		}
		page, err := w.pageDense(name, skip, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "InvalidArgument", err.Error())
			return
		}
		if emptyIsMissing && page.Total == 0 {
			http.NotFound(rw, r)
			return
		}
		body := map[string]any{
			"@odata.context": "https://api.security.microsoft.com/api/$metadata#" + context,
			"value":          page.Value,
		}
		if page.More {
			body["@odata.nextLink"] = "https://" + r.Host + r.URL.Path + "?$skip=" + strconv.FormatInt(skip+int64(len(page.Value)), 10) + "&$top=" + strconv.FormatInt(limit, 10)
		}
		writeJSON(rw, http.StatusOK, body)
	}
}

func (w *World) crowdIDs(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	offset, limit := numberLimit(r, "offset", "limit", 100)
	page, err := w.pageDense(collectionCrowdStrike, offset, limit)
	if err != nil {
		vendorError(rw, r, http.StatusBadRequest, "invalid", err.Error())
		return
	}
	ids := make([]string, len(page.Value))
	for i, item := range page.Value {
		ids[i] = item.(CrowdStrikeDevice).DeviceID
	}
	writeJSON(rw, http.StatusOK, map[string]any{
		"meta": falconMeta(offset, limit, page.Total, ""), "resources": ids, "errors": []any{},
	})
}

func (w *World) crowdCombined(collection string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		if !w.gate(rw, r) {
			return
		}
		limit := queryInt(r, "limit", 100)
		if collection == collectionCrowdVulns {
			w.spotlightPage(rw, r, limit)
			return
		}
		start, curErr := falconOffset(r.URL.Query().Get("offset"))
		if w.badCursor(rw, r, curErr) {
			return
		}
		page, err := w.pageDense(collection, start, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "invalid", err.Error())
			return
		}
		next := r.URL.Query().Get("offset")
		if next == "" {
			next = "0"
		}
		if page.More {
			next = w.cursor(start + int64(len(page.Value)))
		}
		writeJSON(rw, http.StatusOK, map[string]any{
			"meta": falconMeta(next, limit, page.Total, ""), "resources": page.Value, "errors": []any{},
		})
	}
}

func (w *World) spotlightPage(rw http.ResponseWriter, r *http.Request, limit int64) {
	var start int64
	if raw := r.URL.Query().Get("after"); raw != "" {
		var curErr error
		start, curErr = decodeCursorErr(raw)
		if w.badCursor(rw, r, curErr) {
			return
		}
	}
	page, err := w.Page(collectionCrowdVulns, start, limit)
	if err != nil {
		vendorError(rw, r, http.StatusBadRequest, "invalid", err.Error())
		return
	}
	after := ""
	if page.More {
		after = w.cursor(page.Next)
	}
	writeJSON(rw, http.StatusOK, map[string]any{
		"meta": falconMeta(nil, limit, page.Total, after), "resources": page.Value, "errors": []any{},
	})
}

func falconOffset(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
		return n, nil
	}
	return decodeCursorErr(raw)
}

func (w *World) awsEC2(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	start, limit, curErr := w.takeCursor(r, "NextToken", "MaxResults", 100)
	if w.badCursor(rw, r, curErr) {
		return
	}
	var collection, field string
	switch r.URL.Query().Get("Action") {
	case "DescribeInstances":
		collection, field = collectionEC2, "Reservations"
	case "DescribeVpcs":
		collection, field = collectionVPC, "Vpcs"
	case "DescribeSubnets":
		collection, field = collectionSubnets, "Subnets"
	default:
		vendorError(rw, r, http.StatusBadRequest, "InvalidAction", "supported actions are DescribeInstances, DescribeVpcs and DescribeSubnets")
		return
	}
	page, err := w.Page(collection, start, limit)
	if err != nil {
		vendorError(rw, r, http.StatusBadRequest, "InvalidParameter", err.Error())
		return
	}
	body := map[string]any{}
	if field == "Reservations" {
		body[field] = reservations(page.Value)
	} else {
		body[field] = page.Value
	}
	if page.More {
		body["NextToken"] = w.cursor(page.Next)
	}
	w.writeAWS(rw, r, body)
}

func (w *World) awsIAM(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	switch r.URL.Query().Get("Action") {
	case "ListUsers":
		start, limit, curErr := w.takeCursor(r, "Marker", "MaxItems", 100)
		if w.badCursor(rw, r, curErr) {
			return
		}
		page, err := w.Page(collectionIAMUsers, start, limit)
		if err != nil {
			vendorError(rw, r, http.StatusBadRequest, "InvalidParameter", err.Error())
			return
		}
		body := map[string]any{"Users": page.Value, "IsTruncated": page.More}
		if page.More {
			body["Marker"] = w.cursor(page.Next)
		}
		w.writeAWS(rw, r, body)
	case "ListAttachedUserPolicies":
		_, ok := w.iamByName(r.URL.Query().Get("UserName"))
		if !ok {
			vendorError(rw, r, http.StatusNotFound, "NoSuchEntity", "user not found")
			return
		}
		w.writeAWS(rw, r, map[string]any{"IsTruncated": false, "AttachedPolicies": []any{
			map[string]string{"PolicyName": "ReadOnlyAccess", "PolicyArn": "arn:aws:iam::aws:policy/ReadOnlyAccess"},
			map[string]string{"PolicyName": "SecurityAudit", "PolicyArn": "arn:aws:iam::aws:policy/SecurityAudit"},
		}})
	default:
		vendorError(rw, r, http.StatusBadRequest, "InvalidAction", "supported actions are ListUsers and ListAttachedUserPolicies")
	}
}

func (w *World) gcpInstances(rw http.ResponseWriter, r *http.Request) {
	w.gcpPage(rw, r, collectionGCPInstances, "compute#instanceAggregatedList", "instances")
}

func (w *World) gcpNetworks(rw http.ResponseWriter, r *http.Request) {
	w.gcpPage(rw, r, collectionGCPNetworks, "compute#networkList", "items")
}

func (w *World) gcpSubnets(rw http.ResponseWriter, r *http.Request) {
	w.gcpPage(rw, r, collectionGCPSubnets, "compute#subnetworkList", "items")
}

func (w *World) gcpPage(rw http.ResponseWriter, r *http.Request, collection, kind, field string) {
	if !w.gate(rw, r) {
		return
	}
	start, limit, curErr := w.takeCursor(r, "pageToken", "maxResults", 100)
	if w.badCursor(rw, r, curErr) {
		return
	}
	page := w.pageInProject(collection, r.PathValue("project"), start, limit)
	body := map[string]any{"kind": kind, "id": "projects/" + r.PathValue("project") + "/" + field}
	if field == "instances" {
		body["items"] = instancesByZone(page.Value)
	} else {
		body[field] = page.Value
	}
	if page.More {
		body["nextPageToken"] = w.cursor(page.Next)
	}
	writeJSON(rw, http.StatusOK, body)
}

func (w *World) gcpIAMPolicy(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	if !strings.HasSuffix(r.PathValue("project"), ":getIamPolicy") {
		http.NotFound(rw, r)
		return
	}
	page, err := w.Page(collectionGCPIAM, 0, 100)
	if err != nil {
		vendorError(rw, r, http.StatusBadRequest, "invalid", err.Error())
		return
	}
	project := strings.TrimSuffix(r.PathValue("project"), ":getIamPolicy")
	writeJSON(rw, http.StatusOK, map[string]any{
		"version": 1, "etag": "BwX" + digest(w.Scenario.Seed, "iam-policy", int64(len(project))), "bindings": page.Value,
	})
}

func (w *World) groupMembers(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	dept, ok := w.graphDepartment(r.PathValue("id"))
	if !ok {
		http.NotFound(rw, r)
		return
	}
	start, limit, _, err := pageQuery(r)
	if w.badCursor(rw, r, err) {
		return
	}
	if err != nil {
		vendorError(rw, r, http.StatusBadRequest, "Request_UnsupportedQuery", err.Error())
		return
	}
	page := w.members(collectionUsers, dept, start, limit)
	body := map[string]any{"value": page.Value}
	if page.More {
		body["@odata.nextLink"] = w.nextLink(r, page.Next, limit, false)
	}
	writeJSON(rw, http.StatusOK, body)
}

func (w *World) policyAssignments(rw http.ResponseWriter, r *http.Request) {
	if !w.gate(rw, r) {
		return
	}
	var policy int64 = -1
	for i := int64(0); i < policies; i++ {
		if w.policy(i).ID == r.PathValue("id") {
			policy = i
			break
		}
	}
	if policy < 0 {
		http.NotFound(rw, r)
		return
	}
	values := []any{}
	for group := int64(0); group < departments; group++ {
		item, ok := w.policyAssignment(policy*departments + group)
		if ok {
			values = append(values, item)
		}
	}
	writeJSON(rw, http.StatusOK, map[string]any{"value": values})
}

func (w *World) members(collection string, dept, start, limit int64) Page {
	page := Page{}
	span := w.span(collection)
	var index int64
	for index = start; index < span && int64(len(page.Value)) < limit; index++ {
		if !inDepartment(index, dept, w.Scenario.People) {
			continue
		}
		item, ok := w.record(collection, index)
		if ok {
			page.Value = append(page.Value, item)
		}
	}
	page.Next = index
	for j := index; j < span; j++ {
		if inDepartment(j, dept, w.Scenario.People) {
			if _, ok := w.record(collection, j); ok {
				page.More = true
				break
			}
		}
	}
	if page.Value == nil {
		page.Value = []any{}
	}
	return page
}

func inDepartment(index, dept, people int64) bool {
	if index < people {
		return index%departments == dept
	}
	return (index-people)%departments == dept
}

func (w *World) graphDepartment(id string) (int64, bool) {
	for i := int64(0); i < departments; i++ {
		if w.graphGroup(i).ID == id {
			return i, true
		}
	}
	return 0, false
}

func (w *World) oktaDepartment(id string) (int64, bool) {
	for i := int64(0); i < departments; i++ {
		if w.oktaGroup(i).ID == id {
			return i, true
		}
	}
	return 0, false
}

func (w *World) iamByName(name string) (IAMUser, bool) {
	if name == "" {
		return IAMUser{}, false
	}
	for i := int64(0); i < w.Scenario.People; i++ {
		if !iamUser(i) {
			continue
		}
		user := w.iamUser(i)
		if user.UserName == name {
			return user, true
		}
	}
	return IAMUser{}, false
}

func falconMeta(offset any, limit, total int64, after string) map[string]any {
	pagination := map[string]any{"limit": limit, "total": total}
	if offset != nil {
		pagination["offset"] = offset
	}
	if after != "" {
		pagination["after"] = after
	}
	return map[string]any{
		"query_time": 0.01, "pagination": pagination, "powered_by": "device-api", "trace_id": "source-sim",
	}
}

func numberLimit(r *http.Request, offsetName, limitName string, fallback int64) (int64, int64) {
	limit := queryInt(r, limitName, fallback)
	if limit < 1 || limit > 999 {
		limit = fallback
	}
	offset := queryInt(r, offsetName, 0)
	if offset < 0 {
		offset = 0
	}
	return offset, limit
}

func queryInt(r *http.Request, name string, fallback int64) int64 {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func (w *World) pageInProject(collection, project string, skip, limit int64) Page {
	page := Page{}
	var matched int64
	for i := int64(0); i < w.span(collection); i++ {
		item, ok := w.Record(collection, i)
		if !ok || !inProject(item, project) {
			continue
		}
		if matched >= skip && int64(len(page.Value)) < limit {
			page.Value = append(page.Value, item)
		}
		matched++
	}
	page.Total = matched
	page.More = skip+int64(len(page.Value)) < matched
	page.Next = skip + int64(len(page.Value))
	if page.Value == nil {
		page.Value = []any{}
	}
	return page
}

func inProject(item any, project string) bool {
	switch value := item.(type) {
	case GCPInstance:
		return strings.Contains(value.Zone, "/projects/"+project+"/")
	case GCPNetwork:
		return value.Name == project
	case GCPSubnet:
		return strings.Contains(value.Network, "/projects/"+project+"/")
	default:
		return true
	}
}

func instancesByZone(items []any) map[string]any {
	grouped := map[string][]any{}
	var order []string
	for _, item := range items {
		instance := item.(GCPInstance)
		key := "zones/us-central1-a"
		if i := strings.LastIndex(instance.Zone, "/zones/"); i >= 0 {
			key = "zones/" + instance.Zone[i+len("/zones/"):]
		}
		if _, ok := grouped[key]; !ok {
			order = append(order, key)
		}
		grouped[key] = append(grouped[key], instance)
	}
	out := map[string]any{}
	for _, key := range order {
		out[key] = map[string]any{"instances": grouped[key]}
	}
	if len(out) == 0 {
		out["zones/us-central1-a"] = map[string]any{
			"warning": map[string]string{"code": "NO_RESULTS_ON_PAGE", "message": "No instances in this project."},
		}
	}
	return out
}

func reservations(items []any) []any {
	type group struct {
		owner     string
		instances []any
	}
	var groups []group
	index := map[string]int{}
	for _, item := range items {
		instance := item.(EC2Instance)
		owner := accountID(instance.account)
		at, ok := index[owner]
		if !ok {
			at = len(groups)
			index[owner] = at
			groups = append(groups, group{owner: owner})
		}
		groups[at].instances = append(groups[at].instances, instance)
	}
	out := make([]any, 0, len(groups))
	for _, g := range groups {
		first := g.instances[0].(EC2Instance).InstanceID
		out = append(out, map[string]any{
			"ReservationId": "r-" + digest(0, g.owner+first, 1)[:17],
			"OwnerId":       g.owner,
			"Instances":     g.instances,
		})
	}
	return out
}
