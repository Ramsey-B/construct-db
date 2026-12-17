package sourcesim

import (
	"encoding/json"
	"strings"
)

// Documented properties we populate, taken from the vendor references on
// 2026-11-18. A response key that is not in this list is a simulator bug.
//
// Graph user default set: https://learn.microsoft.com/en-us/graph/api/user-list
// Graph device: https://learn.microsoft.com/en-us/graph/api/resources/device
// managedDevice: https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-manageddevice
// Defender machine: https://learn.microsoft.com/en-us/defender-endpoint/api/machine
// Okta user: https://developer.okta.com/docs/api/openapi/okta-management/management/tag/User/
// Workspace user: https://developers.google.com/workspace/admin/directory/reference/rest/v1/users
// ChromeOS device: https://developers.google.com/workspace/admin/directory/reference/rest/v1/chromeosdevices
// CrowdStrike device: https://developer.crowdstrike.com/api-reference/collections/hosts/
// EC2/IAM: AWS API Instance, Vpc, Subnet and User shapes
// GCP: compute instance, network, subnetwork and IAM policy binding

var graphUserDefaults = []string{
	"businessPhones", "displayName", "givenName", "id", "jobTitle", "mail",
	"mobilePhone", "officeLocation", "preferredLanguage", "surname", "userPrincipalName",
}

func projectRecords(items []any, selected string, defaults []string) []any {
	keep := defaults
	if selected != "" {
		keep = splitSelect(selected)
	}
	if keep == nil {
		return items
	}
	out := make([]any, len(items))
	for i, item := range items {
		out[i] = pickKeys(asMap(item), keep)
	}
	return out
}

func splitSelect(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func pickKeys(doc map[string]any, keys []string) map[string]any {
	out := map[string]any{}
	for _, key := range keys {
		if value, ok := doc[key]; ok {
			out[key] = value
		}
	}
	return out
}

func asMap(item any) map[string]any {
	raw, err := json.Marshal(item)
	if err != nil {
		return map[string]any{}
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		return map[string]any{}
	}
	return doc
}
