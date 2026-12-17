package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode"

	"jsonstorage/internal/jsonprofile"
)

const RelationshipSourceContextVersion = "profiled_source_context_v3"

// RelationshipSourceContext is collection provenance evidence inferred from
// complete, low-cardinality discriminator fields such as tenant/account/org
// identifiers. Raw discriminator values never leave the profiler boundary.
// This context can veto a copied namespace across sources; it does not by
// itself assert that two fields have the same business meaning.
type RelationshipSourceContext struct {
	Status         string   `json:"status"`
	Source         string   `json:"source"`
	CompatibleKeys []string `json:"compatible_keys"`
	ConflictKeys   []string `json:"conflict_keys"`
}

func sourceContextStatus(compatible, conflicts []string) string {
	if len(conflicts) > 0 {
		return "conflict"
	}
	if len(compatible) > 0 {
		return "compatible"
	}
	return "unknown"
}

func (c RelationshipSourceContext) Valid() bool {
	if c.Source != RelationshipSourceContextVersion || len(c.CompatibleKeys) > 32 || len(c.ConflictKeys) > 32 {
		return false
	}
	for _, values := range [][]string{c.CompatibleKeys, c.ConflictKeys} {
		for i, value := range values {
			if !ValidMeaningID(value) || i > 0 && values[i-1] >= value {
				return false
			}
		}
	}
	return c.Status == sourceContextStatus(c.CompatibleKeys, c.ConflictKeys)
}

func contextToken(value string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return unicode.ToLower(r)
		}
		return -1
	}, value)
}

var sourceContextQualifiers = []string{
	"crowdstrike", "databricks", "integration", "microsoft", "snowflake",
	"provider", "keycloak", "amazon", "google", "oracle", "azure",
	"falcon", "source", "cloud", "entra", "okta", "aws", "gcp", "oci", "aad",
}

// sourceContextConcept recognizes stable source-scope concepts after removing
// at most two known provider/source qualifiers. It deliberately does not strip
// arbitrary prefixes: userAccountId and serviceAccountId must not become source
// account evidence merely because they end in accountId.
func sourceContextConcept(token string) string {
	for attempts := 0; attempts < 3; attempts++ {
		switch token {
		case "tenant", "tenantid", "tenancy", "tenancyid", "directory", "directoryid":
			return "tenant"
		case "account", "accountid":
			return "account"
		case "organization", "organizationid", "org", "orgid":
			return "organization"
		case "customer", "customerid", "cid":
			return "customer"
		case "subscription", "subscriptionid":
			return "subscription"
		case "project", "projectid", "projectnumber":
			return "project"
		case "workspace", "workspaceid":
			return "workspace"
		case "realm", "realmid":
			return "realm"
		case "billingaccount", "billingaccountid":
			return "billing_account"
		case "managementgroup", "managementgroupid":
			return "management_group"
		case "compartment", "compartmentid":
			return "compartment"
		}
		trimmed := ""
		for _, qualifier := range sourceContextQualifiers {
			if strings.HasPrefix(token, qualifier) && len(token) > len(qualifier) {
				trimmed = strings.TrimPrefix(token, qualifier)
				break
			}
		}
		if trimmed == "" {
			return ""
		}
		token = trimmed
	}
	return ""
}

func sourceContextDomainEligible(field jsonprofile.Field) bool {
	if field.Domain.Kind != "string" && field.Domain.Kind != "integer" {
		return false
	}
	if field.Domain.Kind != "string" {
		return true
	}
	if stringsCount := field.Types["string"]; stringsCount > 0 && field.Formats["iso-date"]+field.Formats["rfc3339-date-time"] == stringsCount {
		return false
	}
	booleans, placeholders := true, true
	for _, raw := range field.Domain.JSON {
		value := strings.ToLower(raw)
		booleans = booleans && (value == `"true"` || value == `"false"`)
		placeholders = placeholders && (value == `""` || value == `"00000000-0000-0000-0000-000000000000"` || value == `"ffffffff-ffff-ffff-ffff-ffffffffffff"`)
	}
	return !booleans && !placeholders
}

func sourceContextDirectKey(field jsonprofile.Field) string {
	reference, err := ParseProfilePath(field.Path)
	if err != nil || len(reference.Path) == 0 {
		return ""
	}
	leaf := contextToken(reference.Path[len(reference.Path)-1])
	parent := ""
	if len(reference.Path) > 1 {
		parent = contextToken(reference.Path[len(reference.Path)-2])
	}
	if leaf == "id" {
		leaf = parent + "id"
	}
	return sourceContextConcept(leaf)
}

func sourceContextLeaf(field jsonprofile.Field) string {
	reference, err := ParseProfilePath(field.Path)
	if err != nil || len(reference.Path) == 0 {
		return ""
	}
	return contextToken(reference.Path[len(reference.Path)-1])
}

func sourceContextTexts(field jsonprofile.Field) ([]string, bool) {
	out := make([]string, 0, len(field.Domain.JSON))
	for _, raw := range field.Domain.JSON {
		switch field.Domain.Kind {
		case "string":
			var value string
			if json.Unmarshal([]byte(raw), &value) != nil || value == "" {
				return nil, false
			}
			out = append(out, value)
		case "integer":
			var value json.Number
			if json.Unmarshal([]byte(raw), &value) != nil || value.String() == "" {
				return nil, false
			}
			out = append(out, value.String())
		default:
			return nil, false
		}
	}
	return out, len(out) > 0
}

func sourceContextDigits(value string, length int) bool {
	if len(value) != length {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return strings.Trim(value, "0") != ""
}

func sourceContextUUID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for i, r := range strings.ToLower(value) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if r != '-' {
				return false
			}
			continue
		}
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return strings.ReplaceAll(value, "-", "") != strings.Repeat("0", 32)
}

func sourceContextResourceNameID(value string) bool {
	if value == "" || len(value) > 128 || value == "." || value == ".." || strings.ContainsAny(value, "/*?#") {
		return false
	}
	for _, r := range value {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '-' && r != '_' && r != '.' {
			return false
		}
	}
	return true
}

func sourceContextCompositeValue(leaf, value string) (string, string, bool) {
	arnFields := map[string]bool{"arn": true, "resourcearn": true, "principalarn": true, "userarn": true, "rolearn": true}
	if arnFields[leaf] && strings.HasPrefix(value, "arn:") {
		parts := strings.SplitN(value, ":", 6)
		if len(parts) == 6 && strings.HasPrefix(parts[1], "aws") && parts[2] != "" && sourceContextDigits(parts[4], 12) && parts[5] != "" {
			return "account", parts[4], true
		}
		return "", "", false
	}
	azureFields := map[string]bool{"id": true, "resourceid": true, "scope": true}
	if azureFields[leaf] && strings.HasPrefix(value, "/") {
		parts := strings.Split(strings.Trim(value, "/"), "/")
		if len(parts) >= 2 && strings.EqualFold(parts[0], "subscriptions") && sourceContextUUID(parts[1]) {
			return "subscription", strings.ToLower(parts[1]), true
		}
		if len(parts) >= 4 && strings.EqualFold(parts[0], "providers") && strings.EqualFold(parts[1], "Microsoft.Management") && strings.EqualFold(parts[2], "managementGroups") && sourceContextResourceNameID(parts[3]) {
			return "management_group", strings.ToLower(parts[3]), true
		}
		return "", "", false
	}
	gcpFields := map[string]bool{"name": true, "resourcename": true, "fullresourcename": true, "parent": true}
	if !gcpFields[leaf] {
		return "", "", false
	}
	path := strings.Trim(value, "/")
	if strings.HasPrefix(value, "//") {
		parts := strings.SplitN(strings.TrimPrefix(value, "//"), "/", 2)
		if len(parts) != 2 || (parts[0] != "googleapis.com" && !strings.HasSuffix(parts[0], ".googleapis.com")) {
			return "", "", false
		}
		path = parts[1]
	}
	parts := strings.Split(path, "/")
	if len(parts) < 2 || !sourceContextResourceNameID(parts[1]) {
		return "", "", false
	}
	switch parts[0] {
	case "projects":
		return "project", parts[1], true
	case "organizations":
		return "organization", parts[1], true
	case "billingAccounts":
		return "billing_account", parts[1], true
	default:
		return "", "", false
	}
}

func sourceContextHash(key, value string) string {
	sum := sha256.Sum256([]byte("source-context-v1\x00" + key + "\x00" + value))
	return fmt.Sprintf("%x", sum[:])
}

// RelationshipSourceContextSignature returns a private, exact signature for a
// complete source discriminator. Composite resource identifiers are reduced to
// their documented account/project/subscription component before hashing. The
// returned hashes are persistence evidence, not model-visible metadata.
func RelationshipSourceContextSignature(field jsonprofile.Field) (string, []string) {
	if field.Domain == nil || field.ValidateDomain() != nil || len(field.Domain.JSON) > 4 || len(field.ArrayAncestors) > 0 || !sourceContextDomainEligible(field) {
		return "", nil
	}
	values, ok := sourceContextTexts(field)
	if !ok {
		return "", nil
	}
	key := sourceContextDirectKey(field)
	if key == "" {
		leaf := sourceContextLeaf(field)
		derived := make([]string, 0, len(values))
		for _, value := range values {
			candidateKey, candidate, valid := sourceContextCompositeValue(leaf, value)
			if !valid || key != "" && candidateKey != key {
				return "", nil
			}
			key = candidateKey
			derived = append(derived, candidate)
		}
		values = derived
	}
	if key == "" {
		return "", nil
	}
	seen := map[string]bool{}
	hashes := make([]string, 0, len(values))
	for _, value := range values {
		hash := sourceContextHash(key, value)
		if !seen[hash] {
			seen[hash] = true
			hashes = append(hashes, hash)
		}
	}
	sort.Strings(hashes)
	return key, hashes
}

// sourceContextKey intentionally recognizes provenance concepts, not generic
// id/name/status fields. A nested {tenant:{id:...}} and tenant_id receive the
// same key. This is one signal backed by exact domains, never a name-only join.
func RelationshipSourceContextKey(field jsonprofile.Field) string {
	key, _ := RelationshipSourceContextSignature(field)
	return key
}

func profiledSourceClaims(profile jsonprofile.Summary) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	if !profile.Complete || profile.RecordsSeen != profile.RecordsProfiled || profile.RecordsProfiled == 0 {
		return out
	}
	for _, field := range profile.Fields {
		key, hashes := RelationshipSourceContextSignature(field)
		if key == "" || field.Documents != profile.RecordsProfiled {
			continue
		}
		if out[key] == nil {
			out[key] = map[string]bool{}
		}
		for _, hash := range hashes {
			out[key][hash] = true
		}
	}
	return out
}

// AssessSourceContext compares only exact, complete discriminator domains. A
// conflict wins over compatibility when more than one comparable provenance
// key exists. Unknown remains neutral because many valid integrations do not
// expose a tenant/account discriminator in every response.
func AssessSourceContext(left, right jsonprofile.Summary) RelationshipSourceContext {
	return AssessSourceContextClaims(profiledSourceClaims(left), profiledSourceClaims(right))
}

// AssessSourceContextClaims compares opaque exact-domain members. Callers may
// supply canonical values in memory or retained discovery hashes; neither is
// copied into the returned evidence.
func AssessSourceContextClaims(lc, rc map[string]map[string]bool) RelationshipSourceContext {
	out := RelationshipSourceContext{Source: RelationshipSourceContextVersion, CompatibleKeys: []string{}, ConflictKeys: []string{}}
	for key, lv := range lc {
		rv := rc[key]
		if len(rv) == 0 {
			continue
		}
		shared := false
		for value := range lv {
			if rv[value] {
				shared = true
				break
			}
		}
		if shared {
			out.CompatibleKeys = append(out.CompatibleKeys, key)
		} else {
			out.ConflictKeys = append(out.ConflictKeys, key)
		}
	}
	sort.Strings(out.CompatibleKeys)
	sort.Strings(out.ConflictKeys)
	out.Status = sourceContextStatus(out.CompatibleKeys, out.ConflictKeys)
	return out
}

// RelationshipSourceContextReader is the bounded metadata port used when a
// relationship generation contains only its joined fields. Implementations
// bind the result to the exact current collection generations and expose no
// source-context values.
type RelationshipSourceContextReader interface {
	RelationshipSourceContext(context.Context, string, RelationEndpoint, RelationEndpoint) (RelationshipSourceContext, error)
}
