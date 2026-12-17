package jsonprofile

import "strings"

// PlaceholderNoiseVersion identifies the finite negative-evidence vocabulary
// and its normalization rules. This is JSON scalar normalization shared by
// schema reasoning and physical indexes, not storage-adapter behavior.
const PlaceholderNoiseVersion = "known-placeholder-ascii-v1"

// PlaceholderNoiseTokens is intentionally small. It prevents common sentinel
// values from being mistaken for useful relationship keys; it is not semantic
// classification of user content.
func PlaceholderNoiseTokens() []string {
	return []string{"", "true", "false", "null", "unknown", "n/a", "none", "active", "inactive", "enabled", "disabled", "00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff"}
}

func IsPlaceholderNoise(value string) bool {
	value = strings.ToLower(strings.Trim(value, " \t\r\n\f\v"))
	for _, token := range PlaceholderNoiseTokens() {
		if value == token {
			return true
		}
	}
	return false
}
