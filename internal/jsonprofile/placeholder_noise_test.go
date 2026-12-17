package jsonprofile

import "testing"

func TestPlaceholderNoisePolicy(t *testing.T) {
	if PlaceholderNoiseVersion == "" {
		t.Fatal("placeholder policy is not versioned")
	}
	seen := map[string]bool{}
	for _, token := range PlaceholderNoiseTokens() {
		if seen[token] || !IsPlaceholderNoise(token) {
			t.Fatalf("invalid placeholder token %q", token)
		}
		seen[token] = true
	}
	for _, value := range []string{" Active ", "\tUNKNOWN\r\n", "Enabled"} {
		if !IsPlaceholderNoise(value) {
			t.Fatalf("normalization missed %q", value)
		}
	}
	for _, value := range []string{"active-directory", "true-value", "unknown-device"} {
		if IsPlaceholderNoise(value) {
			t.Fatalf("substring was classified as placeholder: %q", value)
		}
	}
}
