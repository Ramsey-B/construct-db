package fieldvalue

import "jsonstorage/internal/jsonprofile"

// KnownNoiseTokens is a finite versioned negative-evidence vocabulary. It is
// intentionally small: this is not semantic classification or user content.
func KnownNoiseTokens() []string {
	return jsonprofile.PlaceholderNoiseTokens()
}

func KnownNoiseCanonical(value string) bool {
	return jsonprofile.IsPlaceholderNoise(value)
}
