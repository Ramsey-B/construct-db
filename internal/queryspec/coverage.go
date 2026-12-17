package queryspec

// RecoverableProfileReasons are discovery-walk limitations, not evidence that
// referenced paths are safe. Both engines must independently check those paths.
// Return a fresh slice so a caller cannot mutate the shared acceptance policy.
func RecoverableProfileReasons() []string {
	return []string{"record_field_budget", "collection_field_budget", "record_metadata_budget", "collection_metadata_budget", "depth_budget", "path_budget", "token_budget", "duplicate_object_keys"}
}
