//go:build authority_reference

package authority

// Only the isolated qualification executable may enable direct native readers.
// Never apply this tag to a service or to the dedicated json-reader executable.
const referenceReadersEnabled = true
