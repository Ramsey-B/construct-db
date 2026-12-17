package awsp4_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// Guard the fmt-normalized qualification deployment against reintroducing
// bucket-wide expiry. Iceberg ownership/pins, not object age, authorize deletion.
func TestRetainedLakeCannotExpireByAge(t *testing.T) {
	raw, err := os.ReadFile("main.tf")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	const declaration = `resource "aws_s3_bucket_lifecycle_configuration" "qualification" {`
	start := strings.Index(source, declaration)
	if start < 0 {
		t.Fatal("qualification lifecycle resource missing")
	}
	resource := source[start:]
	if end := strings.Index(resource[len(declaration):], "\nresource "); end >= 0 {
		resource = resource[:len(declaration)+end]
	}
	rules := strings.Split(resource, "\n  rule {")
	if len(rules) != 3 {
		t.Fatal("review new lifecycle rules explicitly")
	}
	scratch := regexp.MustCompile(`(?s)filter\s*\{\s*prefix\s*=\s*"qualification-scratch/"\s*\}`)
	if !scratch.MatchString(rules[1]) || !strings.Contains(rules[1], `id     = "expire-disposable-qualification-data"`) || strings.Contains(rules[1], "abort_incomplete_multipart_upload") {
		t.Fatal("age-based expiry must be limited to explicit scratch objects")
	}
	if strings.Count(rules[1], "expiration {") != 2 {
		t.Fatal("review current/noncurrent scratch retention changes")
	}
	if !strings.Contains(rules[2], `id     = "abort-incomplete-qualification-uploads"`) || !strings.Contains(rules[2], "abort_incomplete_multipart_upload {") || strings.Contains(rules[2], "expiration {") {
		t.Fatal("bucket-wide cleanup may abort incomplete uploads, never expire committed objects")
	}
}
