package lakemaintenance

import (
	"context"
	"errors"
	"maps"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

// Only run against a stopped synthetic warehouse with compactable inputs.
// Observe every version before preparation, at the commit gate, and after
// refusal. No catalog update is allowed and old versions must stay identical.
func TestRefusedRewriteMinIO(t *testing.T) {
	warehouse, table := os.Getenv("CHURN_INVENTORY_WAREHOUSE"), os.Getenv("CHURN_REFUSE_REWRITE_TABLE")
	if table == "" {
		t.Skip("requires a local disposable churn table")
	}
	if !regexp.MustCompile(`^storage_churn_[0-9]+_[0-9]+$`).MatchString(warehouse) || !regexp.MustCompile(`^c_[a-f0-9]{56}$`).MatchString(table) {
		t.Fatal("invalid fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c := Config{Warehouse: warehouse, Table: table, Namespace: "generic", Catalog: "http://127.0.0.1:18181/catalog",
		Kind: "data", DataLayout: LargerDataLayoutV2, Operation: uuid.NewString(),
		S3Endpoint: "http://127.0.0.1:19000", S3Region: "us-east-1", S3Key: os.Getenv("CHURN_LOCAL_KEY"), S3Secret: os.Getenv("CHURN_LOCAL_SECRET")}
	c.Budgets, _ = DataLayoutBudgets(c.DataLayout)
	client, err := objectClient(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	type identity struct{ key, version string }
	versions := func() map[identity]int64 {
		t.Helper()
		out := map[identity]int64{}
		pages := s3.NewListObjectVersionsPaginator(client, &s3.ListObjectVersionsInput{Bucket: aws.String("trino-application"), Prefix: aws.String(warehouse + "/")})
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range page.Versions {
				out[identity{aws.ToString(v.Key), aws.ToString(v.VersionId)}] = aws.ToInt64(v.Size)
			}
			for _, m := range page.DeleteMarkers {
				out[identity{aws.ToString(m.Key), aws.ToString(m.VersionId)}] = -1
			}
		}
		return out
	}
	before := versions()
	var parquet, avro, calls int
	c.BeforeCommit = func(context.Context, string) error {
		calls++
		for k := range versions() {
			if _, ok := before[k]; ok {
				continue
			}
			if strings.HasSuffix(k.key, ".avro") {
				avro++
			}
			if strings.HasSuffix(k.key, ".parquet") {
				parquet++
			}
		}
		return ErrPermitRefused
	}
	result, err := Compact(ctx, c)
	after := versions()
	t.Logf("before=%d new_parquet=%d new_avro=%d after=%d unchanged=%t", len(before), parquet, avro, len(after), maps.Equal(before, after))
	if calls != 1 || avro == 0 || parquet == 0 || !maps.Equal(before, after) || err == nil || result.Replayed || !strings.Contains(err.Error(), ErrPermitRefused.Error()) {
		t.Fatalf("calls=%d planned=%d noop=%t err=%v", calls, result.PlannedDataFiles, result.Noop, err)
	}
}

func TestDiscardRequiresFreshAttempt(t *testing.T) {
	for _, tc := range []struct {
		config Config
		id     string
	}{{Config{}, ""}, {Config{PreparedCommit: "replay"}, "attempt"}, {Config{LegacyRecovery: true}, "attempt"}} {
		if err := discardUnpublished(t.Context(), tc.config, "invalid", &budget{attemptID: tc.id}); !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
	}
}
