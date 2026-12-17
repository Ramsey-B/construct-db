package collectionhost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestS3SecretEnablesOnlyAWSRoleRefresh(t *testing.T) {
	aws := (Config{S3Flavor: "aws", Region: "us-west-2"}).s3SecretSQL()
	if !strings.Contains(aws, "CHAIN 'instance', REFRESH auto") {
		t.Fatal("instance credentials must refresh")
	}
	local := (Config{S3Flavor: "minio", S3Endpoint: "http://minio:9000", AccessKey: "fixture", SecretKey: "fixture"}).s3SecretSQL()
	if strings.Contains(local, "credential_chain") || strings.Contains(local, "REFRESH") {
		t.Fatal("static MinIO credentials changed")
	}
}

func TestAWSInstanceBucketRead(t *testing.T) {
	if os.Getenv("AWS_REFRESH_LIVE_QUALIFY") != "1" {
		t.Skip("explicit real-S3 credential smoke only")
	}
	uri, expected := os.Getenv("AWS_REFRESH_PROBE_URI"), os.Getenv("AWS_REFRESH_PROBE_SHA256")
	if !strings.HasPrefix(uri, "s3://") || len(expected) != 64 {
		t.Fatal("explicit source and digest required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	c := Config{S3Flavor: "aws", Region: os.Getenv("AWS_REFRESH_REGION")}
	for _, q := range []string{"SET extension_directory=" + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")),
		"SET autoinstall_known_extensions=false", "LOAD httpfs; LOAD aws", "SET memory_limit='256MiB'", c.s3SecretSQL()} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal("engine initialization", fieldValueErrorClass(err))
		}
	}
	var content []byte
	if err = db.QueryRowContext(ctx, `SELECT content FROM read_blob(?)`, uri).Scan(&content); err != nil {
		t.Fatal("signed read", fieldValueErrorClass(err))
	}
	if fmt.Sprintf("%x", sha256.Sum256(content)) != expected {
		t.Fatal("bucket bytes differ")
	}
	t.Logf("AWS_REFRESH_LIVE bytes=%d sha256_match=true", len(content))
}

// Run against the same pinned offline extensions as the deployed service.
// Mock IMDSv2 and S3 rotate synthetic credentials in seconds, not hours; no
// real credentials or AWS requests are used. Both arms use one long-lived DB.
func TestAWSInstanceCredentialRefresh(t *testing.T) {
	if os.Getenv("AWS_REFRESH_QUALIFY") != "1" {
		t.Skip("set AWS_REFRESH_QUALIFY=1 with pinned offline extensions")
	}
	// The C++ AWS SDK caches the IMDS endpoint process-wide. Isolate the four
	// arms so none silently inherits another arm's closed mock endpoint.
	if os.Getenv("AWS_REFRESH_CASE") == "" {
		for _, arm := range []string{"false/false", "false/true", "true/false", "true/true"} {
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAWSInstanceCredentialRefresh$", "-test.v")
			cmd.Env = append(os.Environ(), "AWS_REFRESH_CASE="+arm)
			output, err := cmd.CombinedOutput()
			cancel()
			t.Logf("%s", output)
			if err != nil {
				t.Fatalf("credential arm %s failed: %v", arm, err)
			}
		}
		return
	}
	for _, duringRead := range []bool{false, true} {
		for _, refresh := range []bool{false, true} {
			if os.Getenv("AWS_REFRESH_CASE") != fmt.Sprintf("%t/%t", duringRead, refresh) {
				continue
			}
			t.Run(fmt.Sprintf("during_read=%t/refresh=%t", duringRead, refresh), func(t *testing.T) {
				var generation, credentialsRead, expired, accepted atomic.Int64
				generation.Store(1)
				metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodPut && r.URL.Path == "/latest/api/token":
						fmt.Fprint(w, "fixture-imds-token")
					case r.URL.Path == "/latest/meta-data/placement/availability-zone":
						fmt.Fprint(w, "us-west-2a")
					case strings.TrimSuffix(r.URL.Path, "/") == "/latest/meta-data/iam/security-credentials":
						fmt.Fprint(w, "fixture-role")
					case r.URL.Path == "/latest/meta-data/iam/security-credentials/fixture-role":
						credentialsRead.Add(1)
						json.NewEncoder(w).Encode(map[string]string{"Code": "Success", "Type": "AWS-HMAC",
							"AccessKeyId": "AKIAFIXTUREONLY000000", "SecretAccessKey": "synthetic-not-a-real-secret",
							"Token":       fmt.Sprintf("fixture-token-%d", generation.Load()),
							"Expiration":  time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
							"LastUpdated": time.Now().UTC().Format(time.RFC3339)})
					default:
						t.Logf("unhandled synthetic metadata request: %s %s", r.Method, r.URL.Path)
						http.NotFound(w, r)
					}
				}))
				defer metadata.Close()
				t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata.URL)
				t.Setenv("AWS_EC2_METADATA_DISABLED", "false")
				t.Setenv("AWS_REGION", "us-west-2")
				payload := []byte("exact-bucket-fixture")
				var rotateOnRead atomic.Bool
				bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && rotateOnRead.CompareAndSwap(true, false) {
						generation.Store(2)
					}
					if r.Header.Get("X-Amz-Security-Token") != fmt.Sprintf("fixture-token-%d", generation.Load()) {
						expired.Add(1)
						w.Header().Set("Content-Type", "application/xml")
						w.WriteHeader(http.StatusForbidden)
						fmt.Fprint(w, `<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>`)
						return
					}
					accepted.Add(1)
					http.ServeContent(w, r, "fixture", time.Unix(1, 0), bytes.NewReader(payload))
				}))
				defer bucket.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				db, err := sql.Open("duckdb", "")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				secret := (Config{S3Flavor: "aws", Region: "us-west-2"}).s3SecretSQL()
				if !refresh {
					secret = strings.Replace(secret, ", REFRESH auto", "", 1)
				}
				secret = strings.TrimSuffix(secret, ")") + ", ENDPOINT " + literal(strings.TrimPrefix(bucket.URL, "http://")) + ", URL_STYLE 'path', USE_SSL false)"
				for _, statement := range []string{"SET extension_directory=" + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")),
					"SET autoinstall_known_extensions=false", "LOAD httpfs; LOAD aws", "SET http_retries=0", secret} {
					if _, err = db.ExecContext(ctx, statement); err != nil {
						t.Fatal(err)
					}
				}
				var initial []byte
				if err = db.QueryRowContext(ctx, `SELECT content FROM read_blob('s3://fixture/initial')`).Scan(&initial); err != nil || !bytes.Equal(initial, payload) {
					t.Fatal("initial read", err)
				}
				before := credentialsRead.Load()
				if duringRead {
					rotateOnRead.Store(true)
				} else {
					generation.Store(2)
				}
				var result []byte
				err = db.QueryRowContext(ctx, `SELECT content FROM read_blob('s3://fixture/after-rotation')`).Scan(&result)
				if !refresh {
					if err == nil || expired.Load() == 0 {
						t.Fatal("baseline must fail on expired role credentials")
					}
				} else if err != nil || !bytes.Equal(result, payload) || credentialsRead.Load() <= before || expired.Load() == 0 {
					t.Fatalf("refresh failed: credentials=%d expired=%d accepted=%d err=%v", credentialsRead.Load(), expired.Load(), accepted.Load(), err)
				}
				t.Logf("AWS_REFRESH during_read=%t refresh=%t credentials=%d expired=%d exact=%t", duringRead, refresh, credentialsRead.Load(), expired.Load(), bytes.Equal(result, payload))
			})
		}
	}
}
