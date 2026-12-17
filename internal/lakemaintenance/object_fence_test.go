package lakemaintenance

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestObjectVersionFence(t *testing.T) {
	for _, mode := range []string{"success", "manifest", "null", "unversioned", "suspended", "delete-loss", "verify-denied", "frame-budget", "head-denied", "head-missing", "head-unavailable"} {
		t.Run(mode, func(t *testing.T) {
			var deletes atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" && r.URL.Query().Has("versioning") {
					status := "Enabled"
					if mode == "suspended" {
						status = "Suspended"
					}
					if mode == "unversioned" {
						status = ""
					}
					w.Header().Set("Content-Type", "application/xml")
					_, _ = w.Write([]byte("<VersioningConfiguration><Status>" + status + "</Status></VersioningConfiguration>"))
					return
				}
				if r.Method == "HEAD" && !r.URL.Query().Has("versionId") {
					if mode == "head-denied" {
						w.WriteHeader(403)
						return
					}
					if mode == "head-missing" {
						w.WriteHeader(404)
						return
					}
					if mode == "head-unavailable" {
						w.WriteHeader(503)
						return
					}
					id := "old-version"
					if mode == "null" {
						id = "null"
					}
					if mode == "frame-budget" {
						id = strings.Repeat("v", 1024)
					}
					w.Header().Set("X-Amz-Version-Id", id)
					w.Header().Set("ETag", `"same-content"`)
					return
				}
				if r.URL.Query().Get("versionId") != "old-version" {
					t.Error("unfenced request", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				if r.Method == "DELETE" {
					deletes.Add(1)
					if mode == "delete-loss" {
						w.WriteHeader(503)
					} else {
						w.WriteHeader(204)
					}
					return
				}
				if r.Method == "HEAD" {
					if mode == "verify-denied" {
						w.WriteHeader(403)
					} else {
						w.WriteHeader(404)
					}
					return
				}
				t.Error("unexpected request", r.Method, r.URL)
				w.WriteHeader(400)
			}))
			defer s.Close()
			c := Config{S3Endpoint: s.URL, S3Region: "us-east-1", S3Key: "test", S3Secret: "test"}
			r := ObjectRequest{MetadataLocation: "s3://test/table/metadata/a.json", Selection: strings.Repeat("a", 64), Paths: []string{"s3://test/table/data/a.parquet"}}
			if mode == "manifest" {
				r.Paths[0] = "s3://test/table/metadata/old.avro"
				if validObjectRequest(r) {
					t.Fatal("legacy request accepted metadata")
				}
				r.ManifestGraph = true
			}
			if mode == "frame-budget" {
				r.Paths = nil
				for i := 0; i < 256; i++ {
					r.Paths = append(r.Paths, fmt.Sprintf("s3://test/table/data/%s%03d.parquet", strings.Repeat("a", 3900), i))
				}
			}
			b, err := BindObjects(context.Background(), c, r)
			if mode == "null" || mode == "suspended" || mode == "unversioned" || mode == "frame-budget" || strings.HasPrefix(mode, "head-") {
				if err == nil || deletes.Load() != 0 {
					t.Fatal(b, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			r.Binding = &b
			index := 0
			r.Index, r.Count = &index, 1
			if mode == "manifest" {
				legacy := r
				legacy.ManifestGraph = false
				if DeleteObjects(context.Background(), c, legacy) == nil || deletes.Load() != 0 {
					t.Fatal("delete did not recheck graph proof")
				}
			}
			err = DeleteObjects(context.Background(), c, r)
			if (mode == "delete-loss" || mode == "verify-denied") != (err != nil) || deletes.Load() != 1 {
				t.Fatal(err, deletes.Load())
			}
			c.S3Region = "other"
			if DeleteObjects(context.Background(), c, r) == nil || deletes.Load() != 1 {
				t.Fatal("rerouted delete accepted")
			}
		})
	}
}

func TestObjectRequestsFailClosed(t *testing.T) {
	r := ObjectRequest{MetadataLocation: "s3://test/table/metadata/a.json", Selection: strings.Repeat("a", 64), Paths: []string{"s3://test/table/data/a.parquet"}}
	for _, p := range []string{"metadata/old.json", "metadata/sub/old.avro", "metadata/../old.avro", "data/old.avro", "metadata/old.avro?x=1", "../other/metadata/old.avro"} {
		graph := r
		graph.ManifestGraph = true
		graph.Paths = []string{"s3://test/table/" + p}
		if validObjectRequest(graph) {
			t.Fatal("unsafe graph candidate", p)
		}
	}
	for _, p := range []string{"s3://other/table/data/a.parquet", "s3://test/other/data/a.parquet", "s3://test/table/data/../a.parquet", "s3://test/table/data/a.parquet?versionId=null", "s3://test/table/data/%61.parquet", "s3://test/table/metadata/a.parquet"} {
		r.Paths = []string{p}
		if validObjectRequest(r) {
			t.Fatal("unsafe path", p)
		}
	}
	r.Paths = make([]string, 257)
	for i := range r.Paths {
		r.Paths[i] = fmt.Sprintf("s3://test/table/data/%04d.parquet", i)
	}
	if !validObjectRequest(r) {
		t.Fatal("bounded field-value request rejected")
	}
	r.Paths = make([]string, maxObjectBindings+1)
	if validObjectRequest(r) {
		t.Fatal("unbounded request accepted")
	}
}

func TestObjectClientCredentialBoundaries(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "chain-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "chain-secret")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	ctx := context.Background()
	if client, err := objectClient(ctx, Config{S3Endpoint: "https://s3.us-west-2.amazonaws.com", S3Region: "us-west-2"}); err != nil || client == nil {
		t.Fatal("standard AWS credential chain rejected", err)
	}
	for _, c := range []Config{
		{S3Endpoint: "http://minio:9000", S3Region: "us-east-1"},
		{S3Endpoint: "https://attacker.invalid", S3Region: "us-west-2"},
		{S3Endpoint: "https://s3.us-east-1.amazonaws.com", S3Region: "us-west-2"},
		{S3Endpoint: "https://s3.us-west-2.amazonaws.com", S3Region: "us-west-2", S3Key: "partial"},
	} {
		if client, err := objectClient(ctx, c); err == nil || client != nil {
			t.Fatal("unsafe implicit credential target accepted", c)
		}
	}
	if client, err := objectClient(ctx, Config{S3Endpoint: "http://minio:9000", S3Region: "us-east-1", S3Key: "local", S3Secret: "secret"}); err != nil || client == nil {
		t.Fatal("explicit custom object-store credentials rejected", err)
	}
}

func TestObjectDeleteSingleIndex(t *testing.T) {
	var requests atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/test/table/data/b.parquet" || r.URL.Query().Get("versionId") != "b-version" {
			t.Error("wrong object dispatched", r.URL)
			w.WriteHeader(400)
			return
		}
		if r.Method == "DELETE" {
			w.WriteHeader(204)
		} else if r.Method == "HEAD" {
			w.WriteHeader(404)
		} else {
			t.Error("unexpected method", r.Method)
			w.WriteHeader(400)
		}
	}))
	defer s.Close()
	c := Config{S3Endpoint: s.URL, S3Region: "us-east-1", S3Key: "test", S3Secret: "test"}
	r := ObjectRequest{MetadataLocation: "s3://test/table/metadata/a.json", Selection: strings.Repeat("a", 64), Paths: []string{"s3://test/table/data/a.parquet", "s3://test/table/data/b.parquet"}}
	r.Count = 1
	r.Binding = &ObjectBinding{Store: ObjectStoreID(c.S3Endpoint, c.S3Region), Selection: r.Selection, Objects: []ObjectVersion{{r.Paths[0], "a-version"}, {r.Paths[1], "b-version"}}}
	if DeleteObjects(context.Background(), c, r) == nil {
		t.Fatal("missing index accepted")
	}
	for _, n := range []int{-1, 2, 256} {
		r.Index = &n
		if DeleteObjects(context.Background(), c, r) == nil {
			t.Fatal("invalid index accepted", n)
		}
	}
	if requests.Load() != 0 {
		t.Fatal("invalid frame dispatched")
	}
	n := 1
	r.Index = &n
	if err := DeleteObjects(context.Background(), c, r); err != nil || requests.Load() != 2 {
		t.Fatal("must issue exactly one DELETE and one HEAD", requests.Load(), err)
	}
}

func TestDeleteRangeReplaysOnlyFrozenVersions(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		// The first attempt loses verification on the second version.
		// A retry must repeat the entire acknowledged range from its start.
		n := 1 + (i%4)/2
		if i >= 4 {
			n = 1 + (i-4)/2
		}
		if !strings.HasSuffix(r.URL.Path, fmt.Sprintf("/%02d.parquet", n)) || r.URL.Query().Get("versionId") != fmt.Sprintf("version-%d", n) {
			t.Error("wrong target", r.URL)
		}
		switch {
		case i%2 == 0 && r.Method == "DELETE":
			w.WriteHeader(204)
		case i == 3 && r.Method == "HEAD":
			w.WriteHeader(403)
		case r.Method == "HEAD":
			w.WriteHeader(404)
		default:
			t.Error("unexpected method", r.Method)
			w.WriteHeader(400)
		}
	}))
	defer s.Close()
	c := Config{S3Endpoint: s.URL, S3Region: "us-east-1", S3Key: "test", S3Secret: "test"}
	start := 1
	r := ObjectRequest{MetadataLocation: "s3://test/table/metadata/a.json", Selection: strings.Repeat("a", 64), Index: &start}
	r.Binding = &ObjectBinding{Store: ObjectStoreID(c.S3Endpoint, c.S3Region), Selection: r.Selection}
	for i := 0; i < 18; i++ {
		path := fmt.Sprintf("s3://test/table/data/%02d.parquet", i)
		r.Paths = append(r.Paths, path)
		r.Binding.Objects = append(r.Binding.Objects, ObjectVersion{path, fmt.Sprintf("version-%d", i)})
	}
	for _, n := range []int{-1, 0, 17, 18} {
		r.Count = n
		if DeleteObjects(t.Context(), c, r) == nil || calls.Load() != 0 {
			t.Fatal("invalid range dispatched", n)
		}
	}
	r.Count = 3
	if err := DeleteObjects(t.Context(), c, r); err == nil || calls.Load() != 4 {
		t.Fatal("advanced after partial verification", calls.Load(), err)
	}
	if err := DeleteObjects(t.Context(), c, r); err != nil || calls.Load() != 10 {
		t.Fatal("failed to replay range", calls.Load(), err)
	}
}

func TestProjectionArtifactExactDelete(t *testing.T) {
	for _, version := range []string{"scalar-projection-artifact-v1", "typed-projection-artifact-v2"} {
		t.Run(version, func(t *testing.T) { testProjectionArtifactExactDelete(t, version) })
	}
}

func testProjectionArtifactExactDelete(t *testing.T, version string) {
	t.Helper()
	location := "s3://test/table/jsonstorage-projection-artifacts/" + version + "/12-0123456789abcdef-fedcba9876543210.parquet"
	var deletes atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/test/table/jsonstorage-projection-artifacts/"+version+"/12-0123456789abcdef-fedcba9876543210.parquet" {
			t.Error("wrong projection object", r.URL)
			w.WriteHeader(400)
			return
		}
		switch r.Method {
		case "DELETE":
			deletes.Add(1)
			w.WriteHeader(204)
		case "HEAD":
			if deletes.Load() == 0 {
				w.WriteHeader(200)
			} else {
				w.WriteHeader(404)
			}
		default:
			t.Error("unexpected method", r.Method)
			w.WriteHeader(400)
		}
	}))
	defer s.Close()
	c := Config{S3Endpoint: s.URL, S3Region: "us-east-1", S3Key: "test", S3Secret: "test"}
	if err := DeleteProjectionArtifact(context.Background(), c, ProjectionArtifactRequest{Location: location}); err != nil || deletes.Load() != 1 {
		t.Fatal(err, deletes.Load())
	}
	for _, unsafe := range []string{
		"s3://test/table/jsonstorage-projection-artifacts/unknown-v3/12-0123456789abcdef-fedcba9876543210.parquet",
		"s3://test/table/jsonstorage-projection-artifacts/typed-projection-artifact-v2/child/12-0123456789abcdef-fedcba9876543210.parquet",
		"s3://test/table/data/12-0123456789abcdef-fedcba9876543210.parquet",
		"s3://test/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/../12-0123456789abcdef-fedcba9876543210.parquet",
		"s3://other/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/12-0123456789abcdef-fedcba9876543210.parquet?x=1",
		"s3://test/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/12.parquet",
	} {
		if err := DeleteProjectionArtifact(context.Background(), c, ProjectionArtifactRequest{Location: unsafe}); err == nil {
			t.Fatal("unsafe projection path accepted", unsafe)
		}
	}
	if deletes.Load() != 1 {
		t.Fatal("unsafe path reached object store", deletes.Load())
	}
}

func TestVersionedProjectionDelete(t *testing.T) {
	for _, mode := range []string{"present", "missing", "denied", "unverified", "visible", "lost"} {
		t.Run(mode, func(t *testing.T) {
			var deletes, checks atomic.Int32
			const version = "v1+id"
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				id := r.URL.Query().Get("versionId")
				switch {
				case r.Method == "DELETE":
					if id != version {
						t.Errorf("delete did not bind exact version %q", id)
					}
					deletes.Add(1)
					if mode == "lost" {
						w.WriteHeader(503)
						return
					}
					w.WriteHeader(204)
				case r.Method == "HEAD" && id != "":
					if id != version || deletes.Load() != 1 {
						t.Error("wrong verification target")
					}
					checks.Add(1)
					if mode == "unverified" {
						w.WriteHeader(403)
						return
					}
					w.WriteHeader(404)
				case r.Method == "HEAD":
					if mode == "denied" {
						w.WriteHeader(403)
						return
					}
					if mode == "missing" || (deletes.Load() > 0 && mode != "visible") {
						w.WriteHeader(404)
						return
					}
					w.Header().Set("X-Amz-Version-Id", version)
				default:
					t.Errorf("unexpected request %s", r.Method)
					w.WriteHeader(400)
				}
			}))
			defer s.Close()
			c := Config{S3Endpoint: s.URL, S3Region: "us-east-1", S3Key: "test", S3Secret: "test"}
			req := ProjectionArtifactRequest{Location: "s3://test/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/12-0123456789abcdef-fedcba9876543210.parquet"}
			err := DeleteProjectionArtifact(context.Background(), c, req)
			if (err == nil) != (mode == "present" || mode == "missing") {
				t.Fatalf("unexpected delete result %v", err)
			}
			if mode == "lost" || mode == "present" {
				if err := DeleteProjectionArtifact(context.Background(), c, req); err != nil {
					t.Fatal("absent retry", err)
				}
			}
			want := int32(1)
			if mode == "missing" || mode == "denied" {
				want = 0
			}
			if deletes.Load() != want || (mode != "lost" && checks.Load() != want) {
				t.Fatal("delete/verify", deletes.Load(), checks.Load())
			}
		})
	}
}

func TestDiscardOwnershipAndVersion(t *testing.T) {
	const metadata = "s3://test/t/metadata/base.json"
	const manifest = "s3://test/t/metadata/next.avro"
	if _, err := (ObjectRequest{MetadataLocation: metadata}).objectPath(manifest); err == nil {
		t.Fatal("expanded ordinary expiration")
	}
	for _, mode := range []string{"ok", "foreign", "null", "outside", "nested", "not-closed", "lost-delete"} {
		t.Run(mode, func(t *testing.T) {
			var deleted atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				version := r.URL.Query().Get("versionId")
				if r.Method == "HEAD" && version == "" {
					owner, id := "attempt", "only-version"
					if strings.HasSuffix(r.URL.Path, ".avro") {
						if mode == "foreign" {
							owner = "other"
						}
						if mode == "null" {
							id = "null"
						}
					}
					w.Header().Set("X-Amz-Meta-"+attemptMetadata, owner)
					w.Header().Set("X-Amz-Version-Id", id)
					return
				}
				if version != "only-version" {
					t.Error("unfenced request")
					w.WriteHeader(400)
					return
				}
				if r.Method == "DELETE" {
					deleted.Add(1)
					if mode == "lost-delete" {
						w.WriteHeader(503)
						return
					}
					w.WriteHeader(204)
					return
				}
				if r.Method != "HEAD" {
					t.Error(r.Method)
				}
				w.WriteHeader(404)
			}))
			defer server.Close()
			files := map[string]bool{"s3://test/t/data/out.parquet": true, manifest: true}
			switch mode {
			case "outside":
				files["s3://test/other/metadata/out.avro"] = true
			case "nested":
				files["s3://test/t/metadata/more/out.avro"] = true
			case "not-closed":
				files[manifest] = false
			}
			err := discardUnpublished(t.Context(), Config{S3Endpoint: server.URL, S3Key: "test", S3Secret: "test", S3Region: "us-east-1"}, metadata, &budget{attemptID: "attempt", exclusive: files})
			expected := map[string]int32{"ok": 2, "not-closed": 1, "lost-delete": 1}[mode]
			if deleted.Load() != expected || (err == nil) != (mode == "ok" || mode == "not-closed") {
				t.Fatal(deleted.Load(), err)
			}
		})
	}
}

func TestManifestRangeVerifiesEveryVersion(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var verified [16]atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n int
		if _, err := fmt.Sscanf(r.URL.Path, "/test/table/metadata/%02d.avro", &n); err != nil || n < 0 || n >= len(verified) || r.URL.Query().Get("versionId") != fmt.Sprint(n+1) {
			t.Error("wrong target", r.URL)
			w.WriteHeader(400)
			return
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(204)
			return
		}
		if r.Method != http.MethodHead {
			t.Error("unexpected method", r.Method)
			w.WriteHeader(400)
			return
		}
		if n == 5 && fail.Load() {
			w.WriteHeader(403)
			return
		}
		verified[n].Add(1)
		w.WriteHeader(404)
	}))
	defer s.Close()
	c := Config{S3Endpoint: s.URL, S3Region: "us-east-1", S3Key: "test", S3Secret: "test"}
	first := 0
	r := ObjectRequest{ManifestGraph: true, MetadataLocation: "s3://test/table/metadata/a.json", Selection: strings.Repeat("c", 64), Index: &first, Count: 16}
	r.Binding = &ObjectBinding{Store: ObjectStoreID(c.S3Endpoint, c.S3Region), Selection: r.Selection}
	for i := range verified {
		path := fmt.Sprintf("s3://test/table/metadata/%02d.avro", i)
		r.Paths = append(r.Paths, path)
		r.Binding.Objects = append(r.Binding.Objects, ObjectVersion{path, fmt.Sprint(i + 1)})
	}
	if DeleteObjects(t.Context(), c, r) == nil {
		t.Fatal("partial verification accepted")
	}
	fail.Store(false)
	for i := range verified {
		verified[i].Store(0)
	}
	if err := DeleteObjects(t.Context(), c, r); err != nil {
		t.Fatal(err)
	}
	for i := range verified {
		if verified[i].Load() != 1 {
			t.Fatal("missing verification on replay", i)
		}
	}
}
