package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Isolates cache/control behavior; this is not bucket or model evidence.
func TestSchemaMetadataCacheSequentialReuse(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated control database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schemaMetadataCacheDDL); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("cache-sweep-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "test", CollectionID: "cache"}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 2; pass++ {
		// Fresh adapter, same durable cache, no process-local reuse.
		s := &schemaSnapshot{reader: &QueryReader{admission: &Admission{control: db, namespace: namespace}}, collection: c}
		hits, misses, writes, loads := 0, 0, 0, 0
		var evicted int64
		var lookup, load, write time.Duration
		observed := WithMetadataCacheObserver(ctx, func(e MetadataCacheEvent) {
			if e.Hit {
				hits++
			}
			if e.Miss {
				misses++
			}
			if e.Written {
				writes++
			}
			evicted += e.Evicted
			lookup += e.Lookup
			load += e.Load
			write += e.Write
		})
		for i := 0; i < 768; i++ {
			want := strings.Repeat("x", 256)
			got, e := s.cachedMetadata(observed, hashString(fmt.Sprint(i)), func() ([]byte, error) { loads++; return []byte(want), nil })
			if e != nil || string(got) != want {
				t.Fatal(i, e)
			}
		}
		t.Logf("sweep=%d hits=%d misses=%d loads=%d writes=%d evicted=%d lookup_ms=%d load_ms=%d write_ms=%d", pass, hits, misses, loads, writes, evicted, lookup.Milliseconds(), load.Milliseconds(), write.Milliseconds())
		if pass == 0 && (hits != 0 || misses != 768 || writes != 768 || loads != 768 || evicted != 0) {
			t.Fatal("cold cache did not retain small pages", hits, misses, writes, loads, evicted)
		}
		if pass == 1 && (hits != 768 || misses != 0 || writes != 0 || loads != 0 || evicted != 0) {
			t.Fatal("immutable sequential sweep churned", hits, misses, writes, loads, evicted)
		}
	}
}

func TestSchemaMetadataCacheBudgets(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated control database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schemaMetadataCacheDDL); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"bytes", "rows"} {
		t.Run(mode, func(t *testing.T) {
			namespace := fmt.Sprintf("cache-budget-%s-%d", mode, time.Now().UnixNano())
			c := jsonprofile.Collection{TenantID: "test", CollectionID: "budget"}
			scope := scopeKey(c)
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scope, c.TenantID, c.CollectionID); err != nil {
				t.Fatal(err)
			}
			count, size := schemaMetadataCacheEntries, 2
			if mode == "bytes" {
				count, size = schemaMetadataCacheTotalBytes/schemaMetadataCacheBytes, schemaMetadataCacheBytes
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.schema_metadata_cache(namespace,scope,cache_key,payload,checksum)
SELECT $1,$2,repeat('0',32)||md5(i::text),convert_to(repeat('x',$4),'UTF8'),repeat('0',64) FROM generate_series(1,$3::int) i`, namespace, scope, count, size); err != nil {
				t.Fatal(err)
			}
			s := &schemaSnapshot{reader: &QueryReader{admission: &Admission{control: db, namespace: namespace}}, collection: c}
			key, payload := hashString("new"), []byte(strings.Repeat("n", 256))
			var event MetadataCacheEvent
			if _, err := s.cachedMetadata(WithMetadataCacheObserver(ctx, func(e MetadataCacheEvent) { event = e }), key, func() ([]byte, error) { return payload, nil }); err != nil {
				t.Fatal(err)
			}
			var rows int
			var bytes int64
			if err := db.QueryRowContext(ctx, `SELECT count(*),sum(octet_length(payload)) FROM lake_admission.schema_metadata_cache WHERE namespace=$1 AND scope=$2`, namespace, scope).Scan(&rows, &bytes); err != nil {
				t.Fatal(err)
			}
			if rows != count || bytes != int64((count-1)*size+len(payload)) || bytes > schemaMetadataCacheTotalBytes || event.Evicted != 1 || !event.Written {
				t.Fatal("budget", rows, bytes, event)
			}
			if _, err := s.cachedMetadata(ctx, key, func() ([]byte, error) { t.Fatal("newest entry evicted"); return nil, nil }); err != nil {
				t.Fatal(err)
			}
			t.Logf("%s bound rows=%d bytes=%d evicted=%d", mode, rows, bytes, event.Evicted)
		})
	}
}
