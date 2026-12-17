package lakemaintenance

import (
	"slices"
	"strings"
	"testing"
)

func TestExpirationRequest(t *testing.T) {
	good := ExpirationRequest{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://bucket/table/metadata/base.json", SnapshotID: 3, Digest: strings.Repeat("a", 64), Expire: []int64{1, 2}, Retain: []int64{3, 4}}
	if !good.valid() {
		t.Fatal("valid frozen request refused")
	}
	long := good
	long.Retain = nil
	for id := int64(3); id < 100; id++ {
		long.Retain = append(long.Retain, id)
	}
	if !long.valid() {
		t.Fatal("incrementally proven history refused")
	}
	for id := int64(100); id < 10000; id++ {
		long.Retain = append(long.Retain, id)
	}
	if long.valid() {
		t.Fatal("oversized command frame accepted")
	}
	for _, edit := range []func(*ExpirationRequest){
		func(r *ExpirationRequest) { r.Expire = nil },
		func(r *ExpirationRequest) { r.Expire = []int64{2, 1} },
		func(r *ExpirationRequest) { r.Expire = []int64{1, 1} },
		func(r *ExpirationRequest) { r.Expire = []int64{1, 3} },
		func(r *ExpirationRequest) { r.Retain = []int64{4} },
		func(r *ExpirationRequest) { r.Retain = []int64{4, 3} },
		func(r *ExpirationRequest) { r.SnapshotID = 0 },
		func(r *ExpirationRequest) { r.Digest = strings.Repeat("z", 64) },
		func(r *ExpirationRequest) { r.Expire = make([]int64, 17) },
		func(r *ExpirationRequest) { r.MetadataLocation = strings.Repeat("x", 4097) },
	} {
		r := good
		r.Expire = slices.Clone(good.Expire)
		r.Retain = slices.Clone(good.Retain)
		edit(&r)
		if r.valid() {
			t.Fatalf("accepted invalid request %+v", r)
		}
	}
}
