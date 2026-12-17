package schemapg

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestWholeProfilePublicationRefusesFieldPartitions(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "s", Snapshot: "1"}
	p, err := jsonprofile.NewRange(source, jsonprofile.DefaultLimits(), jsonprofile.FieldRange{})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Observe([]byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	// A nil DB proves the guard runs before a transaction or catalog mutation.
	r := &Repository{}
	for _, version := range []string{jsonprofile.RangeVersion, jsonprofile.Version} {
		summary := p.Summary()
		summary.Version = version
		if _, err := r.Replace(context.Background(), 0, summary); !errors.Is(err, schemacatalog.ErrNotReady) {
			t.Fatal("range accepted by old publisher", err)
		}
		if _, _, err := indexPayload(summary); !errors.Is(err, schemacatalog.ErrNotReady) {
			t.Fatal("range accepted by whole-profile index", err)
		}
	}
}

func TestIndexPayloadAndLongPathKeys(t *testing.T) {
	p := jsonprofile.Summary{Fields: []jsonprofile.Field{{ID: "id", Path: `$["Ä"]`, Types: map[string]int64{"string": 1}}}}
	h, b, err := indexPayload(p)
	if err != nil {
		t.Fatal(err)
	}
	var header jsonprofile.Summary
	if json.Unmarshal(h, &header) != nil || len(header.Fields) != 0 || !strings.Contains(string(b), `ä`) || p.Fields[0].Path != `$["Ä"]` {
		t.Fatal("header/index separation", string(h), string(b))
	}
	path := strings.Repeat("Ä", 1600)
	if len(pathPrefix(path)) != 512 || len(pathPrefix("")) != 0 {
		t.Fatal("unbounded index key")
	}
	p.Fields[0].Path = path
	if _, _, err = indexPayload(p); err != nil {
		t.Fatal("valid long path refused", err)
	}
	p.Fields = append(p.Fields, p.Fields[0])
	if _, _, err = indexPayload(p); err == nil {
		t.Fatal("duplicate fields accepted")
	}
}
