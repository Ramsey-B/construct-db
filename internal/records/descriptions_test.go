package records

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func metadataMutation(tenant string, revision int64) CatalogMutation {
	return CatalogMutation{TenantID: tenant, ExpectedRevision: &revision}
}
func scopedPut(t *testing.T, s *Store, tenant, id, collection, data string) {
	t.Helper()
	metadata, _ := json.Marshal(map[string]string{"collection": collection})
	if _, err := s.Write(context.Background(), tenant, []Input{{RecordID: id, Data: json.RawMessage(data), Metadata: metadata}}, false, ""); err != nil {
		t.Fatal(err)
	}
}
func addScope(t *testing.T, s *Store, tenant, id string, selector Scope) CatalogMutationResult {
	t.Helper()
	out, err := s.PutCatalogScope(context.Background(), id, ScopeWrite{CatalogMutation: metadataMutation(tenant, 0), Selector: selector})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func addDescription(t *testing.T, s *Store, tenant, id string, d DescriptionBody) CatalogMutationResult {
	t.Helper()
	out, err := s.PutDescription(context.Background(), id, DescriptionWrite{CatalogMutation: metadataMutation(tenant, 0), Description: d})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func resolveDescriptions(t *testing.T, s *Store, in DescriptionResolveRequest) DescriptionResolution {
	t.Helper()
	out, err := s.ResolveDescriptions(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestDescriptionScopeAndFieldResolution(t *testing.T) {
	s := newStore(t)
	tenant := "t"
	scopedPut(t, s, tenant, "o1", "orders", `{"ref":"c1","items":[{"code":"x"}],"a.b":true,"a":{"b":false}}`)
	scopedPut(t, s, tenant, "o2", "orders", `{"ref":"c2"}`)
	scopedPut(t, s, tenant, "s1", "shipments", `{"ref":"destination"}`)
	scopedPut(t, s, "foreign", "o1", "orders", `{"ref":"secret"}`)
	addScope(t, s, tenant, "orders", Scope{Collections: []string{"orders"}})
	addScope(t, s, tenant, "shipments", Scope{Collections: []string{"shipments"}})
	addDescription(t, s, tenant, "general", DescriptionBody{TenantWide: true, Text: "Common tenant context"})
	addDescription(t, s, tenant, "orders", DescriptionBody{ScopeID: "orders", Text: "Purchase orders"})
	addDescription(t, s, tenant, "buyer", DescriptionBody{ScopeID: "orders", Text: "Purchaser reference", Field: &FieldTarget{Segments: []Segment{{Key: "ref"}}}})
	addDescription(t, s, tenant, "destination", DescriptionBody{ScopeID: "shipments", Text: "Delivery destination", Field: &FieldTarget{Segments: []Segment{{Key: "ref"}}}})
	addDescription(t, s, tenant, "item", DescriptionBody{ScopeID: "orders", Text: "Product code", Field: &FieldTarget{Segments: []Segment{{Key: "items"}, {Array: true}, {Key: "code"}}}})
	addDescription(t, s, tenant, "literal", DescriptionBody{ScopeID: "orders", Text: "Literal key", Field: &FieldTarget{Segments: []Segment{{Key: "a.b"}}}})
	addDescription(t, s, tenant, "absent", DescriptionBody{ScopeID: "orders", Text: "Expected optional field", Field: &FieldTarget{Segments: []Segment{{Key: "missing"}}}})
	addDescription(t, s, "foreign", "general", DescriptionBody{TenantWide: true, Text: "Private foreign description"})
	out := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: tenant})
	if out.RecordCount != 3 || len(out.Descriptions) != 7 || !out.CoverageComplete {
		t.Fatal(out)
	}
	byID := map[string]ResolvedDescription{}
	for _, d := range out.Descriptions {
		byID[d.Entry.ID] = d
	}
	if byID["general"].Applicability != "all_current_records" || byID["buyer"].MatchingRecords != 2 || byID["buyer"].FieldRecords != 2 || byID["buyer"].Applicability != "partial" {
		t.Fatal(byID)
	}
	if byID["item"].BindingStatus != "partially_observed" || byID["item"].FieldRecords != 1 || byID["absent"].BindingStatus != "unresolved" {
		t.Fatal(byID)
	}
	if len(byID["literal"].FieldIDs) != 1 || len(byID["destination"].FieldIDs) != 1 {
		t.Fatal(byID)
	}
	// Both schemas with the same shape can share a cohort/field ID. Applicability
	// and counts must still be scoped by the actual record's collection.
	for _, pair := range out.Overlaps {
		if pair == [2]string{"buyer", "destination"} {
			t.Fatal("disjoint meanings overlapped")
		}
	}
	narrow := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: tenant, Scope: Scope{Collections: []string{"orders"}}, Field: &FieldTarget{Segments: []Segment{{Key: "ref"}}}})
	if narrow.RecordCount != 2 || len(narrow.Descriptions) != 3 {
		t.Fatal(narrow)
	}
	for _, d := range narrow.Descriptions {
		if d.Entry.ID == "destination" {
			t.Fatal("leaked meaning across collections")
		}
	}
	// Structural selectors intersect across dimensions and union within lists.
	addScope(t, s, tenant, "both", Scope{Collections: []string{"shipments", "orders", "orders"}, CohortIDs: []string{byID["destination"].Entry.ID}}) // Unknown cohort selects nothing, never everything.
	addDescription(t, s, tenant, "empty", DescriptionBody{ScopeID: "both", Text: "Future subset"})
	empty := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: tenant, Scope: Scope{Collections: []string{"new"}}})
	if empty.RecordCount != 0 || len(empty.Descriptions) != 1 || empty.Descriptions[0].Applicability != "no_matching_records" {
		t.Fatal(empty)
	}
}

func TestDescriptionMutationIsolationAndVersioning(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	scopedPut(t, s, "t", "r", "orders", `{"ref":"c"}`)
	plan, err := s.ValidateQuery(ctx, Plan{PlanVersion: 1, TenantID: "t", Aggregate: &Aggregate{Op: "record_count"}})
	if err != nil {
		t.Fatal(err)
	}
	scope := addScope(t, s, "t", "subset", Scope{Collections: []string{"orders"}})
	if scope.CatalogVersion == plan.Plan.CatalogVersion {
		t.Fatal("metadata did not advance version")
	}
	_, err = s.ExecuteQuery(ctx, plan.Plan)
	assertCode(t, err, "stale_snapshot")
	in := DescriptionWrite{CatalogMutation: metadataMutation("t", 0), Description: DescriptionBody{ScopeID: "subset", Text: "Purchases"}}
	in.IdempotencyKey = "retry"
	first, err := s.PutDescription(ctx, "d", in)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := s.PutDescription(ctx, "d", in)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatal(replay, err)
	}
	in.Description.Text = "Different"
	_, err = s.PutDescription(ctx, "d", in)
	assertCode(t, err, "idempotency_conflict")
	_, err = s.DeleteCatalogMetadata(ctx, "scope", "subset", metadataMutation("t", 1))
	assertCode(t, err, "catalog_dependency")
	_, err = s.PutDescription(ctx, "foreign", DescriptionWrite{CatalogMutation: metadataMutation("other", 0), Description: DescriptionBody{ScopeID: "subset", Text: "No foreign scopes"}})
	assertCode(t, err, "not_found")
	old := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"})
	_, err = s.PutCatalogScope(ctx, "subset", ScopeWrite{CatalogMutation: metadataMutation("t", 1), Selector: Scope{Collections: []string{"shipments"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.ResolveDescriptions(ctx, DescriptionResolveRequest{TenantID: "t", CatalogVersion: old.CatalogVersion})
	assertCode(t, err, "stale_snapshot")
	now := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"})
	if now.Descriptions[0].MatchingRecords != 0 {
		t.Fatal(now)
	}
	deleted, err := s.DeleteCatalogMetadata(ctx, "description", "d", metadataMutation("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	if deleted.Entry.Revision != 2 || !deleted.Entry.Deleted || deleted.Entry.Description != nil {
		t.Fatal(deleted)
	}
	again, err := s.DeleteCatalogMetadata(ctx, "description", "d", metadataMutation("t", 2))
	if err != nil || again.Entry.Revision != 2 {
		t.Fatal(again, err)
	}
	_, err = s.PutDescription(ctx, "d", DescriptionWrite{CatalogMutation: metadataMutation("t", 0), Description: DescriptionBody{TenantWide: true, Text: "Stale create"}})
	assertCode(t, err, "revision_conflict")
	_, err = s.DeleteCatalogMetadata(ctx, "scope", "subset", metadataMutation("t", 2))
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"}); len(got.Descriptions) != 0 {
		t.Fatal(got)
	}
}

func TestDescriptionDynamicBindingsAndOverlap(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	addScope(t, s, "t", "subset", Scope{Collections: []string{"orders"}})
	f := &FieldTarget{Segments: []Segment{{Key: "status"}}}
	addDescription(t, s, "t", "a", DescriptionBody{ScopeID: "subset", Field: f, Text: "active means not cancelled"})
	addDescription(t, s, "t", "b", DescriptionBody{ScopeID: "subset", Field: f, Text: "active means paid"})
	if got := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"}); got.Descriptions[0].BindingStatus != "unresolved" {
		t.Fatal(got)
	}
	scopedPut(t, s, "t", "r", "orders", `{"status":"active"}`)
	got := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"})
	if len(got.Overlaps) != 1 || got.Descriptions[0].BindingStatus != "observed" {
		t.Fatal(got)
	}
	// No interpretation of prose, precedence, coercion, or changes to the payload.
	r, err := s.Get(ctx, "t", "r")
	if err != nil || string(r.Data) != `{"status":"active"}` {
		t.Fatal(r, err)
	}
	scopedPut(t, s, "t", "r", "orders", `{"other":true}`)
	got = resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"})
	if got.Descriptions[0].BindingStatus != "unresolved" || len(got.Descriptions[0].FieldIDs) != 0 {
		t.Fatal(got)
	}
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "r"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	if got = resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"}); got.RecordCount != 0 {
		t.Fatal(got)
	}
}

func TestDescriptionPaginationValidationAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, id := range []string{"a", "b", "c"} {
		addDescription(t, s, "t", id, DescriptionBody{TenantWide: true, Text: "Context " + id})
	}
	page, err := s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "t", Limit: 1})
	if err != nil || page.NextAfter != "a" {
		t.Fatal(page, err)
	}
	next, err := s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "t", Limit: 2, After: page.NextAfter, CatalogVersion: page.CatalogVersion})
	if err != nil || len(next.Entries) != 2 || next.Entries[0].ID != "b" || next.NextAfter != "" {
		t.Fatal(next, err)
	}
	_, err = s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "t", After: "a"})
	assertCode(t, err, "invalid_request")
	_, err = s.PutCatalogScope(ctx, "empty", ScopeWrite{CatalogMutation: metadataMutation("t", 0)})
	assertCode(t, err, "invalid_request")
	for _, d := range []DescriptionBody{{Text: "unscoped"}, {TenantWide: true, ScopeID: "x", Text: "both"}, {TenantWide: true, Text: " "}, {TenantWide: true, Text: "x", Field: &FieldTarget{}}, {TenantWide: true, Text: "x", Field: &FieldTarget{Segments: []Segment{{Array: true, Key: "bad"}}}}} {
		_, err = s.PutDescription(ctx, "invalid", DescriptionWrite{CatalogMutation: metadataMutation("t", 0), Description: d})
		assertCode(t, err, "invalid_request")
	}
	_, err = s.PutDescription(ctx, "large", DescriptionWrite{CatalogMutation: metadataMutation("t", 0), Description: DescriptionBody{TenantWide: true, Text: strings.Repeat("a", 4097)}})
	assertCode(t, err, "too_large")
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	restarted, err := s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "t", Limit: 1})
	if err != nil || !reflect.DeepEqual(restarted, page) {
		t.Fatal(restarted, err)
	}
	other, err := s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "other"})
	if err != nil || len(other.Entries) != 0 {
		t.Fatal(other, err)
	}
	addDescription(t, s, "t", "d", DescriptionBody{TenantWide: true, Text: "new"})
	_, err = s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "t", After: page.NextAfter, CatalogVersion: page.CatalogVersion})
	assertCode(t, err, "stale_snapshot")
}

func TestDescriptionBoundsAndConcurrentRevision(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, text := range []string{"first", "second"} {
		wg.Add(1)
		go func(text string) {
			defer wg.Done()
			_, err := s.PutDescription(ctx, "race", DescriptionWrite{CatalogMutation: metadataMutation("t", 0), Description: DescriptionBody{TenantWide: true, Text: text}})
			results <- err
		}(text)
	}
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else {
			assertCode(t, err, "revision_conflict")
		}
	}
	if success != 1 {
		t.Fatal(success)
	}
	// A long multi-byte description is bounded in bytes, not runes.
	_, err := s.PutDescription(ctx, "large", DescriptionWrite{CatalogMutation: metadataMutation("t", 0), Description: DescriptionBody{TenantWide: true, Text: strings.Repeat("界", 1400)}})
	assertCode(t, err, "too_large")
	for i := 0; i < 65; i++ {
		addDescription(t, s, "paged", fmt.Sprintf("%03d", i), DescriptionBody{TenantWide: true, Text: strings.Repeat("x", 4096)})
	}
	page, err := s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "paged", Limit: 100})
	if err != nil || page.NextAfter == "" {
		t.Fatal(page.NextAfter, err)
	}
	encoded, _ := json.Marshal(page)
	if len(encoded) > maxMetadataResponseBytes {
		t.Fatal(len(encoded))
	}
	next, err := s.ListCatalogMetadata(ctx, "description", CatalogListRequest{TenantID: "paged", After: page.NextAfter, CatalogVersion: page.CatalogVersion, Limit: 100})
	if err != nil || len(page.Entries)+len(next.Entries) != 65 {
		t.Fatal(err)
	}
	_, err = s.ResolveDescriptions(ctx, DescriptionResolveRequest{TenantID: "paged"})
	assertCode(t, err, "result_too_large")
	// Preflight rejects oversized profiles before decoding them or returning partial context.
	put(t, s, "t", "r", `{"a":true}`)
	if _, err = s.db.Exec("UPDATE description_summary_state SET overflow=true WHERE tenant_id='t'"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE record_profiles SET profile=? WHERE tenant_id='t'", strings.Repeat(" ", maxResolutionBytes+1)); err != nil {
		t.Fatal(err)
	}
	_, err = s.ResolveDescriptions(ctx, DescriptionResolveRequest{TenantID: "t"})
	assertCode(t, err, "budget_exceeded")
}

func TestCatalogEntryEncodingBound(t *testing.T) {
	s := newStore(t)
	values := []string{}
	for i := 0; i < 32; i++ {
		values = append(values, fmt.Sprintf("%02d", i)+strings.Repeat("\x01", 2000))
	}
	_, err := s.PutCatalogScope(context.Background(), "large", ScopeWrite{CatalogMutation: metadataMutation("t", 0), Selector: Scope{Collections: values}})
	assertCode(t, err, "too_large")
	list, err := s.ListCatalogMetadata(context.Background(), "scope", CatalogListRequest{TenantID: "t"})
	if err != nil || len(list.Entries) != 0 || list.CatalogVersion != "fields-v2:0" {
		t.Fatal(list, err)
	}
	// Continuation IDs can expand six-fold when JSON escaped. Every page,
	// including next_after, must stay within the response cap.
	for i := 0; i < 20; i++ {
		addDescription(t, s, "escaped", fmt.Sprintf("%03d", i)+strings.Repeat("\x01", 1800), DescriptionBody{TenantWide: true, Text: strings.Repeat("x", 4096)})
	}
	request := CatalogListRequest{TenantID: "escaped", Limit: 100}
	total := 0
	for {
		page, err := s.ListCatalogMetadata(context.Background(), "description", request)
		if err != nil {
			t.Fatal(err)
		}
		encoded, _ := json.Marshal(page)
		if len(encoded) > maxMetadataResponseBytes {
			t.Fatalf("oversized page: %d", len(encoded))
		}
		total += len(page.Entries)
		if page.NextAfter == "" {
			break
		}
		request.After, request.CatalogVersion = page.NextAfter, page.CatalogVersion
	}
	if total != 20 {
		t.Fatal(total)
	}
}
