package lakerecords

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestOperationBindingAndExpiry(t *testing.T) {
	a := &Admission{namespace: "test"}
	key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "collection"}, RecordID: "id"}
	now := time.Unix(1700000000, 0).UTC()
	p := policyState{secret: []byte(strings.Repeat("x", 32)), now: now}
	body := fmt.Sprintf("lq1.%d.%d.%s", now.UnixMicro(), now.Add(time.Hour).UnixMicro(), strings.Repeat("01", 16))
	op := body + "." + hex.EncodeToString(operationMAC(p.secret, a.namespace, key, body))
	if expiry, err := a.tokenExpiry(p, key, op); err != nil || !expiry.Equal(now.Add(time.Hour)) {
		t.Fatalf("valid token: %v %v", expiry, err)
	}
	for _, bad := range []string{"legacy", op + "a", strings.Replace(op, "lq1", "lq2", 1), strings.Replace(op, partsExpiry(body), fmt.Sprint(now.Add(2*time.Hour).UnixMicro()), 1)} {
		if _, err := a.tokenExpiry(p, key, bad); !errors.Is(err, ErrInvalidOperation) {
			t.Fatalf("invalid token: %v", err)
		}
	}
	for _, other := range []jsonprofile.RecordKey{
		{Collection: jsonprofile.Collection{TenantID: "other", CollectionID: key.CollectionID}, RecordID: key.RecordID},
		{Collection: jsonprofile.Collection{TenantID: key.TenantID, CollectionID: "other"}, RecordID: key.RecordID},
		{Collection: key.Collection, RecordID: "other"},
	} {
		if _, err := a.tokenExpiry(p, other, op); !errors.Is(err, ErrInvalidOperation) {
			t.Fatal("cross-key token accepted")
		}
	}
	other := &Admission{namespace: "other"}
	if _, err := other.tokenExpiry(p, key, op); !errors.Is(err, ErrInvalidOperation) {
		t.Fatal("cross-namespace token accepted")
	}
	p.now = now.Add(time.Hour)
	if _, err := a.tokenExpiry(p, key, op); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired token: %v", err)
	}
	p.now = now.Add(-time.Second)
	if _, err := a.tokenExpiry(p, key, op); !errors.Is(err, ErrInvalidOperation) || !strings.Contains(err.Error(), "1000000 microseconds ahead") {
		t.Fatal("future token accepted")
	}
}

func partsExpiry(s string) string { return strings.Split(s, ".")[2] }

func TestBatchTokenClockRecovery(t *testing.T) {
	a := &Admission{namespace: "batch-clock"}
	now := time.Unix(1700000000, 0).UTC()
	p := policyState{secret: []byte(strings.Repeat("x", 32)), now: now}
	var input []Mutation
	for i, delay := range []time.Duration{time.Millisecond, 20 * time.Millisecond, 100 * time.Millisecond} {
		key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "collection"}, RecordID: fmt.Sprint(i)}
		body := fmt.Sprintf("lq1.%d.%d.%s", now.Add(delay).UnixMicro(), now.Add(time.Hour).UnixMicro(), strings.Repeat("01", 16))
		input = append(input, Mutation{Key: key, OperationID: body + "." + hex.EncodeToString(operationMAC(p.secret, a.namespace, key, body))})
	}
	_, err := a.batchTokenExpiries(p, input)
	var behind *operationClockBehind
	if !errors.As(err, &behind) || behind.delay != 100*time.Millisecond {
		t.Fatalf("retry did not cover latest batch issuance: %v", err)
	}
	// Waiting for just the first token would still leave later tokens invalid.
	p.now = now.Add(2 * time.Millisecond)
	_, err = a.batchTokenExpiries(p, input)
	if !errors.As(err, &behind) || behind.delay != 98*time.Millisecond {
		t.Fatal(err)
	}
	p.now = now.Add(101 * time.Millisecond)
	expiries, err := a.batchTokenExpiries(p, input)
	if err != nil || len(expiries) != 3 {
		t.Fatal(expiries, err)
	}
	for _, expiry := range expiries {
		if !expiry.Equal(now.Add(time.Hour)) {
			t.Fatal("expiry extended")
		}
	}
	p.now = now
	bad := append(append([]Mutation(nil), input...), Mutation{Key: input[0].Key, OperationID: "invalid"})
	if _, err = a.batchTokenExpiries(p, bad); !errors.Is(err, ErrInvalidOperation) || errors.As(err, &behind) {
		t.Fatalf("bad signature masked by clock retry: %v", err)
	}
	p.now = now.Add(time.Hour)
	if _, err = a.batchTokenExpiries(p, input); !errors.Is(err, ErrExpired) {
		t.Fatalf("expiry masked: %v", err)
	}
}

func TestPolicyValidation(t *testing.T) {
	if err := DefaultAdmissionPolicy().validate(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		p := DefaultAdmissionPolicy()
		switch i {
		case 0:
			p.PendingRecords = 0
		case 1:
			p.PendingBytes = 0
		case 2:
			p.Receipts = 0
		case 3:
			p.ReceiptTTL = time.Millisecond
		case 4:
			p.ReceiptTTL = 31 * 24 * time.Hour
		case 5:
			p.CleanupBatch = 4097
		}
		if p.validate() == nil {
			t.Fatalf("invalid policy accepted: %d", i)
		}
	}
}

func TestPublicationDecision(t *testing.T) {
	m := Mutation{OperationID: "new", Raw: []byte(" {\"x\":1} ")}
	h := Record{Revision: 4, OperationID: "old", Raw: append([]byte(nil), m.Raw...)}
	p, err := candidatePlan(m, h, true, 4, 1)
	if err != nil || !p.Unchanged || p.Revision != 4 || p.Operation != "old" || !validPlan(p, m, 4) {
		t.Fatalf("no-op: %+v %v", p, err)
	}
	m.Raw = []byte(`{"x":1}`)
	p, err = candidatePlan(m, h, true, 4, 1)
	if err != nil || p.Unchanged || p.Revision != 5 {
		t.Fatalf("whitespace change: %+v %v", p, err)
	}
	h.Revision, h.OperationID, h.Raw = 5, m.OperationID, m.Raw
	p, err = candidatePlan(m, h, true, 4, 1)
	if err != nil || p.Unchanged || p.Revision != 5 {
		t.Fatalf("unknown commit is not a no-op: %+v %v", p, err)
	}
	if _, err = candidatePlan(m, h, true, 3, 1); !errors.Is(err, ErrEvidence) {
		t.Fatal("unexpected successor accepted")
	}
	if _, err = candidatePlan(m, Record{}, false, 4, 1); !errors.Is(err, ErrEvidence) {
		t.Fatal("missing head accepted")
	}
}
