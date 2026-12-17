package ingest

import (
	"database/sql"
	"testing"
)

func TestProgressRejectsAnUnscopedStore(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "managedDevices"}
	if _, err := NewProgress(nil, "ingest", spec); err == nil {
		t.Fatal("nil database accepted")
	}
	if _, err := NewProgress(&sql.DB{}, "Ingest", spec); err == nil {
		t.Fatal("namespace accepted")
	}
	if _, err := NewProgress(&sql.DB{}, "ingest", Spec{}); err == nil {
		t.Fatal("empty collection accepted")
	}
}
