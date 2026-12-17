package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type mutationOwnerConnector struct {
	claimConnector
	wire              []byte
	missing, inserted bool
	wantOwner         any
}

func (c *mutationOwnerConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *mutationOwnerConnector) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.HasPrefix(q, "SELECT guard") {
		if !strings.Contains(q, "FOR SHARE") {
			c.t.Error("missing owner retirement lock")
		}
		if c.missing {
			return &claimRows{columns: []string{"guard"}}, nil
		}
		return &claimRows{[]string{"guard"}, []driver.Value{c.wire}}, nil
	}
	if strings.HasPrefix(q, "INSERT INTO lake_admission.mutation_uses") {
		if len(args) != 7 || args[6].Value != c.wantOwner {
			c.t.Fatal("incorrect attempt owner", args)
		}
		c.inserted = true
		return &claimRows{[]string{"token"}, []driver.Value{args[2].Value}}, nil
	}
	return nil, errors.New("unexpected SQL")
}

func TestMutationOwnerRegistration(t *testing.T) {
	for _, mode := range []string{"matching", "missing", "different-guard", "unguarded-row", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			binding := &queryGuardBinding{Version: 1, Namespace: "ns", Owner: strings.Repeat("a", 48), Inode: "42"}
			wire, _ := json.Marshal(binding)
			connector := &mutationOwnerConnector{claimConnector: claimConnector{t: t}, wire: wire, wantOwner: binding.Owner}
			db := sql.OpenDB(connector)
			defer db.Close()
			a := &Admission{control: db, namespace: "ns", mutationOwner: &queryOwner{id: binding.Owner, guard: binding}}
			switch mode {
			case "missing":
				connector.missing = true
			case "different-guard":
				connector.wire = []byte(`{"version":1,"inode":"43"}`)
			case "unguarded-row":
				connector.wire = nil
			case "legacy":
				a.mutationOwner = nil
				connector.wantOwner = nil
			}
			tx, err := db.BeginTx(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			token, err := a.registerMutationUse(context.Background(), tx, "scope", "publication", 1)
			want := mode == "matching" || mode == "legacy"
			if connector.inserted != want || (token != "") != want || want && err != nil || !want && !errors.Is(err, ErrEvidence) {
				t.Fatal("registration outcome", connector.inserted, token, err)
			}
		})
	}
}

func TestProcessAdmissionRequiresGuard(t *testing.T) {
	t.Setenv(queryProcessGuardFDEnv, "")
	db := sql.OpenDB(&claimConnector{t: t})
	defer db.Close()
	if _, err := NewProcessAdmission(db, &Store{}, "namespace", strings.Repeat("a", 48)); !errors.Is(err, ErrEvidence) {
		t.Fatal("unguarded mutation owner accepted", err)
	}
}
