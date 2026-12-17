package architecture

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/records"
)

func joinRegressionCatalog(t *testing.T) scaleCatalog {
	t.Helper()
	c := scaleCatalog{Relationships: []scaleRelationship{{ID: "owns", From: "events", To: "people", Keys: [][2]string{{scalePath("account"), scalePath("account")}, {scalePath("owner"), scalePath("key")}}}}}
	for _, s := range []struct{ id, table, raw string }{{"events", "join_events", `{"account":"a0","owner":"u1","items":[{"label":"x","state":"ready"}]}`}, {"people", "join_people", `{"account":"a0","key":"u1"}`}} {
		cat, err := records.InferSample(context.Background(), []records.SampleRecord{{ID: "sample", Revision: 1, Data: json.RawMessage(s.raw)}})
		if err != nil {
			t.Fatal(err)
		}
		c.Sources = append(c.Sources, scaleSource{ID: s.id, Table: s.table, Fields: cat.Fields})
	}
	return c
}

func joinRegressionPlan() scalePlan {
	return scalePlan{Status: "proposed", Source: "events", Operation: "related_count", Relationship: "owns", Where: []scaleCondition{{scalePath("account"), "a0"}}, Any: []scaleAny{{Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "label"), "x"}, {scalePath("items", "*", "state"), "ready"}}}}}
}

func TestScaleExplicitSemiJoinCompilation(t *testing.T) {
	c := joinRegressionCatalog(t)
	sql, args, err := c.compile(joinRegressionPlan(), "tenant-a", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"SEMI JOIN", `r."join_key_0"=t."p_account"`, `r."join_key_1"=t."p_key"`, "r.tenant=$1", "t.tenant=$1"} {
		if !strings.Contains(sql, fragment) {
			t.Fatal("missing approved constraint", fragment, sql)
		}
	}
	for _, fragment := range []string{"DISTINCT", "SELECT *", "tenant-a", "EXISTS"} {
		if strings.Contains(sql, fragment) {
			t.Fatal("unexpected shape or unbound tenant", sql)
		}
	}
	if len(args) != 4 {
		t.Fatal("unexpected parameter count", args)
	}
}

func TestScaleSemiJoinRegression(t *testing.T) {
	if os.Getenv("ARCHITECTURE_SCALE_CAPACITY") != "1" {
		t.Skip("explicit native join regression only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := openLake(t, ctx, fmt.Sprintf("join_regression_%d", time.Now().UnixNano()), true)
	runSQL(t, ctx, db, `CREATE TABLE lake.join_events(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_owner VARCHAR,p_items STRUCT(label VARCHAR,state VARCHAR)[])`)
	runSQL(t, ctx, db, `CREATE TABLE lake.join_people(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_key VARCHAR)`)
	// Two source matches must not multiply each target; two distinct target
	// records with identical keys must both count. Wrong account/tenant, null
	// keys, absent/empty arrays and mismatched array elements must not match.
	runSQL(t, ctx, db, `INSERT INTO lake.join_events VALUES
	 ('a','s1','a0','u1',[{'label':'x','state':'ready'},{'label':'x','state':'ready'}]),
	 ('a','s2','a0','u1',[{'label':'x','state':'ready'}]),
	 ('a','split','a0','u2',[{'label':'x','state':'no'},{'label':'y','state':'ready'}]),
	 ('a','nullkey','a0',NULL,[{'label':'x','state':'ready'}]),
	 ('a','nullarray','a0','u3',NULL),('a','emptyarray','a0','u4',[]),
	 ('b','other-tenant','a0','u5',[{'label':'x','state':'ready'}]),
	 ('a','other-account','a1','u6',[{'label':'x','state':'ready'}]),
	 ('a','null-element','a0','u7',[NULL]),
	 ('a','null-fields','a0','u8',[{'label':NULL,'state':'ready'},{'label':'x','state':NULL}]),
	 ('a','emptykey','a0','',[{'label':'x','state':'ready'}])`)
	runSQL(t, ctx, db, `INSERT INTO lake.join_people VALUES
	 ('a','t1','a0','u1'),('a','t2','a0','u1'),('a','wrong-account','a1','u1'),
	 ('b','wrong-tenant','a0','u1'),('a','split','a0','u2'),('a','nullkey','a0',NULL),
	 ('a','nullarray','a0','u3'),('a','emptyarray','a0','u4'),('a','other-tenant-source','a0','u5'),
	 ('a','other-account-source','a0','u6'),('a','emptykey','a0',''),
	 ('a','null-element','a0','u7'),('a','null-fields','a0','u8')`)
	c := joinRegressionCatalog(t)
	p := joinRegressionPlan()
	check := func(expected int64) {
		stmt, args, err := c.compile(p, "a", true)
		if err != nil {
			t.Fatal(err)
		}
		var got int64
		if err := db.QueryRowContext(ctx, stmt, args...).Scan(&got); err != nil || got != expected {
			t.Fatal("semi-join counterexample failed", got, expected, err)
		}
	}
	check(3) // two target records for u1, one valid empty-string key.
	p.Any = []scaleAny{{Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "label"), "x"}}}, {Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "state"), "ready"}}}}
	check(5) // independent predicates additionally match u2 and u8.
	runSQL(t, ctx, db, `DELETE FROM lake.join_events WHERE id IN ('s1','s2')`)
	check(3)
	t.Log("SEMI_JOIN_REGRESSION_COMPLETE")
}
