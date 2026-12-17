package lakerecords

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type projectionCrashInput struct {
	State                               projectionRegistration
	Namespace, Prefix, ID, Pin, Binding string
	Layout                              []scalarProjection
	Unregister                          bool
	RegisteredOnly                      bool
}

func killProjectionRemote(t *testing.T, u *trinoQueryUse, s projectionRegistration, layout []scalarProjection, unregister bool) {
	killProjectionRemoteAt(t, u, s, layout, unregister, false)
}

func killProjectionUnregisterBeforeDispatch(t *testing.T, u *trinoQueryUse, s projectionRegistration) {
	t.Helper()
	killProjectionRemoteAt(t, u, s, nil, true, true)
}

func killProjectionRemoteAt(t *testing.T, u *trinoQueryUse, s projectionRegistration, layout []scalarProjection, unregister, registeredOnly bool) {
	t.Helper()
	in := projectionCrashInput{s, u.a.namespace, u.a.store.prefix, u.id, u.pin, u.binding, layout, unregister, registeredOnly}
	wire, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestProjectionRemoteCrashChild$")
	cmd.Env = append(os.Environ(), "PROJECTION_REMOTE_CRASH="+string(wire))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	ready := make(chan string, 1)
	go func() { line, _ := bufio.NewReader(stdout).ReadString('\n'); ready <- line }()
	select {
	case line := <-ready:
		want := "remote_done\n"
		if registeredOnly {
			want = "remote_registered\n"
		}
		if line != want {
			t.Fatal("remote caller did not finish its statement", line, stderr.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatal("remote caller timed out")
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	waited = true
	// No defer, lease expiration or parent-side checkpoint closes its operation.
}

func TestProjectionRemoteCrashChild(t *testing.T) {
	wire := os.Getenv("PROJECTION_REMOTE_CRASH")
	if wire == "" {
		t.Skip("private process-kill helper")
	}
	var in projectionCrashInput
	if json.Unmarshal([]byte(wire), &in) != nil {
		t.Fatal("invalid fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", os.Getenv("LAKE_TEST_CONTROL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	client, err := trino.NewQueuedClient(ctx, os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
	if err != nil {
		t.Fatal(err)
	}
	origin, _ := client.QueuedRegistrationOrigin()
	a := &Admission{control: db, namespace: in.Namespace, store: &Store{prefix: in.Prefix}}
	p := &TrinoProjectionRegistrar{remote: &TrinoQueryReader{reader: &QueryReader{admission: a}, client: client, origin: origin}}
	u := &trinoQueryUse{a: a, id: in.ID, pin: in.Pin, binding: in.Binding, origin: origin}
	if in.Unregister {
		catalog, schema, _, e := p.names(in.State)
		if e != nil {
			t.Fatal(e)
		}
		statement := `CALL "` + catalog + `".system.unregister_table(schema_name => ` + bulkSQLLiteral(schema) + `,table_name => ` + bulkSQLLiteral(in.State.Table) + `)`
		if in.RegisteredOnly {
			if err = u.begin(ctx, statement); err == nil {
				_, err = client.QueryRegistered(ctx, statement, func(registration trino.QueryRegistration) error {
					if observeErr := u.observe(ctx, registration); observeErr != nil {
						return observeErr
					}
					fmt.Println("remote_registered")
					<-ctx.Done()
					return ctx.Err()
				})
			}
		} else {
			_, err = p.query(ctx, u, statement)
		}
	} else {
		err = p.create(ctx, u, in.State, in.Layout)
	}
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("remote_done")
	<-ctx.Done()
	t.Fatal("remote caller unexpectedly survived")
}
