package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

type projectionLifecycleDeleter struct {
	client *s3.Client
	calls  []string
}

func (d *projectionLifecycleDeleter) DeleteProjectionArtifact(ctx context.Context, location string) error {
	if !validProjectionArtifactLocation(location) {
		return ErrEvidence
	}
	u, _ := url.Parse(location)
	_, err := d.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
	if err != nil {
		return err
	}
	_, err = d.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
	var missing smithy.APIError
	if !errors.As(err, &missing) || missing.ErrorCode() != "NotFound" {
		return errors.Join(ErrEvidence, err)
	}
	d.calls = append(d.calls, location)
	return nil
}

// Real bucket/native registration with PostgreSQL root ownership. Raw snapshots
// are controlled fixtures, not HTTP-ingestion claims. CREATE/unregister callers
// are killed before control checkpoints. The actual native append outlives its
// killed supervisor and commits late through a controlled catalog proxy.
func TestProjectionRegistrationLifecycle(t *testing.T) {
	endpoint, catalogURL, objects := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), os.Getenv("TRINO_SUMMARY_TEST_CATALOG"), os.Getenv("TRINO_SUMMARY_TEST_OBJECTS")
	if endpoint == "" || catalogURL == "" || objects == "" || os.Getenv("LAKE_TEST_CONTROL_DSN") == "" {
		t.Skip("isolated Trino, MinIO, catalog and control required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	control, err := sql.Open("pgx", os.Getenv("LAKE_TEST_CONTROL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	client, err := trino.NewQueuedClient(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(statement string) trino.Result {
		t.Helper()
		r, e := plain.Query(ctx, statement)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	schema := fmt.Sprintf("registration_%d", time.Now().UnixNano())
	query("CREATE SCHEMA lake." + schema)
	t.Log("retained lifecycle fixture", schema)
	req, _ := http.NewRequestWithContext(ctx, "GET", catalogURL+"/catalog/v1/config?warehouse=trino-summary", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	var config struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err != nil || resp.StatusCode != 200 || json.Unmarshal(body, &config) != nil || config.Defaults["prefix"] == "" {
		t.Fatal("catalog config", err)
	}
	load, err := RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, catalogURL+"/catalog/v1/"+url.PathEscape(config.Defaults["prefix"])+"/namespaces/"+schema+"/tables")
	if err != nil {
		t.Fatal(err)
	}
	s3client := s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "count-task-test", SecretAccessKey: "count-task-local-test"}, nil
	})}, func(o *s3.Options) { o.BaseEndpoint = aws.String(objects); o.UsePathStyle = true })
	db := stageTestDB(t)
	db.SetMaxOpenConns(1)
	if dir := os.Getenv("LAKE_EXTENSION_DIRECTORY"); dir != "" {
		if _, err = db.Exec("SET extension_directory=" + bulkSQLLiteral(dir)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.Exec("LOAD httpfs; SET s3_region='us-east-1'; SET s3_url_style='path'; SET s3_use_ssl=false; SET s3_access_key_id='count-task-test'; SET s3_secret_access_key='count-task-local-test'; SET s3_endpoint=" + bulkSQLLiteral(strings.TrimPrefix(objects, "http://"))); err != nil {
		t.Fatal(err)
	}
	layout := subtreeLayout(t)
	snapshot, _, source := typedArrayFixture(t, db, layout, []string{`{"n":7,"a":[{"x":"yes"}]}`, `{"n":11,"a":[{"x":"yes"}]}`, `{"n":13,"a":[{"x":"yes"}]}`}, 1, "docs")
	snapshot.MetadataLocation = "s3://trino-summary/" + schema + "/raw/metadata/one.metadata.json"
	snapshot.projectionArtifact = nil
	rawName, _ := tableName(jsonprofile.Collection{TenantID: "t", CollectionID: "docs"})
	current := snapshot
	loader := func(ctx context.Context, table string) (TableSnapshot, error) {
		if table == rawName {
			return current, nil
		}
		return load(ctx, table)
	}
	a := &Admission{control: control, namespace: schema, store: &Store{prefix: "lake." + schema, load: loader}}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReader(a, loader, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	remote, err := NewTrinoQueryReader(reader, client)
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "docs"}
	scope := scopeKey(c)
	if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','docs')`, schema, scope); err != nil {
		t.Fatal(err)
	}
	files := make([]queryspec.ArtifactFile, 3)
	for i := range files {
		location, e := artifactLocation(snapshot, queryspec.ArtifactLayoutHash(queryspec.TypedArtifactVersion, snapshot.projections))
		if e != nil {
			t.Fatal(e)
		}
		rows, e := writeTypedArtifact(ctx, db, "(SELECT * FROM "+source+fmt.Sprintf(" WHERE record_id='%d')", i), nil, location, snapshot.projections)
		if e != nil || rows != 1 {
			t.Fatal(rows, e)
		}
		files[i] = queryspec.ArtifactFile{UnitID: hashString(fmt.Sprint(i)), UnitVersion: hashString("v" + fmt.Sprint(i)), Location: location, RowCount: 1}
		if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version,row_count) VALUES($1,$2,$3,$4,$5,1,$6,1,'reclaim',$7,$8,1)`, schema, scope, location, queryspec.TypedArtifactVersion, snapshot.TableUUID, queryspec.ArtifactLayoutHash(queryspec.TypedArtifactVersion, snapshot.projections), files[i].UnitID, files[i].UnitVersion); err != nil {
			t.Fatal(err)
		}
	}
	publish := func(revision int64, indexes []int) projectionArtifact {
		t.Helper()
		current.SnapshotID = revision
		root, e := projectionArtifactPlan(current)
		if e != nil {
			t.Fatal(e)
		}
		root.FileCount = int64(len(indexes))
		root.RowCount = int64(len(indexes))
		root.FilesHash = queryspec.ArtifactFilesSeed(root)
		if _, err = control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',ready_at=clock_timestamp() WHERE namespace=$1 AND state='current'`, schema); err != nil {
			t.Fatal(err)
		}
		if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,$6,$7,1,'current')`, schema, scope, root.Location, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec("CREATE OR REPLACE TEMP TABLE ownership_manifest(ordinal BIGINT,unit_id VARCHAR,unit_version VARCHAR,location VARCHAR,row_count BIGINT,prefix VARCHAR)"); err != nil {
			t.Fatal(err)
		}
		for i, index := range indexes {
			f := files[index]
			root.FilesHash = queryspec.ArtifactFilesPrefix(root.FilesHash, f)
			if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files VALUES($1,$2,$3,$4,$5,$6,$7)`, schema, root.Location, i+1, f.UnitID, f.UnitVersion, f.Location, f.RowCount); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec("INSERT INTO ownership_manifest VALUES(?,?,?,?,?,?)", i+1, f.UnitID, f.UnitVersion, f.Location, f.RowCount, root.FilesHash); err != nil {
				t.Fatal(err)
			}
		}
		if _, err = db.Exec("COPY ownership_manifest TO " + bulkSQLLiteral(root.Location) + " (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifacts(namespace,scope,version,table_uuid,snapshot_id,location,layout_hash,row_count,file_count,files_hash) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(namespace,scope) DO UPDATE SET snapshot_id=excluded.snapshot_id,location=excluded.location,row_count=excluded.row_count,file_count=excluded.file_count,files_hash=excluded.files_hash`, schema, scope, root.Version, root.TableUUID, root.SnapshotID, root.Location, root.LayoutHash, root.RowCount, root.FileCount, root.FilesHash); err != nil {
			t.Fatal(err)
		}
		return root
	}
	register, err := NewBulkExistingPageCommand(MaintenanceCommandConfig{Binary: "/usr/local/bin/lake-compact", Catalog: catalogURL + "/catalog", Warehouse: "trino-summary", Namespace: schema, Env: append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT="+objects, "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test")})
	if err != nil {
		t.Fatal(err)
	}
	var inspections atomic.Int32
	inspect, err := NewProjectionArtifactReceipts(s3client, "trino-summary")
	if err != nil {
		t.Fatal(err)
	}
	receipts := func(ctx context.Context, files []queryspec.ArtifactFile) ([]BulkRegistrationFile, error) {
		inspections.Add(1)
		return inspect(ctx, files)
	}
	deleter := &projectionLifecycleDeleter{client: s3client}
	var lose atomic.Bool
	lose.Store(true)
	lost := errors.New("pause before native append")
	clean, err := NewProjectionMetadataCleaner(s3client, "trino-summary")
	if err != nil {
		t.Fatal(err)
	}
	registrar, err := NewTrinoProjectionRegistrar(remote, func(ctx context.Context, n string, s TableSnapshot, op, key string, f []BulkRegistrationFile) error {
		if lose.Swap(false) {
			return lost
		}
		return register(ctx, n, s, op, key, f)
	}, receipts, deleter, clean)
	if err != nil {
		t.Fatal(err)
	}
	first := publish(1, []int{0, 1})
	cut, err := reader.Capture(ctx, "t", []string{"docs"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate CREATE having completed before its UUID checkpoint. Reservation
	// and all remote statements use the real durable journal.
	u, err := reader.beginTrinoQuery(ctx, cut, remote.origin, hashString("interrupted create"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := registrar.reserve(ctx, cut, "docs", u)
	if err != nil {
		t.Fatal(err)
	}
	killProjectionRemote(t, u, s, snapshot.projections, false)
	if _, e := registrar.Prepare(ctx, cut, "docs"); !errors.Is(e, ErrBackpressure) {
		t.Fatal("dead process must not release an unresolved remote operation", e)
	}
	if err = a.retireTrinoQuery(ctx, remote.origin, u.id, client.RetireRegistered); err != nil {
		t.Fatal(err)
	}
	if e := registrar.checkpoint(ctx, u, s); e == nil {
		t.Fatal("late creator checkpoint accepted after recovery")
	}
	if ready, e := registrar.Prepare(ctx, cut, "docs"); ready || !errors.Is(e, lost) {
		t.Fatal("reply loss must leave unpublished pending page", ready, e)
	}
	readState := func(root projectionArtifact) projectionRegistration {
		t.Helper()
		var b []byte
		if e := control.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, schema, root.Location).Scan(&b); e != nil {
			t.Fatal(e)
		}
		var s projectionRegistration
		if json.Unmarshal(b, &s) != nil {
			t.Fatal("invalid saved binding")
		}
		return s
	}
	pending := readState(first)
	if pending.Ready || pending.Pending == nil {
		t.Fatal("lost response exposed partial registration", pending)
	}
	// A real native child reaches its catalog commit, then its supervisor is
	// SIGKILLed. Remote journal recovery must NOT release that surviving child.
	killProjectionAppender(t, registrar, cut, catalogURL, objects)
	if ready, e := registrar.Prepare(ctx, cut, "docs"); e != nil || !ready {
		t.Fatal("registration recovery", ready, e)
	}
	old := readState(first)
	nativeMetadata := func(root projectionArtifact) int {
		t.Helper()
		location, e := projectionNativeLocation(root.Location)
		if e != nil {
			t.Fatal(e)
		}
		u, _ := url.Parse(location)
		page, e := s3client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(u.Host), Prefix: aws.String(strings.TrimPrefix(u.Path, "/") + "/metadata/"), MaxKeys: aws.Int32(128)})
		if e != nil {
			t.Fatal(e)
		}
		return len(page.Versions) + len(page.DeleteMarkers)
	}
	if n := nativeMetadata(first); n == 0 {
		t.Fatal("native metadata was not written under the owned directory")
	} else {
		t.Log("owned native metadata objects before cleanup", n)
	}
	if inspections.Load() != 1 || old.Pending != nil || !old.Ready {
		t.Fatal("recovery did not reuse exact saved receipts", old, inspections.Load())
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET closed_at=clock_timestamp()-interval '2 hours' WHERE namespace=$1 AND state='closed'`, schema); err != nil {
		t.Fatal(err)
	}
	if err = remote.pruneClosed(ctx, 128); err != nil {
		t.Fatal(err)
	}
	var retained bool
	if err = control.QueryRowContext(ctx, `SELECT retained FROM lake_admission.trino_query_executions WHERE namespace=$1 AND id=$2`, schema, old.Execution).Scan(&retained); err != nil || !retained {
		t.Fatal("root recovery journal was pruned", retained, err)
	}
	bad := old
	bad.UUID = "00000000-0000-0000-0000-000000000000"
	if _, _, err = registrar.loadOwned(ctx, bad); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong native UUID accepted", err)
	}
	bad = old
	bad.Artifact.LayoutHash = hashString("wrong layout")
	if _, _, err = registrar.loadOwned(ctx, bad); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong root marker accepted", err)
	}
	check := func(readCut QueryCut, want string) {
		t.Helper()
		catalog := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"docs": {ValidateTypes: true, Fields: map[string]queryspec.Field{"x": layout.Fields[0], "n": layout.Fields[1]}}}}
		for _, mode := range []string{"count", "sum"} {
			plan := queryspec.Plan{Collection: "docs", Output: "left", Mode: mode, Predicates: []queryspec.Predicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(`"yes"`)}}}
			if mode == "sum" {
				plan.SumField = "n"
			}
			out, e := remote.Execute(ctx, readCut, catalog, plan, QueryLimits{Rows: 10, Bytes: 4096})
			if e != nil || !out.Complete || out.Strategy != "trino_prepared_snapshot_v1" || out.Count != 2 || mode == "sum" && (out.Sum == nil || *out.Sum != want) {
				t.Fatal("wrong production-compiled answer", mode, out, e)
			}
		}
	}
	check(cut, "18")
	second := publish(2, []int{0, 2})
	secondCut, err := reader.Capture(ctx, "t", []string{"docs"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.ReleaseCut(ctx, secondCut)
	disconnectProjectionAppender(t, registrar, secondCut, catalogURL, objects)
	check(secondCut, "20")
	third := publish(3, []int{0, 2})
	// Autonomous host discovers the new published root without manual Prepare.
	background, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	errs := make(chan error, 16)
	go func() {
		done <- registrar.Run(background, 20*time.Millisecond, func(e error) {
			select {
			case errs <- e:
			default:
			}
		})
	}()
	deadline := time.Now().Add(25 * time.Second)
	var newest projectionRegistration
	for time.Now().Before(deadline) {
		var b []byte
		if err = control.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, schema, third.Location).Scan(&b); err != nil {
			t.Fatal(err)
		}
		_ = json.Unmarshal(b, &newest)
		if newest.Ready {
			break
		}
		select {
		case e := <-errs:
			stop()
			<-done
			t.Fatal(e)
		case <-time.After(50 * time.Millisecond):
		}
	}
	stop()
	<-done
	if !newest.Ready {
		t.Fatal("automatic registration did not publish")
	}
	newCut, err := reader.Capture(ctx, "t", []string{"docs"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.ReleaseCut(ctx, newCut)
	check(newCut, "20")
	check(secondCut, "20")
	check(cut, "18")
	// The old root is superseded but its captured reader still protects it.
	if _, found, e := a.claimProjectionArtifactReclaim(ctx, true); e != nil || found {
		t.Fatal("pinned/shared files became reclaimable", found, e)
	}
	remoteUse, e := reader.beginTrinoQuery(ctx, cut, remote.origin, hashString("historical remote hold"))
	if e != nil {
		t.Fatal(e)
	}
	if err = reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if _, found, e := a.claimProjectionArtifactReclaim(ctx, true); e != nil || found {
		t.Fatal("remote use failed to protect released historical pin", found, e)
	}
	if err = a.retireTrinoQuery(ctx, remote.origin, remoteUse.id, nil); err != nil {
		t.Fatal(err)
	}
	if worked, e := a.ProjectionArtifactReclamationStep(ctx, deleter); worked || e != nil || len(deleter.calls) != 0 {
		t.Fatal("unconfigured cleaner bypassed native retirement", worked, e, deleter.calls)
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET ready_at=clock_timestamp(),lease_until='-infinity' WHERE namespace=$1 AND location=$2`, schema, first.Location); err != nil {
		t.Fatal(err)
	}
	claim, found, err := a.claimProjectionArtifactReclaim(ctx, true)
	if err != nil || !found || claim.Location != first.Location {
		t.Fatal(claim, found, err)
	}
	if err = a.finishProjectionArtifactReclaim(ctx, claim, nil); err == nil {
		t.Fatal("native retirement bypassed by direct cleanup checkpoint")
	}
	// Unregister completes, but its retirement checkpoint is lost. The root and
	// children remain owned until the next ordinary reclamation step reconciles.
	s = readState(first)
	if err = a.retireTrinoQuery(ctx, s.Origin, s.Execution, client.RetireRegistered); err != nil {
		t.Fatal(err)
	}
	u, err = registrar.beginRetirement(ctx, claim, &s)
	if err != nil {
		t.Fatal(err)
	}
	// Kill the caller after its queued unregister identity is durable but before
	// Trino dispatches the statement. Recovery must cancel that exact capability,
	// prove it terminal, retain the still-registered table, and only then create a
	// fresh retirement execution.
	killProjectionUnregisterBeforeDispatch(t, u, s)
	if _, exists, e := registrar.loadOwned(ctx, s); e != nil || !exists {
		t.Fatal("undispatched unregister changed catalog state", exists, e)
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		err = a.retireTrinoQuery(ctx, u.origin, u.id, client.RetireRegistered)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("undispatched unregister did not reconcile", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err = registrar.checkpoint(ctx, u, s); err == nil {
		t.Fatal("cancelled unregister checkpoint accepted")
	}
	u, err = registrar.beginRetirement(ctx, claim, &s)
	if err != nil {
		t.Fatal(err)
	}
	killProjectionRemote(t, u, s, nil, true)
	if err = registrar.checkpoint(ctx, u, s); err == nil {
		t.Fatal("late unregister caller checkpoint accepted")
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET ready_at=clock_timestamp(),lease_until='-infinity' WHERE namespace=$1 AND location=$2`, schema, first.Location); err != nil {
		t.Fatal(err)
	}
	if worked, e := a.ProjectionArtifactReclamationStep(ctx, registrar); e != nil || !worked {
		t.Fatal("unregister reply-loss recovery", worked, e)
	}
	if worked, e := a.ProjectionArtifactReclamationStep(ctx, registrar); e != nil || !worked {
		t.Fatal("old unique child cleanup", worked, e)
	}
	if len(deleter.calls) != 2 || deleter.calls[0] != first.Location || deleter.calls[1] != files[1].Location {
		t.Fatal("wrong physical objects reclaimed", deleter.calls)
	}
	if n := nativeMetadata(first); n != 0 {
		t.Fatal("retired native metadata still present", n)
	}
	if n := nativeMetadata(second); n == 0 {
		t.Fatal("pinned native metadata was deleted")
	}
	if n := nativeMetadata(third); n == 0 {
		t.Fatal("current native metadata was deleted")
	}
	check(newCut, "20")
	if _, found, e := a.claimProjectionArtifactReclaim(ctx, true); e != nil || found {
		t.Fatal("current/shared objects not protected", found, e)
	}
	t.Log("automatic root registration, interrupted CREATE recovery, exact pending-page replay, pre-dispatch and post-completion unregister recovery, historical/current answers and unregister-before-shared-file cleanup pass")
}
