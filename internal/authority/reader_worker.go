package authority

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ReaderWorkerConfig is trusted deployment configuration, not request content.
// Its Postgres role needs SELECT only on its guard/control rows and lake metadata;
// its object credentials need read/list only. No startup migration or install.
type ReaderWorkerConfig struct {
	PostgresDSN, Namespace, Binding                 string
	DataPath, S3Endpoint, S3Region, S3Key, S3Secret string
	ExtensionDirectory                              string
	S3TLS                                           bool
	Engine                                          LakeEngineLimits
	Budget                                          QueryBudget
}

var lakeSchema = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
var ErrReaderLakeSetup = errors.New("reader lake setup failed")
var ErrReferenceWorker = errors.New("reference-enabled binaries cannot serve dedicated readers")

func (c ReaderWorkerConfig) validate() error {
	if c.ExtensionDirectory != "" && !filepath.IsAbs(c.ExtensionDirectory) {
		return ErrInvalid
	}
	if c.PostgresDSN == "" || strings.ContainsRune(c.PostgresDSN, 0) || !namespace.MatchString(c.Namespace) || !lakeSchema.MatchString(c.Binding) || c.S3Key == "" || c.S3Secret == "" || c.S3Region == "" {
		return ErrInvalid
	}
	u, err := url.Parse(c.DataPath)
	if err != nil || u.Scheme != "s3" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !strings.HasSuffix(u.Path, "/") {
		return ErrInvalid
	}
	e, err := url.Parse("http://" + c.S3Endpoint)
	if err != nil || e.Host == "" || e.User != nil || e.Path != "" || e.RawQuery != "" || e.Fragment != "" {
		return ErrInvalid
	}
	if _, err = lakeEngineDSN(c.Engine); err != nil {
		return err
	}
	if err = validateQueryBudget(c.Budget); err != nil {
		return err
	}
	return nil
}

// ReaderWorkerFromEnv reads only named worker settings. No implicit inheritance
// of the application's model keys, writer credentials, or .env file is needed.
func ReaderWorkerFromEnv(get func(string) string) (ReaderWorkerConfig, error) {
	c := ReaderWorkerConfig{PostgresDSN: get("READER_PG_DSN"), Namespace: get("READER_NAMESPACE"), Binding: get("READER_BINDING"), DataPath: get("READER_DATA_PATH"), S3Endpoint: get("READER_S3_ENDPOINT"), S3Key: get("READER_S3_KEY"), S3Secret: get("READER_S3_SECRET"), S3Region: "us-east-1", S3TLS: true, Engine: DefaultLakeEngineLimits(), Budget: DefaultQueryBudget()}
	c.ExtensionDirectory = get("READER_EXTENSION_DIRECTORY")
	if v := get("READER_S3_REGION"); v != "" {
		c.S3Region = v
	}
	if v := get("READER_S3_TLS"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return ReaderWorkerConfig{}, ErrInvalid
		}
		c.S3TLS = b
	}
	for key, dest := range map[string]*int{"READER_THREADS": &c.Engine.Threads, "READER_MEMORY_MB": &c.Engine.MemoryMB} {
		if v := get(key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return ReaderWorkerConfig{}, ErrInvalid
			}
			*dest = n
		}
	}
	return c, c.validate()
}

// RunReaderWorker is the sole dedicated executable entry point. It verifies the
// committed registration, tenant, domain and deadline BEFORE creating a native
// engine. Registration remains protected even if the supervisor dies afterward;
// expiry is never proof that this worker has terminated.
func RunReaderWorker(ctx context.Context, c ReaderWorkerConfig, token string, input io.Reader, output io.Writer) error {
	if referenceReadersEnabled {
		return ErrReferenceWorker
	}
	if err := c.validate(); err != nil {
		return err
	}
	if len(token) != 64 || strings.Trim(token, "0123456789abcdef") != "" {
		return ErrReaderAdmissionClosed
	}
	body, err := io.ReadAll(io.LimitReader(input, readerRequestBytes+1))
	if err != nil {
		return err
	}
	if len(body) > readerRequestBytes {
		return ErrQueryBudget
	}
	var req readerQueryRequest
	if err = decodeReaderJSON(body, &req); err != nil {
		return err
	}
	if req.Version != readerQueryVersion || req.Binding != c.Binding || !validID(req.Tenant) {
		return ErrReaderProtocol
	}
	if err = validateReaderQuery(req.Query); err != nil {
		return err
	}
	work, cancel := context.WithTimeout(ctx, c.Budget.Timeout)
	defer cancel()
	timing := &ReaderTiming{}
	phase := time.Now()
	pg, err := sql.Open("pgx", c.PostgresDSN)
	if err != nil {
		return ErrReaderAdmissionClosed
	}
	defer pg.Close()
	pg.SetMaxOpenConns(1)
	check, stop := context.WithTimeout(work, time.Second)
	var admitted bool
	err = pg.QueryRowContext(check, `SELECT EXISTS (
SELECT 1 FROM `+c.Namespace+`.reader_registrations r
CROSS JOIN `+c.Namespace+`.reader_gate g CROSS JOIN `+c.Namespace+`.control c
WHERE r.token=$1 AND r.tenant=$2 AND r.deadline>clock_timestamp()
AND g.id=1 AND g.version=1 AND g.binding=$3 AND g.max_readers BETWEEN 1 AND 64
AND c.id=1 AND c.version=3 AND c.binding=$3)`, token, req.Tenant, c.Binding).Scan(&admitted)
	stop()
	if err != nil || !admitted {
		return ErrReaderAdmissionClosed
	}
	timing.AdmissionMS = time.Since(phase).Milliseconds()
	phase = time.Now()
	// An already registered worker may start during drain. Its durable row still
	// blocks quiescence. Do not treat a drain as invalidating admitted snapshots.
	db, err := openWorkerLake(context.WithValue(work, readerTimingKey{}, timing), c)
	timing.EngineSetupMS = time.Since(phase).Milliseconds()
	if err != nil {
		return err
	}
	var response bytes.Buffer
	err = serveReaderQuery(context.WithValue(work, readerTimingKey{}, timing), db, c.Budget, nil, bytes.NewReader(body), &response)
	phase = time.Now()
	err = errors.Join(err, db.Close())
	timing.EngineCloseMS = time.Since(phase).Milliseconds()
	if err != nil {
		return err
	}
	var result ReaderQueryResult
	if err = decodeReaderJSON(response.Bytes(), &result); err != nil {
		return err
	}
	result.Timing = timing
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if len(encoded) > min(readerResponseBytes, c.Budget.ResultBytes) {
		return ErrQueryBudget
	}
	if err = work.Err(); err != nil {
		return err
	}
	n, err := output.Write(encoded)
	if err == nil && n != len(encoded) {
		return io.ErrShortWrite
	}
	return err
}

func sqlLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func openWorkerLake(ctx context.Context, c ReaderWorkerConfig) (*sql.DB, error) {
	timing, _ := ctx.Value(readerTimingKey{}).(*ReaderTiming)
	phase := time.Now()
	db, err := OpenPrivateLakeEngine(c.Engine)
	if timing != nil {
		timing.EngineOpenMS = time.Since(phase).Milliseconds()
	}
	if err != nil {
		return nil, ErrReaderLakeSetup
	}
	if c.ExtensionDirectory != "" {
		if _, err = db.ExecContext(ctx, "SET extension_directory = "+sqlLiteral(c.ExtensionDirectory)); err != nil {
			_ = db.Close()
			return nil, ErrReaderLakeSetup
		}
	}
	for _, stmt := range []string{
		"SET autoinstall_known_extensions=false", "SET autoload_known_extensions=false",
		"LOAD ducklake", "LOAD postgres", "LOAD httpfs",
		"CREATE SECRET (TYPE s3, KEY_ID " + sqlLiteral(c.S3Key) + ", SECRET " + sqlLiteral(c.S3Secret) + ", ENDPOINT " + sqlLiteral(c.S3Endpoint) + ", REGION " + sqlLiteral(c.S3Region) + ", URL_STYLE 'path', USE_SSL " + strconv.FormatBool(c.S3TLS) + ", SCOPE " + sqlLiteral(c.DataPath) + ")",
		// METADATA_SCHEMA chooses the lake's tables; META_SCHEMA separately
		// restricts the PostgreSQL extension's catalog discovery to that schema.
		"ATTACH " + sqlLiteral("ducklake:postgres:"+c.PostgresDSN) + " AS lake (READ_ONLY, CREATE_IF_NOT_EXISTS false, METADATA_SCHEMA " + sqlLiteral(c.Binding) + ", META_SCHEMA " + sqlLiteral(c.Binding) + ", DATA_PATH " + sqlLiteral(c.DataPath) + ")",
	} {
		phase = time.Now()
		if _, err = db.ExecContext(ctx, stmt); err != nil {
			_ = db.Close()
			return nil, ErrReaderLakeSetup
		}
		if timing != nil {
			if strings.HasPrefix(stmt, "LOAD ") {
				timing.ExtensionsMS += time.Since(phase).Milliseconds()
			}
			if strings.HasPrefix(stmt, "ATTACH ") {
				timing.AttachMS = time.Since(phase).Milliseconds()
			}
		}
	}
	return db, nil
}
