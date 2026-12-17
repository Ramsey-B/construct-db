// json-reader-broker is an internal service boundary, not the public JSON API.
package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"jsonstorage/internal/authority"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "reader broker stopped with an error")
		os.Exit(1)
	}
}

func run() error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	c, err := authority.ReaderWorkerFromEnv(os.Getenv)
	if err != nil {
		return err
	}
	token, dsn := os.Getenv("BROKER_TOKEN"), os.Getenv("BROKER_PG_DSN")
	cert, key := os.Getenv("BROKER_TLS_CERT"), os.Getenv("BROKER_TLS_KEY")
	if dsn == "" || (cert == "") != (key == "") || (cert == "" && os.Getenv("BROKER_ALLOW_LOCAL_HTTP") != "true") {
		return authority.ErrInvalid
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(8)
	startup, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	s, err := authority.Open(startup, db, c.Namespace, c.Binding, authority.DefaultLimits())
	if err != nil {
		return err
	}
	g, err := authority.OpenReaderGuard(startup, s, authority.DefaultReaderGuardConfig())
	if err != nil {
		return err
	}
	// Explicit allowlist: children must never inherit broker mutation credentials
	// or its bearer token, let alone unrelated application/provider credentials.
	env := []string{"PATH=/usr/local/bin:/usr/bin:/bin", "GOMAXPROCS=4", "GORACE=halt_on_error=1"}
	for _, name := range []string{"READER_PG_DSN", "READER_NAMESPACE", "READER_BINDING", "READER_DATA_PATH", "READER_S3_ENDPOINT", "READER_S3_REGION", "READER_S3_KEY", "READER_S3_SECRET", "READER_S3_TLS", "READER_EXTENSION_DIRECTORY", "READER_THREADS", "READER_MEMORY_MB"} {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	pool, err := authority.NewReaderPool(g, authority.ReaderProcess{Path: "/usr/local/bin/json-reader", Env: env}, 4)
	if err != nil {
		return err
	}
	defer pool.Close()
	handler, err := authority.NewReaderBroker(pool, token, 4)
	if err != nil {
		return err
	}
	addr := os.Getenv("BROKER_LISTEN")
	if addr == "" {
		addr = ":8090"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10, BaseContext: func(net.Listener) context.Context { return ctx }, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	done := make(chan error, 1)
	go func() {
		if cert != "" {
			done <- server.ServeTLS(listener, cert, key)
		} else {
			done <- server.Serve(listener)
		}
	}()
	// Optional local qualification readiness; contains no token or connection data.
	if os.Getenv("BROKER_REPORT_LISTEN") == "true" {
		fmt.Println("BROKER_LISTEN=" + strings.TrimSpace(listener.Addr().String()))
	}
	select {
	case err = <-done:
		cancel()
	case <-ctx.Done():
		shutdown, end := context.WithTimeout(context.Background(), 5*time.Second)
		_ = server.Shutdown(shutdown)
		end()
		_ = server.Close()
		err = <-done
	}
	closeErr := pool.Close() // Confirms native child exit before graceful service exit.
	if err != nil && err != http.ErrServerClosed {
		return err
	}
	return closeErr
}
