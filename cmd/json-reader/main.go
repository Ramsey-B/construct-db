// json-reader is a one-shot trusted worker, never an HTTP server or SQL shell.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"jsonstorage/internal/authority"
)

func main() {
	if err := run(); err != nil {
		// Native setup errors can contain connection strings. Never log them.
		fmt.Fprintln(os.Stderr, "reader request failed")
		code := 1
		switch {
		case errors.Is(err, authority.ErrReaderAdmissionClosed):
			code = 2
		case errors.Is(err, authority.ErrReaderLakeSetup):
			code = 3
		case errors.Is(err, authority.ErrReaderProtocol), errors.Is(err, authority.ErrInvalid):
			code = 4
		}
		os.Exit(code)
	}
}

func run() error {
	pooled := len(os.Args) == 2 && os.Args[1] == "--pooled"
	if len(os.Args) != 1 && !pooled {
		return authority.ErrInvalid
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	c, err := authority.ReaderWorkerFromEnv(os.Getenv)
	if err != nil {
		return err
	}
	if pooled {
		return authority.RunPooledReaderWorker(ctx, c, os.Getenv("JSON_STORAGE_READER_TOKEN"), os.Stdin, os.Stdout)
	}
	return authority.RunReaderWorker(ctx, c, os.Getenv("JSON_STORAGE_READER_TOKEN"), os.Stdin, os.Stdout)
}
