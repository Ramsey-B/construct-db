package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/uihost"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) == 1 && args[0] == "healthcheck" {
		client := &http.Client{Timeout: 2 * time.Second}
		address := os.Getenv("UI_HEALTHCHECK_URL")
		if address == "" {
			address = "http://127.0.0.1:8080/readyz"
		}
		response, err := client.Get(address)
		if err != nil {
			return fmt.Errorf("UI healthcheck: %w", err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			return fmt.Errorf("UI healthcheck: HTTP %d", response.StatusCode)
		}
		return nil
	}
	if len(args) > 0 {
		return errors.New("usage: constructdb-ui [healthcheck]")
	}

	config, err := uihost.FromEnv(os.Getenv)
	if err != nil {
		return err
	}
	db, err := sql.Open("pgx", config.DatabaseDSN)
	if err != nil {
		return fmt.Errorf("open UI database: %w", err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = db.PingContext(ctx); err != nil {
		return fmt.Errorf("connect to UI database: %w", err)
	}
	if err = uihost.Migrate(ctx, db); err != nil {
		return err
	}
	handler, err := uihost.NewServer(config, db)
	if err != nil {
		return err
	}
	provider, err := modelwire.FromEnv(os.Getenv)
	if err != nil {
		return fmt.Errorf("configure UI chat model: %w", err)
	}
	handler.SetChatModel(uihost.NewChatModel(provider))

	server := &http.Server{
		Addr:              config.Address,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	stopping, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-stopping.Done()
		shutdown, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		_ = server.Shutdown(shutdown)
	}()
	log.Printf("ConstructDB UI listening on %s", config.Address)
	if err = server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
