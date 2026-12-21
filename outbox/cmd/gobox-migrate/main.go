// Command gobox-migrate applies pending outbox migrations and exits.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func main() {
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "Usage: gobox-migrate\nSet GOBOX_DATABASE_URL and optionally GOBOX_GOOSE_TABLE_NAME.")
	}
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Getenv("GOBOX_DATABASE_URL"))
	stop()

	if err != nil {
		log.Fatal(err)
	}

	log.Print("outbox migrations are up to date")
}

func run(ctx context.Context, dsn string) error {
	if strings.TrimSpace(dsn) == "" {
		return errors.New("GOBOX_DATABASE_URL is required")
	}

	conn, err := pgx.ParseConfig(dsn)
	if err != nil {
		return errors.New("invalid GOBOX_DATABASE_URL")
	}

	var cfg gobox.Configuration
	if err := cfg.LoadFromEnv(); err != nil {
		return err
	}

	db := stdlib.OpenDB(*conn)
	defer func() { _ = db.Close() }()

	return gobox.MigrateOutboxTable(ctx, db, cfg)
}
