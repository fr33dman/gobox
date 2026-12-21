package main

import (
	"context"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	var cfg gobox.Configuration
	if err := cfg.LoadFromEnv(); err != nil {
		return err
	}

	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	return gobox.MigrateOutboxTable(ctx, db, cfg)
}
