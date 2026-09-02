package gobox

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"github.com/pressly/goose/v3"
)

var (
	//go:embed sql/migrations
	migrations embed.FS
	// goose expects the path relative to the embedded filesystem root above.
	migrationDir = "./sql/migrations"
)

// MigrateOutboxTable applies the embedded outbox schema migrations to the target database.
func MigrateOutboxTable(ctx context.Context, db *sql.DB, cfg OutboxConfiguration) (err error) {
	goose.SetTableName(cfg.GooseTableName)
	goose.SetBaseFS(migrations)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("failed to set goose dialect: %v", err)
	}
	if err := goose.UpContext(ctx, db, migrationDir); err != nil {
		return fmt.Errorf("failed to run outbox migrations: %v", err)
	}
	return nil
}
