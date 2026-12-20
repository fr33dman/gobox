package outbox

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/fr33dman/gobox/outbox/internal/postgres/migrations"
	"github.com/pressly/goose/v3"
)

// MigrateOutboxTable applies the embedded outbox migrations without changing global Goose settings.
func MigrateOutboxTable(ctx context.Context, db *sql.DB, cfg Configuration) error {
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.Migrations,
		goose.WithTableName(cfg.GooseTableName), goose.WithDisableGlobalRegistry(true))
	if err != nil {
		return fmt.Errorf("configure outbox migrations: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply outbox migrations: %w", err)
	}
	return nil
}
