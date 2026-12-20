package outbox

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/fr33dman/gobox/outbox/internal/postgres/migrations"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// Keep the "gobox" advisory lock separate from the application's default Goose lock.
const migrationLockID = 0x676f626f78

// MigrateOutboxTable serializes migrations using a PostgreSQL session advisory lock.
func MigrateOutboxTable(ctx context.Context, db *sql.DB, cfg Configuration) error {
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockID(migrationLockID))
	if err != nil {
		return fmt.Errorf("configure migration lock: %w", err)
	}

	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.Migrations,
		goose.WithTableName(cfg.GooseTableName),
		goose.WithDisableGlobalRegistry(true),
		goose.WithSessionLocker(locker),
	)
	if err != nil {
		return fmt.Errorf("configure outbox migrations: %w", err)
	}

	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply outbox migrations: %w", err)
	}

	return nil
}
