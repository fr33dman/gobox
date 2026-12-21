package postgres

import (
	"context"
	"fmt"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const migrationTable = "goose_db_version_outbox"

// PrepareDatabase creates the test schema and applies the outbox migrations.
// Replication mode also gets its own publication and slot.
func (c *Client) PrepareDatabase(ctx context.Context, replication bool) error {
	// PostgreSQL accepts a search path before its schema exists. Create the schema before migrating.
	_, err := c.pool.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{c.schema}.Sanitize())
	if err != nil {
		return fmt.Errorf("create test schema: %w", err)
	}

	if err := c.migrateOutbox(ctx); err != nil {
		return err
	}

	if replication {
		return c.prepareReplication(ctx)
	}

	return nil
}

// migrateOutbox applies the outbox migrations through the public GoBoX API.
func (c *Client) migrateOutbox(ctx context.Context) error {
	// Use the database/sql connection expected by the public migration API.
	db := stdlib.OpenDB(*c.pool.Config().ConnConfig)
	defer func() { _ = db.Close() }()
	return gobox.MigrateOutboxTable(ctx, db, gobox.OutboxConfiguration{
		GooseTableName: migrationTable,
	})
}

// prepareReplication creates an insert-only publication and logical slot before any events are written.
func (c *Client) prepareReplication(ctx context.Context) error {
	// Publish only inserts from this scenario's outbox table.
	schema := pgx.Identifier{c.schema}.Sanitize()
	_, err := c.pool.Exec(ctx, fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s.outbox WITH (publish = 'insert')", schema, schema))
	if err != nil {
		return err
	}

	// Use the same name for the publication and the logical slot. The relay passes them separately.
	_, err = c.pool.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", c.schema)
	return err
}
