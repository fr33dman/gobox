# Run migrations from Go

[Use an existing pgx pool](migrate.go) or pass your `*sql.DB` directly to
`gobox.MigrateOutboxTable`. Connect directly to PostgreSQL or use session pooling.
The migration role needs `CONNECT` on the database, `USAGE` and `CREATE` on the
schema and ownership of existing outbox tables.

Run from the repository root with the migration role's PostgreSQL URL.

```sh
GOBOX_DATABASE_URL="$MIGRATION_URL" go run ./examples/migrate-go
```

Set `GOBOX_GOOSE_TABLE_NAME` to override `goose_db_version_outbox`.
Keep the same name and `search_path` on subsequent runs.
