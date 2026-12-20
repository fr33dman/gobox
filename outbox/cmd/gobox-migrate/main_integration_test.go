//go:build integration

package main

import (
	"net/url"
	"os"
	"testing"

	"github.com/fr33dman/gobox/outbox/internal/testpg"
	"golang.org/x/sync/errgroup"
)

func TestIntegrationConcurrentMigrations(t *testing.T) {
	const schema = "gobox_migrate_test"

	pool := testpg.NewSchema(t, schema)
	t.Setenv("GOBOX_GOOSE_TABLE_NAME", "outbox_versions")

	database, err := url.Parse(os.Getenv("GOBOX_TEST_DATABASE_URL"))
	if err != nil || database.Host == "" {
		t.Fatal("expected a PostgreSQL URL")
	}

	params := database.Query()
	params.Set("search_path", schema)
	database.RawQuery = params.Encode()
	dsn := database.String()

	// Two init containers may race on an empty schema, then restart after a rollout.
	var pods errgroup.Group
	for range 2 {
		pods.Go(func() error { return run(t.Context(), dsn) })
	}
	if err := pods.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), dsn); err != nil {
		t.Fatal(err)
	}

	testpg.Exec(t, pool, "SELECT published_at FROM gobox_migrate_test.outbox LIMIT 0")

	var duplicates bool
	err = pool.QueryRow(t.Context(), `SELECT count(*) <> count(DISTINCT version_id)
		FROM gobox_migrate_test.outbox_versions WHERE is_applied`).Scan(&duplicates)
	if err != nil {
		t.Fatal(err)
	}
	if duplicates {
		t.Fatal("a migration was applied more than once")
	}
}
