package outbox

import (
	"testing"
	"testing/fstest"

	"github.com/fr33dman/gobox/outbox/internal/postgres/migrations"
)

func TestMigrateOutboxTableLoadsSQLMigrations(t *testing.T) {
	t.Parallel()

	err := fstest.TestFS(migrations.Migrations,
		"001_create_outbox_table.sql",
		"002_track_outbox_delivery.sql",
	)
	if err != nil {
		t.Fatalf("embedded outbox migrations: %v", err)
	}
}
