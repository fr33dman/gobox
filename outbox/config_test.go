package outbox

import (
	"os"
	"testing"
)

func TestConfigurationLoadFromEnvUsesDefault(t *testing.T) {
	originalValue, hadOriginalValue := os.LookupEnv("GOBOX_GOOSE_TABLE_NAME")
	if err := os.Unsetenv("GOBOX_GOOSE_TABLE_NAME"); err != nil {
		t.Fatalf("Unsetenv() error = %v", err)
	}
	t.Cleanup(func() {
		if !hadOriginalValue {
			_ = os.Unsetenv("GOBOX_GOOSE_TABLE_NAME")
			return
		}
		_ = os.Setenv("GOBOX_GOOSE_TABLE_NAME", originalValue)
	})

	var cfg Configuration
	if err := cfg.LoadFromEnv(); err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.GooseTableName != "goose_db_version_outbox" {
		t.Fatalf("GooseTableName = %q, want %q", cfg.GooseTableName, "goose_db_version_outbox")
	}
}

func TestConfigurationLoadFromEnvOverridesDefault(t *testing.T) {
	t.Setenv("GOBOX_GOOSE_TABLE_NAME", "custom_goose_table")

	var cfg Configuration
	if err := cfg.LoadFromEnv(); err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.GooseTableName != "custom_goose_table" {
		t.Fatalf("GooseTableName = %q, want %q", cfg.GooseTableName, "custom_goose_table")
	}
}
