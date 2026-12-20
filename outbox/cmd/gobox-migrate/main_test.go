package main

import (
	"testing"
)

func TestInvalidDatabaseURL(t *testing.T) {
	t.Parallel()

	for dsn, want := range map[string]string{
		"  ":                          "GOBOX_DATABASE_URL is required",
		"postgres://host:invalid/app": "invalid GOBOX_DATABASE_URL",
	} {
		if err := run(t.Context(), dsn); err == nil || err.Error() != want {
			t.Fatalf("expected %q, got %v", want, err)
		}
	}
}
