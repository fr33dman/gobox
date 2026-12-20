// Package migrations embeds the outbox schema.
package migrations

import "embed"

// Migrations contains versioned SQL files for Goose.
//
//go:embed *.sql
var Migrations embed.FS
