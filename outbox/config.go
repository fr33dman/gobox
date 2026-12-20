// Package outbox persists domain events within PostgreSQL transactions.
package outbox

import "github.com/caarlos0/env"

// Configuration holds migration-related settings for the library.
type Configuration struct {
	GooseTableName string `env:"GOBOX_GOOSE_TABLE_NAME" envDefault:"goose_db_version_outbox"`
}

// LoadFromEnv fills the config from environment variables declared in the struct tags.
func (c *Configuration) LoadFromEnv() (err error) {
	if err = env.Parse(c); err != nil {
		return err
	}
	return nil
}
