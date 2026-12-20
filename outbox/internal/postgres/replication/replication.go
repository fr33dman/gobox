// Package replication delivers committed outbox inserts from a logical slot.
package replication

import (
	"context"
	"fmt"
	"regexp"

	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Config identifies the source table, logical slot and publication.
type Config struct {
	Schema      string
	Slot        string
	Publication string
}

// Reader consumes pgoutput transactions in commit order.
type Reader struct {
	connConfig *pgconn.Config
	config     Config
	options    pglogrepl.StartReplicationOptions
}

var _ relay.Source = (*Reader)(nil)

// The replication command and pgoutput publication list use distinct quoting
// rules. Simple identifiers are sufficient for both.
var replicationName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// NewReader validates the source settings without opening a connection.
func NewReader(dsn string, cfg Config) (*Reader, error) {
	if cfg.Schema == "" {
		return nil, fmt.Errorf("replication requires an outbox schema")
	}
	if !replicationName.MatchString(cfg.Slot) {
		return nil, fmt.Errorf("invalid replication slot name %q", cfg.Slot)
	}
	if !replicationName.MatchString(cfg.Publication) {
		return nil, fmt.Errorf("invalid replication publication name %q", cfg.Publication)
	}
	connCfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL connection configuration")
	}
	connCfg.RuntimeParams["replication"] = "database"
	return &Reader{
		connConfig: connCfg,
		config:     cfg,
		options: pglogrepl.StartReplicationOptions{PluginArgs: []string{
			"proto_version '1'",
			"publication_names '\"" + cfg.Publication + "\"'",
		}},
	}, nil
}

// Run streams transactions until cancellation or a delivery or connection error.
func (r *Reader) Run(ctx context.Context, deliver relay.Deliver) error {
	conn, err := pgconn.ConnectConfig(ctx, r.connConfig.Copy())
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL replication: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), feedbackInterval)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	if err := r.checkPublication(ctx, conn); err != nil {
		return err
	}
	if err := pglogrepl.StartReplication(ctx, conn, r.config.Slot, 0, r.options); err != nil {
		return fmt.Errorf("start replication from slot %s: %w", r.config.Slot, err)
	}

	state := replicationStream{
		conn:      conn,
		schema:    r.config.Schema,
		relations: make(map[uint32]*pglogrepl.RelationMessage),
		types:     pgtype.NewMap(),
	}
	return state.receive(ctx, deliver)
}

// Validate before streaming so a wrong schema cannot silently acknowledge skipped inserts.
func (r *Reader) checkPublication(ctx context.Context, conn *pgconn.PgConn) error {
	// A replication connection uses the simple query protocol. Keep the query static.
	const query = `SELECT pubname, schemaname
		FROM pg_catalog.pg_publication_tables
		JOIN pg_catalog.pg_publication USING (pubname)
		WHERE tablename = 'outbox' AND pubinsert`
	results, err := conn.Exec(ctx, query).ReadAll()
	if err != nil {
		return fmt.Errorf("read logical publications: %w", err)
	}
	for _, row := range results[0].Rows {
		if string(row[0]) == r.config.Publication && string(row[1]) == r.config.Schema {
			return nil
		}
	}
	return fmt.Errorf("publication %q does not publish inserts from %q.outbox", r.config.Publication, r.config.Schema)
}
