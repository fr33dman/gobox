// Package replication delivers committed outbox inserts from a logical slot.
package replication

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	// Config identifies the source table, logical slot and publication.
	Config struct {
		Schema      string
		Slot        string
		Publication string
	}

	// Reader consumes pgoutput transactions in commit order.
	Reader struct {
		pool       *pgxpool.Pool
		connConfig *pgconn.Config
		config     Config
		options    pglogrepl.StartReplicationOptions
	}
)

var (
	errInvalidConfig = errors.New("invalid replication configuration")
	errPublication   = errors.New("incompatible publication")

	// The replication command and pgoutput publication list use distinct quoting
	// rules. Simple identifiers are sufficient for both.
	replicationName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
)

// NewReader validates the source settings without opening a connection.
func NewReader(pool *pgxpool.Pool, cfg Config) (*Reader, error) {
	if cfg.Schema == "" {
		return nil, fmt.Errorf("%w: missing outbox schema", errInvalidConfig)
	}
	if !replicationName.MatchString(cfg.Slot) {
		return nil, fmt.Errorf("%w: invalid slot name %q", errInvalidConfig, cfg.Slot)
	}
	if !replicationName.MatchString(cfg.Publication) {
		return nil, fmt.Errorf("%w: invalid publication name %q", errInvalidConfig, cfg.Publication)
	}
	if pool == nil {
		return nil, fmt.Errorf("%w: missing PostgreSQL pool", errInvalidConfig)
	}

	connCfg := pool.Config().ConnConfig.Config.Copy()
	connCfg.RuntimeParams["replication"] = "database"

	return &Reader{
		pool:       pool,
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

	writer := checkpointWriter{pool: r.pool, schema: r.config.Schema}
	stream := replicationStream{
		conn:     conn,
		decoder:  newDecoder(r.config.Schema),
		position: writer.position,
	}
	pipeline := relay.Pipeline[pglogrepl.LSN]{
		Read:    stream.receive,
		Publish: deliver,
		Write:   writer.run,
	}

	err = pipeline.Run(ctx)
	if ctx.Err() != nil && writer.position() != 0 {
		// A failed final status update can cause replay, never a skipped row.
		_ = stream.feedback(context.WithoutCancel(ctx))
	}

	return err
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

	return fmt.Errorf("%w %q does not publish inserts from %q.outbox", errPublication, r.config.Publication, r.config.Schema)
}
