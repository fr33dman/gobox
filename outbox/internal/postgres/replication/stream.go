package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

type (
	walBatch = relay.Batch[pglogrepl.LSN]

	replicationStream struct {
		conn     *pgconn.PgConn
		decoder  *decoder
		position func() pglogrepl.LSN
	}
)

const feedbackInterval = time.Second

var (
	errStreamEnded  = errors.New("PostgreSQL ended the replication stream")
	errEmptyMessage = errors.New("empty replication message")
)

// The reader alone uses the replication connection, including during backpressure.
func (s *replicationStream) receive(ctx context.Context, output chan<- walBatch) error {
	nextFeedback := time.Now().Add(feedbackInterval)
	for ctx.Err() == nil {
		if !time.Now().Before(nextFeedback) {
			if err := s.feedback(ctx); err != nil {
				return err
			}
			nextFeedback = time.Now().Add(feedbackInterval)
		}

		readCtx, cancel := context.WithDeadline(ctx, nextFeedback)
		raw, err := s.conn.ReceiveMessage(readCtx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) && ctx.Err() == nil {
				continue
			}

			return fmt.Errorf("receive WAL: %w", err)
		}

		if err := s.handleMessage(ctx, raw, output); err != nil {
			return err
		}
	}

	return ctx.Err()
}

func (s *replicationStream) handleMessage(ctx context.Context, raw pgproto3.BackendMessage, output chan<- walBatch) error {
	switch msg := raw.(type) {
	case *pgproto3.ErrorResponse:
		return fmt.Errorf("replication stream: %w", pgconn.ErrorResponseToPgError(msg))
	case *pgproto3.CopyData:
		return s.consume(ctx, msg.Data, output)
	case *pgproto3.CopyDone:
		return errStreamEnded
	}

	return nil
}

func (s *replicationStream) consume(ctx context.Context, data []byte, output chan<- walBatch) error {
	if len(data) == 0 {
		return errEmptyMessage
	}

	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		msg, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			return fmt.Errorf("parse primary keepalive: %w", err)
		}

		return s.keepalive(ctx, msg, output)

	case pglogrepl.XLogDataByteID:
		wal, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil {
			return fmt.Errorf("parse WAL data: %w", err)
		}
		if len(wal.WALData) == 0 {
			return nil
		}

		msg, err := pglogrepl.Parse(wal.WALData)
		if err != nil {
			return fmt.Errorf("decode pgoutput: %w", err)
		}

		batch, err := s.decoder.apply(msg)
		if err != nil || batch.Checkpoint == 0 {
			return err
		}

		return s.submit(ctx, output, batch)
	}

	return nil
}

func (s *replicationStream) keepalive(ctx context.Context, msg pglogrepl.PrimaryKeepaliveMessage, output chan<- walBatch) error {
	if msg.ReplyRequested {
		if err := s.feedback(ctx); err != nil {
			return err
		}
	}

	// With pgoutput v1 a COMMIT covers progress inside a logical transaction.
	if s.decoder.inTransaction || msg.ServerWALEnd <= s.position() {
		return nil
	}

	return s.submit(ctx, output, walBatch{Checkpoint: msg.ServerWALEnd})
}

func (s *replicationStream) submit(ctx context.Context, output chan<- walBatch, batch walBatch) error {
	for {
		select {
		case output <- batch:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(feedbackInterval):
			if err := s.feedback(ctx); err != nil {
				return err
			}
		}
	}
}

func (s *replicationStream) feedback(ctx context.Context) error {
	// pglogrepl sends via the underlying connection and does not apply ctx
	// itself. Bound the write so a stalled connection cannot block shutdown.
	deadline := time.Now().Add(feedbackInterval)
	if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}

	conn := s.conn.Conn()
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("set feedback deadline: %w", err)
	}

	err := pglogrepl.SendStandbyStatusUpdate(ctx, s.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: s.position(),
	})
	if err != nil {
		return fmt.Errorf("send replication feedback: %w", err)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear feedback deadline: %w", err)
	}

	return nil
}
