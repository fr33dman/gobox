package replication

import (
	"context"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
)

const feedbackInterval = time.Second

type replicationStream struct {
	conn      *pgconn.PgConn
	schema    string
	relations map[uint32]*pglogrepl.RelationMessage
	types     *pgtype.Map
	pending   []outbox.Event
	confirmed pglogrepl.LSN
}

func (s *replicationStream) receive(ctx context.Context, deliver relay.Deliver) error {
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
		if err := s.handleMessage(ctx, raw, deliver); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *replicationStream) handleMessage(ctx context.Context, raw pgproto3.BackendMessage, deliver relay.Deliver) error {
	switch msg := raw.(type) {
	case *pgproto3.ErrorResponse:
		return pgconn.ErrorResponseToPgError(msg)
	case *pgproto3.CopyData:
		return s.consume(ctx, msg.Data, deliver)
	case *pgproto3.CopyDone:
		return fmt.Errorf("PostgreSQL ended the replication stream")
	}
	return nil
}

func (s *replicationStream) consume(ctx context.Context, data []byte, deliver relay.Deliver) error {
	if len(data) == 0 {
		return fmt.Errorf("empty replication message")
	}
	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		msg, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			return err
		}
		if msg.ReplyRequested {
			return s.feedback(ctx)
		}
	case pglogrepl.XLogDataByteID:
		wal, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil {
			return err
		}
		if len(wal.WALData) == 0 {
			return nil
		}
		msg, err := pglogrepl.Parse(wal.WALData)
		if err != nil {
			return fmt.Errorf("decode pgoutput: %w", err)
		}
		return s.apply(ctx, msg, deliver)
	}
	return nil
}

func (s *replicationStream) apply(ctx context.Context, msg pglogrepl.Message, deliver relay.Deliver) error {
	switch msg := msg.(type) {
	case *pglogrepl.BeginMessage:
		s.pending = nil
	case *pglogrepl.RelationMessage:
		s.relations[msg.RelationID] = msg
	case *pglogrepl.InsertMessage:
		relation := s.relations[msg.RelationID]
		if relation == nil {
			return fmt.Errorf("missing metadata for relation %d", msg.RelationID)
		}
		if relation.Namespace == s.schema && relation.RelationName == "outbox" {
			event, err := decodeOutboxInsert(s.types, relation, msg.Tuple)
			if err != nil {
				return err
			}
			s.pending = append(s.pending, event)
		}
	case *pglogrepl.CommitMessage:
		if len(s.pending) > 0 {
			if err := s.publish(ctx, deliver); err != nil {
				return fmt.Errorf("publish WAL transaction: %w", err)
			}
		}
		s.pending = nil
		s.confirmed = msg.TransactionEndLSN
		return s.feedback(ctx)
	}
	return nil
}

// Continue sending the previous checkpoint while Kafka handles this transaction.
func (s *replicationStream) publish(ctx context.Context, deliver relay.Deliver) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	events := s.pending
	go func() { result <- deliver(ctx, events) }()
	ticker := time.NewTicker(feedbackInterval)
	defer ticker.Stop()
	for {
		select {
		case err := <-result:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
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
		return err
	}
	err := pglogrepl.SendStandbyStatusUpdate(ctx, s.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: s.confirmed,
	})
	if err != nil {
		return fmt.Errorf("send replication feedback: %w", err)
	}
	return conn.SetWriteDeadline(time.Time{})
}
