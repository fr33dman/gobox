package gobox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type stubDBTX struct {
	queryRow func(ctx context.Context, sql string, args ...interface{}) pgx.Row
}

func (s stubDBTX) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	panic("unexpected Exec call")
}

func (s stubDBTX) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s stubDBTX) QueryRow(ctx context.Context, sql string, args ...interface{}) pgx.Row {
	return s.queryRow(ctx, sql, args...)
}

type stubRow struct {
	scan func(dest ...interface{}) error
}

func (r stubRow) Scan(dest ...interface{}) error {
	return r.scan(dest...)
}

func TestOutboxProduceStoresAndReturnsPersistedEvent(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.August, 31, 12, 0, 0, 0, time.UTC)
	expectedID := [16]byte{1, 2, 3, 4}
	input := Event{
		AggregateType: "documents",
		AggregateId:   "doc-42",
		EventType:     "document.created",
		Payload:       `{"name":"draft"}`,
		Headers:       `{"trace_id":"abc"}`,
		DedupKey:      "dedup-42",
		Seq:           7,
	}

	var capturedArgs []interface{}
	outbox := NewOutbox(stubDBTX{
		queryRow: func(ctx context.Context, sql string, args ...interface{}) pgx.Row {
			capturedArgs = args
			return stubRow{
				scan: func(dest ...interface{}) error {
					*(dest[0].(*pgtype.UUID)) = pgtype.UUID{Bytes: expectedID, Valid: true}
					*(dest[1].(*string)) = input.AggregateType
					*(dest[2].(*string)) = input.AggregateId
					*(dest[3].(*string)) = input.EventType
					*(dest[4].(*[]byte)) = []byte(`"{\"name\":\"draft\"}"`)
					*(dest[5].(*[]byte)) = []byte(`"{\"trace_id\":\"abc\"}"`)
					*(dest[6].(*pgtype.Timestamptz)) = pgtype.Timestamptz{Time: now, Valid: true}
					*(dest[7].(*pgtype.Text)) = pgtype.Text{String: input.DedupKey, Valid: true}
					*(dest[8].(*pgtype.Int8)) = pgtype.Int8{Int64: int64(input.Seq), Valid: true}
					return nil
				},
			}
		},
	})

	got, err := outbox.Produce(context.Background(), input)
	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	if len(capturedArgs) != 7 {
		t.Fatalf("Produce() sent %d query args, want 7", len(capturedArgs))
	}
	if got.AggregateType != input.AggregateType {
		t.Fatalf("AggregateType = %q, want %q", got.AggregateType, input.AggregateType)
	}
	if got.AggregateId != input.AggregateId {
		t.Fatalf("AggregateId = %q, want %q", got.AggregateId, input.AggregateId)
	}
	if got.EventType != input.EventType {
		t.Fatalf("EventType = %q, want %q", got.EventType, input.EventType)
	}
	if got.Payload != `"{\"name\":\"draft\"}"` {
		t.Fatalf("Payload = %q, want marshalled JSON string", got.Payload)
	}
	if got.Headers != `"{\"trace_id\":\"abc\"}"` {
		t.Fatalf("Headers = %q, want marshalled JSON string", got.Headers)
	}
	if got.DedupKey != input.DedupKey {
		t.Fatalf("DedupKey = %q, want %q", got.DedupKey, input.DedupKey)
	}
	if got.Seq != input.Seq {
		t.Fatalf("Seq = %d, want %d", got.Seq, input.Seq)
	}
	if got.CreatedAt != now {
		t.Fatalf("CreatedAt = %v, want %v", got.CreatedAt, now)
	}
	if got.Id != expectedID {
		t.Fatalf("Id = %v, want %v", got.Id, expectedID)
	}

	if payloadArg, ok := capturedArgs[3].([]byte); !ok || string(payloadArg) != `"{\"name\":\"draft\"}"` {
		t.Fatalf("payload query arg = %#v, want marshalled JSON string", capturedArgs[3])
	}
	if headersArg, ok := capturedArgs[4].([]byte); !ok || string(headersArg) != `"{\"trace_id\":\"abc\"}"` {
		t.Fatalf("headers query arg = %#v, want marshalled JSON string", capturedArgs[4])
	}
	if dedupArg, ok := capturedArgs[5].(pgtype.Text); !ok || !dedupArg.Valid || dedupArg.String != input.DedupKey {
		t.Fatalf("dedup query arg = %#v, want valid pgtype.Text with %q", capturedArgs[5], input.DedupKey)
	}
	if seqArg, ok := capturedArgs[6].(pgtype.Int8); !ok || !seqArg.Valid || seqArg.Int64 != int64(input.Seq) {
		t.Fatalf("seq query arg = %#v, want valid pgtype.Int8 with %d", capturedArgs[6], input.Seq)
	}
}

func TestOutboxProduceReturnsRepositoryError(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("insert failed")
	outbox := NewOutbox(stubDBTX{
		queryRow: func(ctx context.Context, sql string, args ...interface{}) pgx.Row {
			return stubRow{
				scan: func(dest ...interface{}) error {
					return expectedErr
				},
			}
		},
	})

	_, err := outbox.Produce(context.Background(), Event{})
	if !errors.Is(err, expectedErr) {
		t.Fatalf("Produce() error = %v, want %v", err, expectedErr)
	}
}
