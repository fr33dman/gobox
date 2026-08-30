-- +goose Up
CREATE TABLE outbox (
    -- Unique ID of this particular event.
    -- Propagated by Debezium into Kafka header "id".
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Domain aggregate type and Kafka topic routing key.
    -- Example: "documents" -> rag-manager.documents.
    aggregate_type text NOT NULL
       CONSTRAINT outbox_aggregate_type_valid
           CHECK (
                   length(aggregate_type) BETWEEN 1 AND 128
                   AND aggregate_type ~ '^[a-zA-Z0-9._-]+$'
               ),

    -- ID of the particular aggregate instance.
    -- Used as Kafka message key to preserve per-aggregate ordering.
    aggregate_id text NOT NULL,

    -- Domain event type.
    -- Example: document.created, document.deleted.
    -- Propagated into Kafka header "type".
    event_type text NOT NULL,

    -- Actual domain event body.
    -- Becomes the Kafka message value.
    payload jsonb NOT NULL,

    -- Arbitrary user-defined event metadata.
    -- Can be propagated to Kafka headers by an additional SMT.
    headers jsonb NOT NULL DEFAULT '{}'::jsonb,

    -- Timestamp when the application created the event.
    -- Used as the Kafka record timestamp.
    created_at timestamptz NOT NULL DEFAULT now(),

    -- Optional producer-side idempotency key.
    -- Prevents the application from creating the same logical event twice.
    dedup_key text,

    -- Optional monotonically increasing aggregate version.
    -- Can be used by consumers to detect gaps or out-of-order processing.
    seq bigint
);

CREATE UNIQUE INDEX IF NOT EXISTS outbox_dedup_uniq
    ON outbox (dedup_key)
    WHERE dedup_key IS NOT NULL;

-- +goose Down
DROP INDEX outbox_dedup_uniq;
DROP TABLE outbox;
