-- +goose Up
ALTER TABLE outbox ADD COLUMN published_at timestamptz;

CREATE INDEX outbox_unpublished
    ON outbox (created_at, id)
    WHERE published_at IS NULL;

-- +goose Down
DROP INDEX outbox_unpublished;
ALTER TABLE outbox DROP COLUMN published_at;
