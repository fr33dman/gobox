-- name: MarkEventsPublished :exec
UPDATE outbox
SET published_at = clock_timestamp()
WHERE id = ANY(sqlc.arg(event_ids)::uuid[]);
