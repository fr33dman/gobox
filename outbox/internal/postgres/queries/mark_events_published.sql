-- name: MarkEventsPublished :execrows
UPDATE outbox AS o
SET published_at = COALESCE(o.published_at, ack.published_at)
FROM (
    SELECT unnest(sqlc.arg(event_ids)::uuid[]) AS id,
           unnest(sqlc.arg(ack_times)::timestamptz[]) AS published_at
) AS ack
WHERE o.id = ack.id;
