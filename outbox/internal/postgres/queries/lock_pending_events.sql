-- name: LockPendingEvents :many
SELECT id,
       aggregate_type,
       aggregate_id,
       event_type,
       payload,
       headers,
       created_at,
       dedup_key,
       seq
FROM outbox
WHERE published_at IS NULL
ORDER BY created_at, id
LIMIT sqlc.arg(batch_size)
FOR UPDATE SKIP LOCKED;
