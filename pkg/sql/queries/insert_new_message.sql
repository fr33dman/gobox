-- name: InsertNewMessage :one
INSERT INTO outbox (
    aggregate_type,
    aggregate_id,
    event_type,
    payload,
    headers,
    dedup_key,
    seq
) values (
    $1, $2, $3, $4, $5, $6, $7
) RETURNING *;
