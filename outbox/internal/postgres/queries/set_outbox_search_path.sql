-- name: SetOutboxSearchPath :exec
SELECT pg_catalog.set_config('search_path', sqlc.arg(search_path)::text, true);
