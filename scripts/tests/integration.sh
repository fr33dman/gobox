#!/bin/sh
set -eu

export GOBOX_TEST_POSTGRES_PORT=0

project=gobox-integration-$$

trap 'docker compose -p "$project" -f tests/docker-compose.yaml down --volumes' EXIT

docker compose -p "$project" -f tests/docker-compose.yaml up -d --wait postgres

addr=$(docker compose -p "$project" -f tests/docker-compose.yaml port postgres 5432)

GOBOX_TEST_DATABASE_URL="postgres://gobox:gobox@$addr/gobox?sslmode=disable" \
  go test -count=1 -v -tags=integration -run '^TestIntegration' ./...
