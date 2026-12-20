#!/bin/sh
set -eu

# Compare the public module API without touching the index or working tree.
export GOWORK=off
base=$(git rev-parse --verify --end-of-options "${API_BASE}^{commit}")
module=$(go list -m)
printf 'Comparing %s against %s (%s)\n' "$module" "$API_BASE" "$base"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git archive --format=tar --output="$tmp/base.tar" "$base"
mkdir "$tmp/base"
tar -xf "$tmp/base.tar" -C "$tmp/base"

GOBIN="$tmp" go install golang.org/x/exp/cmd/apidiff@v0.0.0-20261218190411-d2ce13eaf1d9
(cd "$tmp/base" && "$tmp/apidiff" -m -w "$tmp/base.api" "$module")

# apidiff exits successfully even when it reports incompatible changes.
"$tmp/apidiff" -m -incompatible "$tmp/base.api" "$module" > "$tmp/report"
if [ -s "$tmp/report" ]; then
    cat "$tmp/report" >&2
    exit 1
fi
