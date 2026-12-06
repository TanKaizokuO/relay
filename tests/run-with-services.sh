#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
project="relay-test-$$"
compose=(docker compose -p "$project" -f compose.yaml -f tests/compose.yaml)
cleanup() { "${compose[@]}" down --volumes; }
trap cleanup EXIT
"${compose[@]}" up --detach --wait redis postgres
export RELAY_REDIS_URL="redis://$("${compose[@]}" port redis 6379)/0"
export RELAY_POSTGRES_DSN="postgresql://relay@$("${compose[@]}" port postgres 5432)/relay"
"$@"
