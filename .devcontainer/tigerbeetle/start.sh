#!/usr/bin/env sh
set -e

DATA_FILE="${TIGERBEETLE_DATA_FILE:-/data/0_0.tigerbeetle}"
# Grid cache is TigerBeetle's own page cache. Sized for a 4 GiB VM shared with
# Postgres and money_module; raise it only after checking memory under load.
CACHE_GRID="${TIGERBEETLE_CACHE_GRID:-256MiB}"

if [ ! -f "$DATA_FILE" ]; then
  /tigerbeetle format --cluster=0 --replica=0 --replica-count=1 "$DATA_FILE"
fi

exec /tigerbeetle start --addresses=0.0.0.0:3000 --cache-grid="$CACHE_GRID" "$DATA_FILE"
