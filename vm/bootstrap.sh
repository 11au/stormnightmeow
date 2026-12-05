#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${REPO_ROOT}/.devcontainer/money-module-docker-compose.yml"
INIT_SQL="${SCRIPT_DIR}/init_db.sql"
MM_PORT="${MM_PORT:-6767}"
# Compose reads this file for variable substitution on every run.
COMPOSE_ENV_FILE="${REPO_ROOT}/.devcontainer/.env"
DEFAULT_UPSTREAM_TLS_ADDR="stormnight-laptop.tailda66c2.ts.net:443"

# Resolve whether we are running in TLS proxy offload mode (VM default) or
# full local-stack mode (when MM_UPSTREAM_TLS_ADDR is explicitly empty).
resolve_upstream_tls_addr() {
  if [ "${MM_UPSTREAM_TLS_ADDR+x}" = "x" ]; then
    printf '%s' "${MM_UPSTREAM_TLS_ADDR}"
    return
  fi
  if [ -f "${COMPOSE_ENV_FILE}" ] && grep -q '^MM_UPSTREAM_TLS_ADDR=' "${COMPOSE_ENV_FILE}"; then
    grep '^MM_UPSTREAM_TLS_ADDR=' "${COMPOSE_ENV_FILE}" | tail -n 1 | cut -d= -f2-
    return
  fi
  printf '%s' "${DEFAULT_UPSTREAM_TLS_ADDR}"
}

# Provide the banking-details encryption key without ever committing it.
# Order: an exported MM_BANK_ENCRYPTION_KEY wins; otherwise reuse the key
# already generated on this VM; otherwise generate one. The key is never
# printed. Losing it makes stored banking details unreadable, so back up
# .devcontainer/.env if the VM is rebuilt.
ensure_bank_encryption_key() {
  if [ -n "${MM_BANK_ENCRYPTION_KEY:-}" ]; then
    echo "Using MM_BANK_ENCRYPTION_KEY from the environment."
    return
  fi
  if [ -f "${COMPOSE_ENV_FILE}" ] && grep -q '^MM_BANK_ENCRYPTION_KEY=.' "${COMPOSE_ENV_FILE}"; then
    echo "Using the bank encryption key already provisioned on this VM."
    return
  fi
  echo "Generating a bank encryption key in .devcontainer/.env (mode 600)..."
  local key
  key="$(head -c 32 /dev/urandom | base64 | tr -d '\n')"
  (
    umask 077
    printf 'MM_BANK_ENCRYPTION_KEY=%s\n' "${key}" >>"${COMPOSE_ENV_FILE}"
  )
  chmod 600 "${COMPOSE_ENV_FILE}"
}

if ! command -v docker >/dev/null 2>&1; then
  echo "Error: docker is not installed or not in PATH." >&2
  exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
  echo "Error: docker compose plugin is not available." >&2
  exit 1
fi

UPSTREAM_TLS_ADDR="$(resolve_upstream_tls_addr)"

if [ -n "${UPSTREAM_TLS_ADDR}" ]; then
  echo "[1/1] Building and starting money_module TLS proxy -> ${UPSTREAM_TLS_ADDR}..."
  docker compose -f "${COMPOSE_FILE}" up -d --build money_module
else
  ensure_bank_encryption_key

  echo "[1/4] Starting Postgres and TigerBeetle..."
  docker compose -f "${COMPOSE_FILE}" --profile local up -d --build warchest-postgres-mm warchest-tigerbeetle

  echo "[2/4] Waiting for Postgres to become ready..."
  for i in $(seq 1 30); do
    if docker compose -f "${COMPOSE_FILE}" --profile local exec -T warchest-postgres-mm \
      pg_isready -h 127.0.0.1 -U postgres -d money_module >/dev/null 2>&1; then
      break
    fi
    if [ "$i" -eq 30 ]; then
      echo "Error: Postgres did not become ready in time." >&2
      exit 1
    fi
    sleep 1
  done

  echo "[3/4] Initializing Postgres schema and seeding system accounts..."
  docker compose -f "${COMPOSE_FILE}" --profile local exec -T warchest-postgres-mm \
    psql -h 127.0.0.1 -U postgres -d money_module -v ON_ERROR_STOP=1 < "${INIT_SQL}"

  echo "[4/4] Building and starting money_module..."
  docker compose -f "${COMPOSE_FILE}" --profile local up -d --build money_module
fi

echo "Waiting for money_module gRPC server on port ${MM_PORT}..."
for i in $(seq 1 30); do
  if (echo >/dev/tcp/127.0.0.1/"${MM_PORT}") >/dev/null 2>&1; then
    echo "money_module is up and listening on port ${MM_PORT} (mode=$([ -n "${UPSTREAM_TLS_ADDR}" ] && echo tls-proxy || echo local))."
    sleep 2
    echo "--- money_module startup logs ---"
    docker compose -f "${COMPOSE_FILE}" logs --tail=25 money_module
    echo "---------------------------------"
    echo "Logs: docker compose -f ${COMPOSE_FILE} logs -f money_module"
    exit 0
  fi
  if [ "$i" -eq 30 ]; then
    echo "Error: money_module did not start listening on port ${MM_PORT}." >&2
    docker compose -f "${COMPOSE_FILE}" logs --tail=50 money_module >&2
    exit 1
  fi
  sleep 1
done
