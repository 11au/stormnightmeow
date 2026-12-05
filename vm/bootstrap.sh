#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${REPO_ROOT}/.devcontainer/money-module-docker-compose.yml"
INIT_SQL="${SCRIPT_DIR}/init_db.sql"
MM_PORT="${MM_PORT:-6767}"

if ! command -v docker >/dev/null 2>&1; then
  echo "Error: docker is not installed or not in PATH." >&2
  exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
  echo "Error: docker compose plugin is not available." >&2
  exit 1
fi

# Generation of key
SECRETS_DIR="${REPO_ROOT}/.devcontainer/secrets"
BANK_ENV_FILE="${SECRETS_DIR}/bank.env"
echo "[0/4] Ensuring bank key encryption key exists"
if [ ! -f "${BANK_ENV_FILE}" ]; then
    mkdir -p "${SECRETS_DIR}"
    chmod 700 "${SECRETS_DIR}"
    # Blocks access unless the user and groups
    umask 077
    if [ -n "${MM_BANK_ENCRYPTION_KEY:-}" ]; then
      KEY="${MM_BANK_ENCRYPTION_KEY}"
    else
      KEY="$(openssl rand -base64 32)"
    fi
    printf 'MM_BANK_ENCRYPTION_KEY=%s\n' "${KEY}" > "${BANK_ENV_FILE}"
    echo "Bank encryption key created."
  else
    echo "Bank encryption key already present, reusing it."
  fi

echo "[1/4] Starting Postgres and TigerBeetle..."
docker compose -f "${COMPOSE_FILE}" up -d --build warchest-postgres-mm warchest-tigerbeetle

echo "[2/4] Waiting for Postgres to become ready..."
for i in $(seq 1 30); do
  if docker compose -f "${COMPOSE_FILE}" exec -T warchest-postgres-mm \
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
docker compose -f "${COMPOSE_FILE}" exec -T warchest-postgres-mm \
  psql -h 127.0.0.1 -U postgres -d money_module -v ON_ERROR_STOP=1 < "${INIT_SQL}"

echo "[4/4] Building and starting money_module..."
docker compose -f "${COMPOSE_FILE}" up -d --build money_module

echo "Waiting for money_module gRPC server on port ${MM_PORT}..."
for i in $(seq 1 30); do
  if (echo >/dev/tcp/127.0.0.1/"${MM_PORT}") >/dev/null 2>&1; then
    echo "money_module is up and listening on port ${MM_PORT}."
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
