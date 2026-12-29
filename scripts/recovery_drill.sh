#!/usr/bin/env bash
set -euo pipefail

: "${DATABASE_URL:?DATABASE_URL is required}"
: "${RESTORE_DATABASE_URL:?RESTORE_DATABASE_URL is required}"
: "${RESTORE_DATABASE_NAME:?RESTORE_DATABASE_NAME is required}"

if [[ "${RECOVERY_DRILL_CONFIRM:-}" != "I_UNDERSTAND_THIS_RESTORES_A_LOCAL_DATABASE" ]]; then
  printf 'Set RECOVERY_DRILL_CONFIRM to the exact confirmation phrase.\n' >&2
  exit 1
fi

if [[ ! "${RESTORE_DATABASE_NAME}" =~ ^[a-zA-Z_][a-zA-Z0-9_]*$ ]]; then
  printf 'RESTORE_DATABASE_NAME must be a simple SQL identifier.\n' >&2
  exit 1
fi

python3 - <<'PY'
import os
from urllib.parse import urlparse

for name in ("DATABASE_URL", "RESTORE_DATABASE_URL"):
    hostname = urlparse(os.environ[name]).hostname
    if hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise SystemExit(f"{name} must use a loopback host")
PY

for command in python3 pg_dump pg_restore psql; do
  if ! command -v "${command}" >/dev/null 2>&1; then
    printf 'Required command not found: %s\n' "${command}" >&2
    exit 1
  fi
done

backup="$(mktemp)"
trap 'rm -f "${backup}"' EXIT

pg_dump --format=custom --file="${backup}" "${DATABASE_URL}"
psql "${DATABASE_URL}" -v ON_ERROR_STOP=1 -c "CREATE DATABASE ${RESTORE_DATABASE_NAME}"
pg_restore --dbname="${RESTORE_DATABASE_URL}" --no-owner --no-privileges "${backup}"
psql "${RESTORE_DATABASE_URL}" -Atc 'SELECT 1' >/dev/null

printf 'recovery_drill=ok\n'
