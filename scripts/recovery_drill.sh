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

if ! command -v python3 >/dev/null 2>&1; then
  printf 'Required command not found: python3\n' >&2
  exit 1
fi

python3 - <<'PY'
import os
from urllib.parse import urlparse

source = urlparse(os.environ["DATABASE_URL"])
restore = urlparse(os.environ["RESTORE_DATABASE_URL"])
name = os.environ["RESTORE_DATABASE_NAME"]
for label, url in (("DATABASE_URL", source), ("RESTORE_DATABASE_URL", restore)):
    if url.hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise SystemExit(f"{label} must use a loopback host")
if (source.hostname, source.port or 5432) != (restore.hostname, restore.port or 5432):
    raise SystemExit("source and restore URLs must use the same loopback server")
if restore.path.strip("/") != name:
    raise SystemExit("RESTORE_DATABASE_URL path must match RESTORE_DATABASE_NAME")
if source.path.strip("/") == name:
    raise SystemExit("restore target must differ from the source database")
PY

for command in pg_dump pg_restore psql; do
  if ! command -v "${command}" >/dev/null 2>&1; then
    printf 'Required command not found: %s\n' "${command}" >&2
    exit 1
  fi
done

existing="$(psql "${DATABASE_URL}" -Atc "SELECT COUNT(*) FROM pg_database WHERE datname = '${RESTORE_DATABASE_NAME}'")"
if [[ "${existing}" != "0" ]]; then
  printf 'Restore database already exists; refusing to overwrite it.\n' >&2
  exit 1
fi

backup="$(mktemp)"
trap 'rm -f "${backup}"' EXIT
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

pg_dump --format=custom --file="${backup}" "${DATABASE_URL}"
psql "${DATABASE_URL}" -v ON_ERROR_STOP=1 -c "CREATE DATABASE ${RESTORE_DATABASE_NAME}"
pg_restore --dbname="${RESTORE_DATABASE_URL}" --no-owner --no-privileges "${backup}"
psql "${RESTORE_DATABASE_URL}" -v ON_ERROR_STOP=1 -f "${script_dir}/verify_recovery.sql" >/dev/null
psql "${RESTORE_DATABASE_URL}" -Atc 'SELECT 1' >/dev/null

printf 'recovery_drill=ok\n'
