#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker CLI is required" >&2
  exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "Docker Compose v2 is required" >&2
  exit 1
fi

echo "Starting PostgreSQL and RabbitMQ..."
docker compose up -d --wait

echo "Checking formatting..."
cargo fmt --all -- --check

echo "Checking all targets..."
cargo check --all-targets

echo "Running Clippy..."
cargo clippy --all-targets -- -D warnings

echo "Running Rust unit and target tests..."
cargo test --all-targets

echo "Running PostgreSQL/RabbitMQ integration scenarios..."
for bin in \
  balance_e2e_test \
  fx_e2e_test \
  idempotency_e2e_test \
  reversal_e2e_test \
  trial_balance_e2e_test \
  observability_e2e_test \
  failsafe_e2e_test \
  writer_fencing_e2e_test
do
  echo "==> $bin"
  cargo run --bin "$bin"
done

echo "All configured integration checks completed."
echo "Services remain running and PostgreSQL data is preserved."
