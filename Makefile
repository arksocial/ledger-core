.PHONY: up stop down reset run test integration-test check fmt fmt-check clippy recovery-drill

# Start PostgreSQL and RabbitMQ and wait until their Compose healthchecks pass.
up:
	docker compose up -d --wait

# Stop containers but preserve the named PostgreSQL volume.
stop:
	docker compose stop

# Remove containers and networks, preserving named volumes.
down:
	docker compose down

# Destructive: remove containers, networks, and persisted database volumes.
reset:
	docker compose down -v

run:
	cargo run --bin ledger-core

test:
	cargo test --all-targets

integration-test:
	bash ./scripts/integration_test.sh

check:
	cargo check --all-targets

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

clippy:
	cargo clippy --all-targets -- -D warnings

recovery-drill:
	./scripts/recovery_drill.sh
