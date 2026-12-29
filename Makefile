.PHONY: up down run test check fmt clippy recovery-drill

up:
	docker compose up -d

down:
	docker compose down -v

run:
	cargo run --bin ledger-core

test:
	cargo test

check:
	cargo check

fmt:
	cargo fmt --all

clippy:
	cargo clippy --all-targets -- -D warnings

recovery-drill:
	./scripts/recovery_drill.sh
