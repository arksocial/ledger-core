CREATE TABLE IF NOT EXISTS command_outbox (
    command_id   UUID PRIMARY KEY,
    command_type TEXT NOT NULL,
    payload      JSONB NOT NULL,
    payload_hash UUID NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_command_outbox_pending
    ON command_outbox (status, created_at, command_id);

CREATE TABLE IF NOT EXISTS command_receipts (
    command_id   UUID PRIMARY KEY,
    command_type TEXT NOT NULL,
    payload_hash UUID NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('processing', 'succeeded', 'failed_permanent')),
    result       JSONB,
    error        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_command_receipts_updated
    ON command_receipts (status, updated_at, command_id);

CREATE TABLE IF NOT EXISTS command_attempts (
    command_id   UUID PRIMARY KEY,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error   TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
