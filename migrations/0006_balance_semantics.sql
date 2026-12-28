ALTER TABLE accounts ADD COLUMN IF NOT EXISTS held_balance BIGINT NOT NULL DEFAULT 0;
ALTER TABLE accounts ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'active';

ALTER TABLE accounts ADD CONSTRAINT chk_account_held_balance
    CHECK (held_balance >= 0 AND held_balance <= GREATEST(balance, 0));
ALTER TABLE accounts ADD CONSTRAINT chk_account_status
    CHECK (status IN ('active', 'frozen', 'closed'));

CREATE TABLE IF NOT EXISTS fund_holds (
    id              UUID PRIMARY KEY,
    account_id      UUID NOT NULL REFERENCES accounts(id) ON DELETE RESTRICT,
    idempotency_key TEXT NOT NULL UNIQUE,
    amount          BIGINT NOT NULL CHECK (amount > 0),
    status          TEXT NOT NULL DEFAULT 'held' CHECK (status IN ('held', 'released')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    released_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_fund_holds_account
    ON fund_holds (account_id, created_at);
