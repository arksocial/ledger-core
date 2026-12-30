CREATE TABLE IF NOT EXISTS fx_valuation_state (
    transaction_id UUID PRIMARY KEY REFERENCES transactions (id),
    basis_rate     TEXT NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
