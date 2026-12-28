CREATE TABLE IF NOT EXISTS fx_rates (
    id            UUID PRIMARY KEY,
    base_currency CHAR(3) NOT NULL,
    quote_currency CHAR(3) NOT NULL,
    rate          NUMERIC NOT NULL CHECK (rate > 0),
    source        TEXT NOT NULL DEFAULT 'manual',
    effective_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_fx_rate_currencies CHECK (base_currency <> quote_currency),
    UNIQUE (base_currency, quote_currency, effective_at)
);

CREATE INDEX IF NOT EXISTS idx_fx_rates_pair_effective
    ON fx_rates (base_currency, quote_currency, effective_at DESC);
