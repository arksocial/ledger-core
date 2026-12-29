-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_entries_currency_created
    ON entries (currency, created_at, id);
