-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_entries_currency_account
    ON entries (currency, account_id);
