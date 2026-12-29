-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_entries_account_created
    ON entries (account_id, created_at, id);
