-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_created
    ON transactions (created_at);
