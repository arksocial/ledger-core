-- Minimal schema extension for cross-currency double-entry support.
-- Stores ISO currency directly on each entry so every currency can be audited
-- independently for zero-sum balance without joining accounts.

ALTER TABLE entries
    ADD COLUMN IF NOT EXISTS currency CHAR(3);

-- Backfill existing entries from their account's currency (if any exist).
UPDATE entries e
SET currency = a.currency
FROM accounts a
WHERE e.account_id = a.id
  AND e.currency IS NULL;

ALTER TABLE entries
    ALTER COLUMN currency SET NOT NULL;

CREATE INDEX IF NOT EXISTS idx_entries_tx_currency ON entries(transaction_id, currency);
