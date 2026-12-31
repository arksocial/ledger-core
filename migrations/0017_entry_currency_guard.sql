CREATE OR REPLACE FUNCTION enforce_entry_account_currency() RETURNS trigger AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM accounts a
        WHERE a.id = NEW.account_id
          AND a.currency = NEW.currency
    ) THEN
        RAISE EXCEPTION 'entry currency % does not match account currency for account %',
            NEW.currency, NEW.account_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_entry_account_currency ON entries;
CREATE TRIGGER trg_entry_account_currency
BEFORE INSERT ON entries
FOR EACH ROW EXECUTE FUNCTION enforce_entry_account_currency();

DROP TRIGGER IF EXISTS trg_transactions_no_truncate ON transactions;
CREATE TRIGGER trg_transactions_no_truncate
BEFORE TRUNCATE ON transactions
FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_entries_no_truncate ON entries;
CREATE TRIGGER trg_entries_no_truncate
BEFORE TRUNCATE ON entries
FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();
