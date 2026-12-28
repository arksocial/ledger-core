CREATE TABLE IF NOT EXISTS transaction_reversals (
    original_transaction_id UUID PRIMARY KEY REFERENCES transactions(id) ON DELETE RESTRICT,
    reversal_transaction_id UUID NOT NULL UNIQUE REFERENCES transactions(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO transaction_reversals (original_transaction_id, reversal_transaction_id, created_at)
SELECT (metadata->'reversal'->>'original_transaction_id')::uuid, id, created_at
FROM transactions
WHERE metadata ? 'reversal'
ON CONFLICT DO NOTHING;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM transactions t
        WHERE NOT EXISTS (SELECT 1 FROM entries e WHERE e.transaction_id = t.id)
    ) THEN
        RAISE EXCEPTION 'transaction without entries found';
    END IF;

    IF EXISTS (
        SELECT 1 FROM (
            SELECT transaction_id, currency
            FROM entries
            GROUP BY transaction_id, currency
            HAVING SUM(amount) <> 0
        ) unbalanced
    ) THEN
        RAISE EXCEPTION 'unbalanced entries found';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION enforce_transaction_entries() RETURNS trigger AS $$
DECLARE
    v_currency text;
    v_sum numeric;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM entries WHERE transaction_id = NEW.id) THEN
        RAISE EXCEPTION 'transaction % has no entries', NEW.id;
    END IF;

    FOR v_currency IN
        SELECT currency FROM entries WHERE transaction_id = NEW.id GROUP BY currency
    LOOP
        SELECT SUM(amount) INTO v_sum
        FROM entries
        WHERE transaction_id = NEW.id AND currency = v_currency;
        IF v_sum <> 0 THEN
            RAISE EXCEPTION 'unbalanced entries for transaction % currency %: sum=%', NEW.id, v_currency, v_sum;
        END IF;
    END LOOP;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER trg_transaction_entries_balance
AFTER INSERT ON transactions
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION enforce_transaction_entries();
