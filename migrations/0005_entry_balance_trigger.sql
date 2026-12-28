CREATE OR REPLACE FUNCTION enforce_entry_transaction_balance() RETURNS trigger AS $$
DECLARE
    v_sum numeric;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM transactions WHERE id = NEW.transaction_id) THEN
        RAISE EXCEPTION 'transaction % does not exist', NEW.transaction_id;
    END IF;

    SELECT SUM(amount) INTO v_sum
    FROM entries
    WHERE transaction_id = NEW.transaction_id AND currency = NEW.currency;
    IF v_sum <> 0 THEN
        RAISE EXCEPTION 'unbalanced entries for transaction % currency %: sum=%', NEW.transaction_id, NEW.currency, v_sum;
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER trg_entry_transaction_balance
AFTER INSERT ON entries
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION enforce_entry_transaction_balance();
