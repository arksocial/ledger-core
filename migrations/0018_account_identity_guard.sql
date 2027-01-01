CREATE OR REPLACE FUNCTION enforce_account_identity_immutable() RETURNS trigger AS $$
BEGIN
    IF (NEW.id IS DISTINCT FROM OLD.id
        OR NEW.code IS DISTINCT FROM OLD.code
        OR NEW.currency IS DISTINCT FROM OLD.currency)
       AND EXISTS (
           SELECT 1
           FROM entries
           WHERE account_id = OLD.id
       ) THEN
        RAISE EXCEPTION 'account identity cannot be changed after entries exist';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_account_identity_immutable ON accounts;
CREATE TRIGGER trg_account_identity_immutable
BEFORE UPDATE OF id, code, currency ON accounts
FOR EACH ROW EXECUTE FUNCTION enforce_account_identity_immutable();
