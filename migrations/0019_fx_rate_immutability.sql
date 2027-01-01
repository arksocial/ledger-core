DROP TRIGGER IF EXISTS trg_fx_rates_immutable ON fx_rates;
CREATE TRIGGER trg_fx_rates_immutable
BEFORE UPDATE OR DELETE ON fx_rates
FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_fx_rates_no_truncate ON fx_rates;
CREATE TRIGGER trg_fx_rates_no_truncate
BEFORE TRUNCATE ON fx_rates
FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();
