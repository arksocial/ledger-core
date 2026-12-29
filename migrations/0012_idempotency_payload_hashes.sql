ALTER TABLE transactions ADD COLUMN IF NOT EXISTS payload_hash UUID;
ALTER TABLE fund_holds ADD COLUMN IF NOT EXISTS payload_hash UUID;
