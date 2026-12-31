CREATE TABLE IF NOT EXISTS fx_transaction_provenance_review (
    transaction_id UUID PRIMARY KEY REFERENCES transactions (id) ON DELETE RESTRICT,
    reason         TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transaction_reversal_review (
    original_transaction_id  UUID PRIMARY KEY REFERENCES transactions (id) ON DELETE RESTRICT,
    reversal_transaction_id UUID NOT NULL UNIQUE REFERENCES transactions (id) ON DELETE RESTRICT,
    reason                  TEXT NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS writer_failsafe (
    singleton  INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    paused     BOOLEAN NOT NULL DEFAULT FALSE,
    reason     TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO writer_failsafe (singleton)
VALUES (1)
ON CONFLICT (singleton) DO NOTHING;

ALTER TABLE transactions
    ADD COLUMN IF NOT EXISTS fx_provenance_verified BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE fx_revaluation_corrections
    ADD COLUMN IF NOT EXISTS provenance_verified BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE transaction_reversals
    ADD COLUMN IF NOT EXISTS provenance_verified BOOLEAN NOT NULL DEFAULT FALSE;

DROP TRIGGER IF EXISTS trg_fx_revaluation_corrections_immutable ON fx_revaluation_corrections;

UPDATE fx_revaluation_corrections AS frc
SET provenance_verified = TRUE
WHERE EXISTS (
    SELECT 1
    FROM transactions t
    WHERE t.id = frc.original_transaction_id
      AND (
          t.fx_provenance_verified
          OR EXISTS (
              SELECT 1
              FROM command_receipts cr
              WHERE cr.command_type = 'post_fx_transaction'
                AND cr.status = 'succeeded'
                AND jsonb_typeof(cr.result #> '{posted,transaction_id}') = 'string'
                AND cr.result #>> '{posted,transaction_id}' = t.id::text
                AND jsonb_typeof(cr.result #> '{posted,idempotency_key}') = 'string'
                AND cr.result #>> '{posted,idempotency_key}' = t.idempotency_key
                AND jsonb_typeof(cr.result #> '{posted,replayed}') = 'boolean'
                AND cr.result #>> '{posted,replayed}' = 'false'
          )
      )
)
AND EXISTS (
    SELECT 1
    FROM transactions correction
    JOIN command_receipts cr ON cr.command_type = 'revalue_fx_transaction'
    WHERE correction.id = frc.correction_transaction_id
      AND cr.status = 'succeeded'
      AND jsonb_typeof(cr.result #> '{posted,transaction_id}') = 'string'
      AND cr.result #>> '{posted,transaction_id}' = correction.id::text
      AND jsonb_typeof(cr.result #> '{posted,idempotency_key}') = 'string'
      AND cr.result #>> '{posted,idempotency_key}' = correction.idempotency_key
      AND jsonb_typeof(cr.result #> '{posted,entry_count}') = 'number'
      AND cr.result #>> '{posted,entry_count}' = '3'
      AND jsonb_typeof(cr.result #> '{posted,replayed}') = 'boolean'
      AND cr.result #>> '{posted,replayed}' = 'false'
);

INSERT INTO fx_revaluation_correction_review (correction_transaction_id, reason)
SELECT correction_transaction_id, 'correction_provenance_unverified'
FROM fx_revaluation_corrections
WHERE NOT provenance_verified
ON CONFLICT DO NOTHING;

INSERT INTO fx_transaction_provenance_review (transaction_id, reason)
SELECT t.id, 'original_fx_provenance_unverified'
FROM transactions t
WHERE t.metadata ? 'fx'
  AND NOT (
      t.fx_provenance_verified
      OR EXISTS (
          SELECT 1
          FROM command_receipts cr
          WHERE cr.command_type = 'post_fx_transaction'
            AND cr.status = 'succeeded'
            AND jsonb_typeof(cr.result #> '{posted,transaction_id}') = 'string'
            AND cr.result #>> '{posted,transaction_id}' = t.id::text
            AND jsonb_typeof(cr.result #> '{posted,idempotency_key}') = 'string'
            AND cr.result #>> '{posted,idempotency_key}' = t.idempotency_key
            AND jsonb_typeof(cr.result #> '{posted,replayed}') = 'boolean'
            AND cr.result #>> '{posted,replayed}' = 'false'
      )
  )
ON CONFLICT DO NOTHING;

INSERT INTO transaction_reversal_review (
    original_transaction_id,
    reversal_transaction_id,
    reason
)
SELECT original_transaction_id, reversal_transaction_id, 'legacy_reversal_provenance_unverified'
FROM transaction_reversals
WHERE NOT provenance_verified
ON CONFLICT DO NOTHING;

CREATE TRIGGER trg_fx_revaluation_corrections_immutable
BEFORE UPDATE OR DELETE ON fx_revaluation_corrections
FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();
