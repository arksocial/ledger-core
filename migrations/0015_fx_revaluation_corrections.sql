CREATE TABLE IF NOT EXISTS fx_revaluation_corrections (
    correction_transaction_id UUID PRIMARY KEY REFERENCES transactions (id) ON DELETE RESTRICT,
    original_transaction_id UUID NOT NULL REFERENCES transactions (id) ON DELETE RESTRICT,
    old_rate                  TEXT NOT NULL,
    new_rate                  TEXT NOT NULL,
    delta                     BIGINT NOT NULL CHECK (delta <> 0),
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fx_revaluation_corrections_original
    ON fx_revaluation_corrections (original_transaction_id, correction_transaction_id);

CREATE TABLE IF NOT EXISTS fx_revaluation_correction_review (
    correction_transaction_id UUID PRIMARY KEY REFERENCES transactions (id) ON DELETE RESTRICT,
    reason                     TEXT NOT NULL,
    created_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$
DECLARE
    v_candidate RECORD;
    v_original_id UUID;
    v_original_metadata JSONB;
    v_old_rate TEXT;
    v_new_rate TEXT;
    v_delta BIGINT;
    v_from_amount BIGINT;
    v_to_amount BIGINT;
    v_to_currency TEXT;
    v_to_account TEXT;
    v_to_clearing TEXT;
    v_clearing_prefix TEXT;
    v_expected_delta NUMERIC;
    v_old_numerator NUMERIC;
    v_new_numerator NUMERIC;
    v_old_scale INTEGER;
    v_new_scale INTEGER;
    v_entry_count BIGINT;
    v_destination_count BIGINT;
    v_clearing_count BIGINT;
    v_pnl_count BIGINT;
    v_currency_ok BOOLEAN;
    v_ready BOOLEAN;
BEGIN
    FOR v_candidate IN
        SELECT id, idempotency_key, metadata, created_at
        FROM transactions
        WHERE metadata ? 'revaluation'
          AND metadata #>> '{revaluation,original_transaction_id}' IS NOT NULL
          AND NOT (metadata ? 'fx')
          AND NOT EXISTS (
              SELECT 1
              FROM transaction_reversals tr
              WHERE tr.reversal_transaction_id = transactions.id
          )
        ORDER BY created_at, id
    LOOP
        BEGIN
            v_original_id := NULL;
            v_original_metadata := NULL;
            v_old_rate := NULL;
            v_new_rate := NULL;
            v_delta := NULL;
            v_from_amount := NULL;
            v_to_amount := NULL;
            v_to_currency := NULL;
            v_to_account := NULL;
            v_to_clearing := NULL;
            v_clearing_prefix := NULL;
            v_expected_delta := NULL;
            v_old_numerator := NULL;
            v_new_numerator := NULL;
            v_old_scale := NULL;
            v_new_scale := NULL;
            v_entry_count := NULL;
            v_destination_count := NULL;
            v_clearing_count := NULL;
            v_pnl_count := NULL;
            v_currency_ok := NULL;
            v_ready := FALSE;

            IF jsonb_typeof(v_candidate.metadata #> '{revaluation,original_transaction_id}') IS DISTINCT FROM 'string'
               OR jsonb_typeof(v_candidate.metadata #> '{revaluation,old_rate}') IS DISTINCT FROM 'string'
               OR jsonb_typeof(v_candidate.metadata #> '{revaluation,new_rate}') IS DISTINCT FROM 'string'
               OR jsonb_typeof(v_candidate.metadata #> '{revaluation,delta}') IS DISTINCT FROM 'number' THEN
                CONTINUE;
            END IF;
            v_original_id := (v_candidate.metadata #>> '{revaluation,original_transaction_id}')::uuid;
            v_old_rate := btrim(v_candidate.metadata #>> '{revaluation,old_rate}');
            v_new_rate := btrim(v_candidate.metadata #>> '{revaluation,new_rate}');
            IF v_old_rate IS NULL OR v_new_rate IS NULL THEN
                CONTINUE;
            END IF;
            IF v_old_rate !~ '^[0-9]+(\.[0-9]{0,18})?$'
               OR v_new_rate !~ '^[0-9]+(\.[0-9]{0,18})?$' THEN
                CONTINUE;
            END IF;
            IF v_old_rate::numeric <= 0 OR v_new_rate::numeric <= 0 THEN
                CONTINUE;
            END IF;
            v_old_numerator := replace(v_old_rate, '.', '')::numeric;
            v_new_numerator := replace(v_new_rate, '.', '')::numeric;
            v_old_scale := length(split_part(v_old_rate, '.', 2));
            v_new_scale := length(split_part(v_new_rate, '.', 2));
            IF v_old_numerator * power(10::numeric, 18 - v_old_scale)
                   > 170141183460469231731687303715884105727
               OR v_new_numerator * power(10::numeric, 18 - v_new_scale)
                   > 170141183460469231731687303715884105727 THEN
                CONTINUE;
            END IF;
            v_delta := (v_candidate.metadata #>> '{revaluation,delta}')::bigint;
            IF v_delta IS NULL OR v_delta = 0 THEN
                CONTINUE;
            END IF;

            SELECT metadata INTO v_original_metadata
            FROM transactions
            WHERE id = v_original_id;
            IF NOT FOUND OR NOT (v_original_metadata ? 'fx') THEN
                CONTINUE;
            END IF;
            v_from_amount := (v_original_metadata #>> '{fx,from_amount}')::bigint;
            v_to_amount := (v_original_metadata #>> '{fx,to_amount}')::bigint;
            v_to_currency := upper(v_original_metadata #>> '{fx,to_currency}');
            v_clearing_prefix := v_original_metadata #>> '{fx,clearing_prefix}';
            IF v_from_amount IS NULL OR v_from_amount <= 0
               OR v_to_amount IS NULL OR v_to_amount <= 0
               OR v_to_currency IS NULL OR length(v_to_currency) <> 3 THEN
                CONTINUE;
            END IF;

            v_to_account := v_original_metadata #>> '{fx,to_account_code}';
            v_to_clearing := v_original_metadata #>> '{fx,to_clearing_code}';
            IF v_to_clearing IS NULL AND v_clearing_prefix IS NOT NULL THEN
                v_to_clearing := v_clearing_prefix || ':' || v_to_currency;
            END IF;
            IF v_to_account IS NULL THEN
                SELECT a.code INTO v_to_account
                FROM entries e
                JOIN accounts a ON a.id = e.account_id
                WHERE e.transaction_id = v_original_id
                  AND upper(trim(e.currency::text)) = v_to_currency
                  AND e.amount = v_to_amount
                  AND (v_to_clearing IS NULL OR a.code <> v_to_clearing)
                ORDER BY e.id
                LIMIT 1;
            END IF;
            IF v_to_account IS NULL OR v_to_clearing IS NULL
               OR v_to_account = v_to_clearing THEN
                CONTINUE;
            END IF;

            v_expected_delta := round(
                v_from_amount * (v_new_rate::numeric - v_old_rate::numeric)
            );
            IF v_expected_delta <> v_delta THEN
                CONTINUE;
            END IF;

            SELECT
                count(*),
                count(*) FILTER (
                    WHERE a.code = v_to_account AND e.amount = v_delta
                ),
                count(*) FILTER (
                    WHERE a.code = v_to_clearing AND e.amount = -2 * v_delta
                ),
                count(*) FILTER (
                    WHERE a.code NOT IN (v_to_account, v_to_clearing)
                      AND e.amount = v_delta
                ),
                bool_and(upper(trim(e.currency::text)) = v_to_currency)
            INTO
                v_entry_count,
                v_destination_count,
                v_clearing_count,
                v_pnl_count,
                v_currency_ok
            FROM entries e
            JOIN accounts a ON a.id = e.account_id
            WHERE e.transaction_id = v_candidate.id;

            IF v_entry_count = 3
               AND v_destination_count = 1
               AND v_clearing_count = 1
               AND v_pnl_count = 1
               AND v_currency_ok THEN
                v_ready := TRUE;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            v_ready := FALSE;
            RAISE WARNING 'skipping invalid FX revaluation candidate %', v_candidate.id;
        END;

        IF v_ready THEN
            IF EXISTS (
                SELECT 1
                FROM command_receipts cr
                WHERE cr.command_type = 'revalue_fx_transaction'
                  AND cr.status = 'succeeded'
                  AND jsonb_typeof(cr.result #> '{posted,transaction_id}') = 'string'
                  AND cr.result #>> '{posted,transaction_id}' = v_candidate.id::text
                  AND jsonb_typeof(cr.result #> '{posted,idempotency_key}') = 'string'
                  AND cr.result #>> '{posted,idempotency_key}' = v_candidate.idempotency_key
                  AND jsonb_typeof(cr.result #> '{posted,entry_count}') = 'number'
                  AND cr.result #>> '{posted,entry_count}' = '3'
                  AND jsonb_typeof(cr.result #> '{posted,replayed}') = 'boolean'
                  AND cr.result #>> '{posted,replayed}' = 'false'
            ) THEN
                INSERT INTO fx_revaluation_corrections (
                    correction_transaction_id,
                    original_transaction_id,
                    old_rate,
                    new_rate,
                    delta,
                    created_at
                ) VALUES (
                    v_candidate.id,
                    v_original_id,
                    v_old_rate,
                    v_new_rate,
                    v_delta,
                    v_candidate.created_at
                ) ON CONFLICT (correction_transaction_id) DO NOTHING;
            ELSIF NOT EXISTS (
                SELECT 1
                FROM fx_revaluation_corrections frc
                WHERE frc.correction_transaction_id = v_candidate.id
            ) THEN
                INSERT INTO fx_revaluation_correction_review (
                    correction_transaction_id,
                    reason
                ) VALUES (
                    v_candidate.id,
                    'missing_non_replay_revaluation_receipt'
                ) ON CONFLICT (correction_transaction_id) DO NOTHING;
                RAISE WARNING 'FX revaluation correction % requires provenance review', v_candidate.id;
            END IF;
        END IF;
    END LOOP;
END $$;

DROP TRIGGER IF EXISTS trg_fx_revaluation_corrections_immutable ON fx_revaluation_corrections;
CREATE TRIGGER trg_fx_revaluation_corrections_immutable
    BEFORE UPDATE OR DELETE ON fx_revaluation_corrections
    FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();
