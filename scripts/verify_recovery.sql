DO $$
DECLARE
    unbalanced_count BIGINT;
    missing_entries_count BIGINT;
    drifted_count BIGINT;
    mismatch_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO unbalanced_count FROM (
        SELECT transaction_id, currency
        FROM entries
        GROUP BY transaction_id, currency
        HAVING SUM(amount) <> 0
    ) AS unbalanced;
    IF unbalanced_count <> 0 THEN
        RAISE EXCEPTION 'unbalanced entry groups: %', unbalanced_count;
    END IF;

    SELECT COUNT(*) INTO missing_entries_count
    FROM transactions t
    WHERE NOT EXISTS (
        SELECT 1 FROM entries e WHERE e.transaction_id = t.id
    );
    IF missing_entries_count <> 0 THEN
        RAISE EXCEPTION 'transactions without entries: %', missing_entries_count;
    END IF;

    SELECT COUNT(*) INTO mismatch_count
    FROM entries e
    JOIN accounts a ON a.id = e.account_id
    WHERE e.currency <> a.currency;
    IF mismatch_count <> 0 THEN
        RAISE EXCEPTION 'currency mismatches: %', mismatch_count;
    END IF;

    SELECT COUNT(*) INTO drifted_count
    FROM accounts a
    WHERE a.balance <> COALESCE((
        SELECT SUM(e.amount)
        FROM entries e
        WHERE e.account_id = a.id AND e.currency = a.currency
    ), 0);
    IF drifted_count <> 0 THEN
        RAISE EXCEPTION 'account balance drift: %', drifted_count;
    END IF;
END $$;
