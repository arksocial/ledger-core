CREATE TABLE IF NOT EXISTS transaction_idempotency_mappings (
    mapping_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id  UUID NOT NULL UNIQUE REFERENCES transactions(id) ON DELETE RESTRICT,
    book_id         UUID NOT NULL REFERENCES books(id) ON DELETE RESTRICT,
    idempotency_key TEXT NOT NULL,
    payload_hash    UUID,
    status          TEXT NOT NULL DEFAULT 'needs_review',
    review_reason   TEXT,
    reviewed_by     TEXT,
    reviewed_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_transaction_idempotency_key CHECK (length(btrim(idempotency_key)) > 0),
    CONSTRAINT chk_transaction_idempotency_status
        CHECK (status IN ('needs_review', 'approved', 'rejected')),
    CONSTRAINT chk_transaction_idempotency_review CHECK (
        (
            status = 'needs_review'
            AND reviewed_by IS NULL
            AND reviewed_at IS NULL
        )
        OR (
            status IN ('approved', 'rejected')
            AND reviewed_by IS NOT NULL
            AND length(btrim(reviewed_by)) > 0
            AND reviewed_at IS NOT NULL
            AND review_reason IS NOT NULL
            AND length(btrim(review_reason)) > 0
        )
    )
);

CREATE TABLE IF NOT EXISTS hold_idempotency_mappings (
    mapping_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hold_id         UUID NOT NULL UNIQUE REFERENCES fund_holds(id) ON DELETE RESTRICT,
    book_id         UUID NOT NULL REFERENCES books(id) ON DELETE RESTRICT,
    idempotency_key TEXT NOT NULL,
    payload_hash    UUID,
    status          TEXT NOT NULL DEFAULT 'needs_review',
    review_reason   TEXT,
    reviewed_by     TEXT,
    reviewed_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_hold_idempotency_key CHECK (length(btrim(idempotency_key)) > 0),
    CONSTRAINT chk_hold_idempotency_status
        CHECK (status IN ('needs_review', 'approved', 'rejected')),
    CONSTRAINT chk_hold_idempotency_review CHECK (
        (
            status = 'needs_review'
            AND reviewed_by IS NULL
            AND reviewed_at IS NULL
        )
        OR (
            status IN ('approved', 'rejected')
            AND reviewed_by IS NOT NULL
            AND length(btrim(reviewed_by)) > 0
            AND reviewed_at IS NOT NULL
            AND review_reason IS NOT NULL
            AND length(btrim(review_reason)) > 0
        )
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_transaction_idempotency_scoped
    ON transaction_idempotency_mappings (book_id, idempotency_key) WHERE status = 'approved';
CREATE UNIQUE INDEX IF NOT EXISTS idx_hold_idempotency_scoped
    ON hold_idempotency_mappings (book_id, idempotency_key) WHERE status = 'approved';
CREATE INDEX IF NOT EXISTS idx_transaction_idempotency_book
    ON transaction_idempotency_mappings (book_id, transaction_id);
CREATE INDEX IF NOT EXISTS idx_hold_idempotency_book
    ON hold_idempotency_mappings (book_id, hold_id);

CREATE OR REPLACE FUNCTION guard_scoped_idempotency_mapping_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'scoped idempotency mappings are append-only';
    END IF;

    IF (to_jsonb(NEW) - 'status' - 'book_id' - 'idempotency_key' - 'payload_hash' - 'review_reason' - 'reviewed_by' - 'reviewed_at' - 'updated_at')
       IS DISTINCT FROM
       (to_jsonb(OLD) - 'status' - 'book_id' - 'idempotency_key' - 'payload_hash' - 'review_reason' - 'reviewed_by' - 'reviewed_at' - 'updated_at') THEN
        RAISE EXCEPTION 'scoped idempotency mapping identity is immutable';
    END IF;

    IF OLD.status IN ('approved', 'rejected') AND (
        NEW.status IS DISTINCT FROM OLD.status
        OR NEW.book_id IS DISTINCT FROM OLD.book_id
        OR NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key
        OR NEW.payload_hash IS DISTINCT FROM OLD.payload_hash
        OR NEW.review_reason IS DISTINCT FROM OLD.review_reason
        OR NEW.reviewed_by IS DISTINCT FROM OLD.reviewed_by
        OR NEW.reviewed_at IS DISTINCT FROM OLD.reviewed_at
    ) THEN
        RAISE EXCEPTION 'reviewed scoped idempotency mapping is immutable';
    END IF;

    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION enforce_transaction_idempotency_mapping() RETURNS trigger AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM transactions t
        WHERE t.id = NEW.transaction_id
          AND t.idempotency_key = NEW.idempotency_key
          AND t.payload_hash IS NOT DISTINCT FROM NEW.payload_hash
    ) THEN
        RAISE EXCEPTION 'transaction idempotency mapping does not match the transaction';
    END IF;

    IF NEW.status = 'approved' AND NEW.payload_hash IS NULL THEN
        RAISE EXCEPTION 'approved idempotency mapping requires a payload hash';
    END IF;

    IF NEW.status = 'approved' AND NOT EXISTS (
        SELECT 1 FROM transaction_book_mappings tb
        WHERE tb.transaction_id = NEW.transaction_id
          AND tb.book_id = NEW.book_id
          AND tb.status = 'approved'
    ) THEN
        RAISE EXCEPTION 'approved idempotency mapping requires an approved transaction book mapping';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION enforce_hold_idempotency_mapping() RETURNS trigger AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM fund_holds f
        WHERE f.id = NEW.hold_id
          AND f.idempotency_key = NEW.idempotency_key
          AND f.payload_hash IS NOT DISTINCT FROM NEW.payload_hash
    ) THEN
        RAISE EXCEPTION 'hold idempotency mapping does not match the hold';
    END IF;

    IF NEW.status = 'approved' AND NEW.payload_hash IS NULL THEN
        RAISE EXCEPTION 'approved idempotency mapping requires a payload hash';
    END IF;

    IF NEW.status = 'approved' AND NOT EXISTS (
        SELECT 1 FROM hold_book_mappings hb
        WHERE hb.hold_id = NEW.hold_id
          AND hb.book_id = NEW.book_id
          AND hb.status = 'approved'
    ) THEN
        RAISE EXCEPTION 'approved idempotency mapping requires an approved hold book mapping';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_transaction_idempotency_mappings_guard ON transaction_idempotency_mappings;
CREATE TRIGGER trg_transaction_idempotency_mappings_guard
    BEFORE UPDATE OR DELETE ON transaction_idempotency_mappings
    FOR EACH ROW EXECUTE FUNCTION guard_scoped_idempotency_mapping_mutation();

DROP TRIGGER IF EXISTS trg_transaction_idempotency_mappings_active ON transaction_idempotency_mappings;
CREATE TRIGGER trg_transaction_idempotency_mappings_active
    BEFORE INSERT OR UPDATE ON transaction_idempotency_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_book_mapping_active();

DROP TRIGGER IF EXISTS trg_transaction_idempotency_mappings_validate ON transaction_idempotency_mappings;
CREATE TRIGGER trg_transaction_idempotency_mappings_validate
    BEFORE INSERT OR UPDATE ON transaction_idempotency_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_transaction_idempotency_mapping();

DROP TRIGGER IF EXISTS trg_transaction_idempotency_mappings_no_truncate ON transaction_idempotency_mappings;
CREATE TRIGGER trg_transaction_idempotency_mappings_no_truncate
    BEFORE TRUNCATE ON transaction_idempotency_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_hold_idempotency_mappings_guard ON hold_idempotency_mappings;
CREATE TRIGGER trg_hold_idempotency_mappings_guard
    BEFORE UPDATE OR DELETE ON hold_idempotency_mappings
    FOR EACH ROW EXECUTE FUNCTION guard_scoped_idempotency_mapping_mutation();

DROP TRIGGER IF EXISTS trg_hold_idempotency_mappings_active ON hold_idempotency_mappings;
CREATE TRIGGER trg_hold_idempotency_mappings_active
    BEFORE INSERT OR UPDATE ON hold_idempotency_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_book_mapping_active();

DROP TRIGGER IF EXISTS trg_hold_idempotency_mappings_validate ON hold_idempotency_mappings;
CREATE TRIGGER trg_hold_idempotency_mappings_validate
    BEFORE INSERT OR UPDATE ON hold_idempotency_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_hold_idempotency_mapping();

DROP TRIGGER IF EXISTS trg_hold_idempotency_mappings_no_truncate ON hold_idempotency_mappings;
CREATE TRIGGER trg_hold_idempotency_mappings_no_truncate
    BEFORE TRUNCATE ON hold_idempotency_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();
