CREATE TABLE IF NOT EXISTS ledgers (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code             TEXT NOT NULL,
    tenant_ref       TEXT,
    legal_entity_ref TEXT,
    status           TEXT NOT NULL DEFAULT 'needs_review',
    version          INTEGER NOT NULL DEFAULT 1,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_ledgers_code CHECK (length(btrim(code)) > 0),
    CONSTRAINT chk_ledgers_tenant_ref CHECK (tenant_ref IS NULL OR length(btrim(tenant_ref)) > 0),
    CONSTRAINT chk_ledgers_legal_entity_ref CHECK (legal_entity_ref IS NULL OR length(btrim(legal_entity_ref)) > 0),
    CONSTRAINT chk_ledgers_status CHECK (status IN ('needs_review', 'active', 'retired')),
    CONSTRAINT chk_ledgers_version CHECK (version > 0),
    CONSTRAINT chk_ledgers_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ledgers_tenant_code_version
    ON ledgers (COALESCE(tenant_ref, ''), code, version);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ledgers_one_active_version
    ON ledgers (COALESCE(tenant_ref, ''), code) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_ledgers_status ON ledgers (status, created_at);

CREATE OR REPLACE FUNCTION guard_ledger_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'ledgers are append-only';
    END IF;

    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.code IS DISTINCT FROM OLD.code
       OR NEW.tenant_ref IS DISTINCT FROM OLD.tenant_ref
       OR NEW.version IS DISTINCT FROM OLD.version
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'ledger identity is immutable';
    END IF;

    IF OLD.status = 'retired' AND NEW.status IS DISTINCT FROM 'retired' THEN
        RAISE EXCEPTION 'retired ledger status is terminal';
    END IF;

    IF OLD.status = 'active' AND NEW.status = 'needs_review' THEN
        RAISE EXCEPTION 'active ledger cannot return to needs_review';
    END IF;

    IF OLD.status <> 'needs_review' AND (
        NEW.legal_entity_ref IS DISTINCT FROM OLD.legal_entity_ref
        OR NEW.metadata IS DISTINCT FROM OLD.metadata
    ) THEN
        RAISE EXCEPTION 'reviewed ledger definition is immutable';
    END IF;

    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_ledgers_guard ON ledgers;
CREATE TRIGGER trg_ledgers_guard
    BEFORE UPDATE OR DELETE ON ledgers
    FOR EACH ROW EXECUTE FUNCTION guard_ledger_mutation();

DROP TRIGGER IF EXISTS trg_ledgers_no_truncate ON ledgers;
CREATE TRIGGER trg_ledgers_no_truncate
    BEFORE TRUNCATE ON ledgers
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

CREATE TABLE IF NOT EXISTS books (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ledger_id  UUID NOT NULL REFERENCES ledgers(id) ON DELETE RESTRICT,
    code       TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'needs_review',
    version    INTEGER NOT NULL DEFAULT 1,
    metadata   JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_books_code CHECK (length(btrim(code)) > 0),
    CONSTRAINT chk_books_status CHECK (status IN ('needs_review', 'active', 'retired')),
    CONSTRAINT chk_books_version CHECK (version > 0),
    CONSTRAINT chk_books_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_books_ledger_code_version
    ON books (ledger_id, code, version);
CREATE UNIQUE INDEX IF NOT EXISTS idx_books_one_active_version
    ON books (ledger_id, code) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_books_status ON books (status, created_at);

CREATE OR REPLACE FUNCTION guard_book_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'books are append-only';
    END IF;

    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.ledger_id IS DISTINCT FROM OLD.ledger_id
       OR NEW.code IS DISTINCT FROM OLD.code
       OR NEW.version IS DISTINCT FROM OLD.version
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'book identity is immutable';
    END IF;

    IF OLD.status = 'retired' AND NEW.status IS DISTINCT FROM 'retired' THEN
        RAISE EXCEPTION 'retired book status is terminal';
    END IF;

    IF OLD.status = 'active' AND NEW.status = 'needs_review' THEN
        RAISE EXCEPTION 'active book cannot return to needs_review';
    END IF;

    IF OLD.status <> 'needs_review' AND NEW.metadata IS DISTINCT FROM OLD.metadata THEN
        RAISE EXCEPTION 'reviewed book definition is immutable';
    END IF;

    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION enforce_book_ledger_active() RETURNS trigger AS $$
BEGIN
    IF NEW.status = 'active' AND NOT EXISTS (
        SELECT 1 FROM ledgers WHERE id = NEW.ledger_id AND status = 'active'
    ) THEN
        RAISE EXCEPTION 'active book requires an active ledger';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_books_guard ON books;
CREATE TRIGGER trg_books_guard
    BEFORE UPDATE OR DELETE ON books
    FOR EACH ROW EXECUTE FUNCTION guard_book_mutation();

DROP TRIGGER IF EXISTS trg_books_ledger_active ON books;
CREATE TRIGGER trg_books_ledger_active
    BEFORE INSERT OR UPDATE ON books
    FOR EACH ROW EXECUTE FUNCTION enforce_book_ledger_active();

DROP TRIGGER IF EXISTS trg_books_no_truncate ON books;
CREATE TRIGGER trg_books_no_truncate
    BEFORE TRUNCATE ON books
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

CREATE TABLE IF NOT EXISTS account_book_mappings (
    mapping_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id    UUID NOT NULL UNIQUE REFERENCES accounts(id) ON DELETE RESTRICT,
    book_id       UUID NOT NULL REFERENCES books(id) ON DELETE RESTRICT,
    status        TEXT NOT NULL DEFAULT 'needs_review',
    review_reason TEXT,
    reviewed_by   TEXT,
    reviewed_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_account_book_mapping_status
        CHECK (status IN ('needs_review', 'approved', 'rejected')),
    CONSTRAINT chk_account_book_mapping_review CHECK (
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

CREATE TABLE IF NOT EXISTS transaction_book_mappings (
    mapping_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id UUID NOT NULL UNIQUE REFERENCES transactions(id) ON DELETE RESTRICT,
    book_id       UUID NOT NULL REFERENCES books(id) ON DELETE RESTRICT,
    status        TEXT NOT NULL DEFAULT 'needs_review',
    review_reason TEXT,
    reviewed_by   TEXT,
    reviewed_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_transaction_book_mapping_status
        CHECK (status IN ('needs_review', 'approved', 'rejected')),
    CONSTRAINT chk_transaction_book_mapping_review CHECK (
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

CREATE TABLE IF NOT EXISTS hold_book_mappings (
    mapping_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hold_id       UUID NOT NULL UNIQUE REFERENCES fund_holds(id) ON DELETE RESTRICT,
    book_id       UUID NOT NULL REFERENCES books(id) ON DELETE RESTRICT,
    status        TEXT NOT NULL DEFAULT 'needs_review',
    review_reason TEXT,
    reviewed_by   TEXT,
    reviewed_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_hold_book_mapping_status
        CHECK (status IN ('needs_review', 'approved', 'rejected')),
    CONSTRAINT chk_hold_book_mapping_review CHECK (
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

CREATE INDEX IF NOT EXISTS idx_account_book_mappings_book
    ON account_book_mappings (book_id, account_id);
CREATE INDEX IF NOT EXISTS idx_transaction_book_mappings_book
    ON transaction_book_mappings (book_id, transaction_id);
CREATE INDEX IF NOT EXISTS idx_hold_book_mappings_book
    ON hold_book_mappings (book_id, hold_id);

CREATE OR REPLACE FUNCTION guard_book_mapping_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'book mappings are append-only';
    END IF;

    IF (to_jsonb(NEW) - 'status' - 'book_id' - 'review_reason' - 'reviewed_by' - 'reviewed_at' - 'updated_at')
       IS DISTINCT FROM
       (to_jsonb(OLD) - 'status' - 'book_id' - 'review_reason' - 'reviewed_by' - 'reviewed_at' - 'updated_at') THEN
        RAISE EXCEPTION 'book mapping identity is immutable';
    END IF;

    IF OLD.status IN ('approved', 'rejected') AND (
        NEW.status IS DISTINCT FROM OLD.status
        OR NEW.book_id IS DISTINCT FROM OLD.book_id
        OR NEW.review_reason IS DISTINCT FROM OLD.review_reason
        OR NEW.reviewed_by IS DISTINCT FROM OLD.reviewed_by
        OR NEW.reviewed_at IS DISTINCT FROM OLD.reviewed_at
    ) THEN
        RAISE EXCEPTION 'reviewed book mapping is immutable';
    END IF;

    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION enforce_book_mapping_active() RETURNS trigger AS $$
BEGIN
    IF NEW.status = 'approved' AND NOT EXISTS (
        SELECT 1
        FROM books b
        JOIN ledgers l ON l.id = b.ledger_id
        WHERE b.id = NEW.book_id
          AND b.status = 'active'
          AND l.status = 'active'
    ) THEN
        RAISE EXCEPTION 'approved book mapping requires an active book and ledger';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_account_book_mappings_guard ON account_book_mappings;
CREATE TRIGGER trg_account_book_mappings_guard
    BEFORE UPDATE OR DELETE ON account_book_mappings
    FOR EACH ROW EXECUTE FUNCTION guard_book_mapping_mutation();

DROP TRIGGER IF EXISTS trg_account_book_mappings_active ON account_book_mappings;
CREATE TRIGGER trg_account_book_mappings_active
    BEFORE INSERT OR UPDATE ON account_book_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_book_mapping_active();

DROP TRIGGER IF EXISTS trg_account_book_mappings_no_truncate ON account_book_mappings;
CREATE TRIGGER trg_account_book_mappings_no_truncate
    BEFORE TRUNCATE ON account_book_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_transaction_book_mappings_guard ON transaction_book_mappings;
CREATE TRIGGER trg_transaction_book_mappings_guard
    BEFORE UPDATE OR DELETE ON transaction_book_mappings
    FOR EACH ROW EXECUTE FUNCTION guard_book_mapping_mutation();

DROP TRIGGER IF EXISTS trg_transaction_book_mappings_active ON transaction_book_mappings;
CREATE TRIGGER trg_transaction_book_mappings_active
    BEFORE INSERT OR UPDATE ON transaction_book_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_book_mapping_active();

DROP TRIGGER IF EXISTS trg_transaction_book_mappings_no_truncate ON transaction_book_mappings;
CREATE TRIGGER trg_transaction_book_mappings_no_truncate
    BEFORE TRUNCATE ON transaction_book_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_hold_book_mappings_guard ON hold_book_mappings;
CREATE TRIGGER trg_hold_book_mappings_guard
    BEFORE UPDATE OR DELETE ON hold_book_mappings
    FOR EACH ROW EXECUTE FUNCTION guard_book_mapping_mutation();

DROP TRIGGER IF EXISTS trg_hold_book_mappings_active ON hold_book_mappings;
CREATE TRIGGER trg_hold_book_mappings_active
    BEFORE INSERT OR UPDATE ON hold_book_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_book_mapping_active();

DROP TRIGGER IF EXISTS trg_hold_book_mappings_no_truncate ON hold_book_mappings;
CREATE TRIGGER trg_hold_book_mappings_no_truncate
    BEFORE TRUNCATE ON hold_book_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();
