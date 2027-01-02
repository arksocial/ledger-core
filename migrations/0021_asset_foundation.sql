CREATE TABLE IF NOT EXISTS assets (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code          TEXT NOT NULL,
    asset_type    TEXT NOT NULL,
    unit_exponent INTEGER,
    status        TEXT NOT NULL DEFAULT 'needs_review',
    version       INTEGER NOT NULL DEFAULT 1,
    issuer        TEXT,
    metadata      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_assets_code CHECK (length(btrim(code)) > 0),
    CONSTRAINT chk_assets_type CHECK (length(btrim(asset_type)) > 0),
    CONSTRAINT chk_assets_exponent CHECK (unit_exponent IS NULL OR unit_exponent >= 0),
    CONSTRAINT chk_assets_status CHECK (status IN ('needs_review', 'active', 'retired')),
    CONSTRAINT chk_assets_version CHECK (version > 0),
    CONSTRAINT chk_assets_active_exponent CHECK (status <> 'active' OR unit_exponent IS NOT NULL),
    CONSTRAINT chk_assets_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_assets_type_code_version
    ON assets (asset_type, code, version);
CREATE UNIQUE INDEX IF NOT EXISTS idx_assets_one_active_version
    ON assets (asset_type, code) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_assets_status ON assets (status, created_at);

CREATE OR REPLACE FUNCTION guard_asset_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'assets are append-only';
    END IF;

    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.code IS DISTINCT FROM OLD.code
       OR NEW.asset_type IS DISTINCT FROM OLD.asset_type
       OR NEW.version IS DISTINCT FROM OLD.version
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'asset identity is immutable';
    END IF;

    IF OLD.status = 'retired' AND NEW.status IS DISTINCT FROM 'retired' THEN
        RAISE EXCEPTION 'retired asset status is terminal';
    END IF;

    IF OLD.status = 'active' AND NEW.status = 'needs_review' THEN
        RAISE EXCEPTION 'active asset cannot return to needs_review';
    END IF;

    IF OLD.status <> 'needs_review' AND (
        NEW.unit_exponent IS DISTINCT FROM OLD.unit_exponent
        OR NEW.issuer IS DISTINCT FROM OLD.issuer
        OR NEW.metadata IS DISTINCT FROM OLD.metadata
    ) THEN
        RAISE EXCEPTION 'reviewed asset definition is immutable';
    END IF;

    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_assets_guard ON assets;
CREATE TRIGGER trg_assets_guard
    BEFORE UPDATE OR DELETE ON assets
    FOR EACH ROW EXECUTE FUNCTION guard_asset_mutation();

DROP TRIGGER IF EXISTS trg_assets_no_truncate ON assets;
CREATE TRIGGER trg_assets_no_truncate
    BEFORE TRUNCATE ON assets
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

CREATE TABLE IF NOT EXISTS legacy_asset_mappings (
    legacy_currency TEXT PRIMARY KEY,
    asset_id        UUID REFERENCES assets(id) ON DELETE RESTRICT,
    status          TEXT NOT NULL DEFAULT 'needs_review',
    review_reason   TEXT,
    reviewed_by     TEXT,
    reviewed_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_legacy_asset_currency CHECK (legacy_currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_legacy_asset_mapping_status
        CHECK (status IN ('needs_review', 'approved', 'rejected')),
    CONSTRAINT chk_legacy_asset_mapping_approval CHECK (
        (status = 'approved' AND asset_id IS NOT NULL) OR status <> 'approved'
    ),
    CONSTRAINT chk_legacy_asset_mapping_review CHECK (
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

CREATE INDEX IF NOT EXISTS idx_legacy_asset_mappings_asset
    ON legacy_asset_mappings (asset_id, legacy_currency);

CREATE OR REPLACE FUNCTION guard_legacy_asset_mapping_mutation() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status = 'approved' AND NOT EXISTS (
            SELECT 1 FROM assets WHERE id = NEW.asset_id AND status = 'active'
        ) THEN
            RAISE EXCEPTION 'legacy asset mapping requires an active asset';
        END IF;
        NEW.updated_at := NOW();
        RETURN NEW;
    END IF;

    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'legacy asset mappings are append-only';
    END IF;

    IF NEW.legacy_currency IS DISTINCT FROM OLD.legacy_currency
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'legacy asset mapping identity is immutable';
    END IF;

    IF OLD.status IN ('approved', 'rejected') AND (
        NEW.status IS DISTINCT FROM OLD.status
        OR NEW.asset_id IS DISTINCT FROM OLD.asset_id
        OR NEW.review_reason IS DISTINCT FROM OLD.review_reason
        OR NEW.reviewed_by IS DISTINCT FROM OLD.reviewed_by
        OR NEW.reviewed_at IS DISTINCT FROM OLD.reviewed_at
    ) THEN
        RAISE EXCEPTION 'reviewed legacy asset mapping is immutable';
    END IF;

    IF NEW.status = 'approved' AND NOT EXISTS (
        SELECT 1 FROM assets WHERE id = NEW.asset_id AND status = 'active'
    ) THEN
        RAISE EXCEPTION 'legacy asset mapping requires an active asset';
    END IF;

    NEW.updated_at := NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_legacy_asset_mappings_guard ON legacy_asset_mappings;
CREATE TRIGGER trg_legacy_asset_mappings_guard
    BEFORE INSERT OR UPDATE OR DELETE ON legacy_asset_mappings
    FOR EACH ROW EXECUTE FUNCTION guard_legacy_asset_mapping_mutation();

DROP TRIGGER IF EXISTS trg_legacy_asset_mappings_no_truncate ON legacy_asset_mappings;
CREATE TRIGGER trg_legacy_asset_mappings_no_truncate
    BEFORE TRUNCATE ON legacy_asset_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

CREATE TABLE IF NOT EXISTS account_asset_mappings (
    account_id UUID PRIMARY KEY REFERENCES accounts(id) ON DELETE RESTRICT,
    asset_id   UUID NOT NULL REFERENCES assets(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS entry_asset_mappings (
    entry_id      BIGINT PRIMARY KEY REFERENCES entries(id) ON DELETE RESTRICT,
    asset_id      UUID NOT NULL REFERENCES assets(id) ON DELETE RESTRICT,
    balance_group TEXT NOT NULL,
    clearing_group TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_entry_asset_balance_group CHECK (length(btrim(balance_group)) > 0),
    CONSTRAINT chk_entry_asset_clearing_group
        CHECK (clearing_group IS NULL OR length(btrim(clearing_group)) > 0)
);

CREATE INDEX IF NOT EXISTS idx_account_asset_mappings_asset
    ON account_asset_mappings (asset_id, account_id);
CREATE INDEX IF NOT EXISTS idx_entry_asset_mappings_asset
    ON entry_asset_mappings (asset_id, entry_id);

CREATE OR REPLACE FUNCTION enforce_account_asset_mapping_active() RETURNS trigger AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM assets WHERE id = NEW.asset_id AND status = 'active'
    ) THEN
        RAISE EXCEPTION 'asset % is not active', NEW.asset_id;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM accounts a
        JOIN legacy_asset_mappings lam
          ON lam.legacy_currency = upper(btrim(a.currency::text))
         AND lam.asset_id = NEW.asset_id
         AND lam.status = 'approved'
        WHERE a.id = NEW.account_id
    ) THEN
        RAISE EXCEPTION 'account asset mapping requires an approved legacy mapping';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION enforce_entry_asset_mapping_active() RETURNS trigger AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM assets WHERE id = NEW.asset_id AND status = 'active'
    ) THEN
        RAISE EXCEPTION 'asset % is not active', NEW.asset_id;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM entries e
        JOIN accounts a ON a.id = e.account_id
        JOIN legacy_asset_mappings lam
          ON lam.legacy_currency = upper(btrim(a.currency::text))
         AND lam.asset_id = NEW.asset_id
         AND lam.status = 'approved'
        WHERE e.id = NEW.entry_id
    ) THEN
        RAISE EXCEPTION 'entry asset mapping requires an approved legacy mapping';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_account_asset_mappings_active ON account_asset_mappings;
CREATE TRIGGER trg_account_asset_mappings_active
    BEFORE INSERT OR UPDATE ON account_asset_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_account_asset_mapping_active();

DROP TRIGGER IF EXISTS trg_account_asset_mappings_immutable ON account_asset_mappings;
CREATE TRIGGER trg_account_asset_mappings_immutable
    BEFORE UPDATE OR DELETE ON account_asset_mappings
    FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_account_asset_mappings_no_truncate ON account_asset_mappings;
CREATE TRIGGER trg_account_asset_mappings_no_truncate
    BEFORE TRUNCATE ON account_asset_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_entry_asset_mappings_active ON entry_asset_mappings;
CREATE TRIGGER trg_entry_asset_mappings_active
    BEFORE INSERT OR UPDATE ON entry_asset_mappings
    FOR EACH ROW EXECUTE FUNCTION enforce_entry_asset_mapping_active();

DROP TRIGGER IF EXISTS trg_entry_asset_mappings_immutable ON entry_asset_mappings;
CREATE TRIGGER trg_entry_asset_mappings_immutable
    BEFORE UPDATE OR DELETE ON entry_asset_mappings
    FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();

DROP TRIGGER IF EXISTS trg_entry_asset_mappings_no_truncate ON entry_asset_mappings;
CREATE TRIGGER trg_entry_asset_mappings_no_truncate
    BEFORE TRUNCATE ON entry_asset_mappings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();
