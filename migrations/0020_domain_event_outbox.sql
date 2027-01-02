CREATE TABLE IF NOT EXISTS domain_events (
    event_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_type     TEXT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id   UUID NOT NULL,
    payload        JSONB NOT NULL,
    status         TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent')),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at        TIMESTAMPTZ,
    CONSTRAINT chk_domain_event_sent_state CHECK (
        (status = 'pending' AND sent_at IS NULL)
        OR (status = 'sent' AND sent_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_domain_events_pending
    ON domain_events (status, created_at, event_id);

CREATE INDEX IF NOT EXISTS idx_domain_events_aggregate
    ON domain_events (aggregate_type, aggregate_id, created_at, event_id);

CREATE OR REPLACE FUNCTION emit_account_created_event()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO domain_events (event_type, aggregate_type, aggregate_id, payload)
    VALUES (
        'account.created',
        'account',
        NEW.id,
        jsonb_build_object(
            'account_id', NEW.id,
            'code', NEW.code,
            'currency', NEW.currency,
            'balance', NEW.balance,
            'held_balance', NEW.held_balance,
            'status', NEW.status,
            'allow_negative', NEW.allow_negative,
            'version', NEW.version,
            'created_at', NEW.created_at
        )
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION emit_transaction_posted_event()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO domain_events (event_type, aggregate_type, aggregate_id, payload)
    VALUES (
        'transaction.posted',
        'transaction',
        NEW.id,
        jsonb_build_object(
            'transaction_id', NEW.id,
            'idempotency_key', NEW.idempotency_key,
            'description', NEW.description,
            'metadata', NEW.metadata,
            'fx_provenance_verified', NEW.fx_provenance_verified,
            'created_at', NEW.created_at
        )
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION emit_hold_created_event()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO domain_events (event_type, aggregate_type, aggregate_id, payload)
    VALUES (
        'hold.created',
        'hold',
        NEW.id,
        jsonb_build_object(
            'hold_id', NEW.id,
            'account_id', NEW.account_id,
            'idempotency_key', NEW.idempotency_key,
            'amount', NEW.amount,
            'status', NEW.status,
            'created_at', NEW.created_at
        )
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION emit_hold_released_event()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO domain_events (event_type, aggregate_type, aggregate_id, payload)
    VALUES (
        'hold.released',
        'hold',
        NEW.id,
        jsonb_build_object(
            'hold_id', NEW.id,
            'account_id', NEW.account_id,
            'amount', NEW.amount,
            'status', NEW.status,
            'released_at', NEW.released_at
        )
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION emit_account_status_changed_event()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO domain_events (event_type, aggregate_type, aggregate_id, payload)
    VALUES (
        'account.status_changed',
        'account',
        NEW.id,
        jsonb_build_object(
            'account_id', NEW.id,
            'code', NEW.code,
            'old_status', OLD.status,
            'new_status', NEW.status,
            'balance', NEW.balance,
            'held_balance', NEW.held_balance,
            'version', NEW.version
        )
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_accounts_domain_event_created ON accounts;
CREATE TRIGGER trg_accounts_domain_event_created
    AFTER INSERT ON accounts
    FOR EACH ROW EXECUTE FUNCTION emit_account_created_event();

DROP TRIGGER IF EXISTS trg_accounts_domain_event_status ON accounts;
CREATE TRIGGER trg_accounts_domain_event_status
    AFTER UPDATE OF status ON accounts
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION emit_account_status_changed_event();

DROP TRIGGER IF EXISTS trg_transactions_domain_event_posted ON transactions;
CREATE TRIGGER trg_transactions_domain_event_posted
    AFTER INSERT ON transactions
    FOR EACH ROW EXECUTE FUNCTION emit_transaction_posted_event();

DROP TRIGGER IF EXISTS trg_fund_holds_domain_event_created ON fund_holds;
CREATE TRIGGER trg_fund_holds_domain_event_created
    AFTER INSERT ON fund_holds
    FOR EACH ROW EXECUTE FUNCTION emit_hold_created_event();

DROP TRIGGER IF EXISTS trg_fund_holds_domain_event_released ON fund_holds;
CREATE TRIGGER trg_fund_holds_domain_event_released
    AFTER UPDATE OF status ON fund_holds
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'released')
    EXECUTE FUNCTION emit_hold_released_event();

CREATE OR REPLACE FUNCTION guard_domain_event_mutation()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'domain events are append-only';
    END IF;
    IF NEW.event_id IS DISTINCT FROM OLD.event_id
        OR NEW.event_type IS DISTINCT FROM OLD.event_type
        OR NEW.aggregate_type IS DISTINCT FROM OLD.aggregate_type
        OR NEW.aggregate_id IS DISTINCT FROM OLD.aggregate_id
        OR NEW.payload IS DISTINCT FROM OLD.payload
        OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'domain event identity and payload are immutable';
    END IF;
    IF OLD.status = 'sent'
        AND (NEW.status IS DISTINCT FROM OLD.status OR NEW.sent_at IS DISTINCT FROM OLD.sent_at) THEN
        RAISE EXCEPTION 'sent domain events are immutable';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_domain_events_immutable ON domain_events;
CREATE TRIGGER trg_domain_events_immutable
    BEFORE UPDATE OR DELETE ON domain_events
    FOR EACH ROW EXECUTE FUNCTION guard_domain_event_mutation();
