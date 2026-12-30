CREATE TABLE command_sequence (
    singleton  INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    last_value BIGINT NOT NULL
);

CREATE TABLE consumer_state (
    singleton    INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    next_sequence BIGINT NOT NULL CHECK (next_sequence > 0)
);

CREATE TABLE relay_leadership (
    singleton    INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    owner_id     UUID,
    fence_token  BIGINT NOT NULL DEFAULT 0,
    expires_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE command_publish_attempts (
    command_id   UUID PRIMARY KEY,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error   TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE command_outbox ADD COLUMN sequence BIGINT;
ALTER TABLE command_outbox ADD COLUMN resolution_status TEXT;
ALTER TABLE command_outbox ADD COLUMN resolution_error TEXT;
ALTER TABLE command_outbox ADD COLUMN resolution_updated_at TIMESTAMPTZ;

ALTER TABLE command_outbox
    ADD CONSTRAINT chk_command_outbox_resolution_status
    CHECK (resolution_status IS NULL OR resolution_status IN ('pending', 'replay_requested', 'succeeded', 'failed_permanent'));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM command_receipts WHERE status = 'processing') THEN
        RAISE EXCEPTION 'cannot migrate command sequencing with processing command receipts';
    END IF;
END $$;

WITH numbered AS (
    SELECT command_id,
           ROW_NUMBER() OVER (ORDER BY created_at, command_id) AS new_sequence
    FROM command_outbox
)
UPDATE command_outbox AS outbox
SET sequence = numbered.new_sequence
FROM numbered
WHERE outbox.command_id = numbered.command_id;

UPDATE command_outbox AS outbox
SET resolution_status = CASE receipts.status
                            WHEN 'succeeded' THEN 'succeeded'
                            WHEN 'failed_permanent' THEN 'failed_permanent'
                        END,
    resolution_error = receipts.error,
    resolution_updated_at = COALESCE(receipts.updated_at, outbox.created_at)
FROM command_receipts AS receipts
WHERE receipts.command_id = outbox.command_id
  AND receipts.status IN ('succeeded', 'failed_permanent');

UPDATE command_outbox
SET status = 'pending',
    sent_at = NULL
WHERE resolution_status IS NULL;

ALTER TABLE command_outbox ALTER COLUMN sequence SET NOT NULL;

CREATE UNIQUE INDEX idx_command_outbox_sequence
    ON command_outbox (sequence);

CREATE INDEX idx_command_outbox_pending_sequence
    ON command_outbox (status, sequence)
    WHERE status = 'pending' AND resolution_status IS NULL;

INSERT INTO command_sequence (singleton, last_value)
SELECT 1, COALESCE(MAX(sequence), 0)
FROM command_outbox;

INSERT INTO consumer_state (singleton, next_sequence)
SELECT 1,
       COALESCE(
           (SELECT sequence
            FROM command_outbox
            WHERE resolution_status IS NULL
            ORDER BY sequence
            LIMIT 1),
           (SELECT MAX(sequence) + 1 FROM command_outbox),
           1
       );

INSERT INTO relay_leadership (singleton)
VALUES (1);
