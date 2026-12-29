CREATE TABLE IF NOT EXISTS writer_leadership (
    singleton    INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    owner_id     UUID,
    fence_token  BIGINT NOT NULL DEFAULT 0,
    expires_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO writer_leadership (singleton)
VALUES (1)
ON CONFLICT (singleton) DO NOTHING;
