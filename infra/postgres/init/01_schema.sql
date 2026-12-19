-- Source table for both real (YouTube) and synthetic comments.
-- Debezium reads this table via logical replication (wal_level=logical set in compose).

CREATE TABLE IF NOT EXISTS comments (
    comment_id      TEXT PRIMARY KEY,          -- YouTube comment ID or synthetic UUID
    parent_id       TEXT,                       -- NULL for top-level comment, set for replies
    video_id        TEXT NOT NULL,
    operator        TEXT NOT NULL,              -- maroc_telecom | inwi | orange | unknown
    author_hash     TEXT,                       -- salted SHA-256; NEVER store raw author/id
    content         TEXT NOT NULL,              -- raw text as collected (PII scrubbed in Silver)
    published_at    TIMESTAMPTZ NOT NULL,       -- original publish time
    collected_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    script          TEXT,                       -- deterministic: arabic | latin | mixed | none
    source          TEXT NOT NULL DEFAULT 'youtube',  -- youtube | synthetic
    is_synthetic    BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id        TEXT                        -- collector run id / generator batch
);

CREATE INDEX IF NOT EXISTS idx_comments_operator      ON comments (operator);
CREATE INDEX IF NOT EXISTS idx_comments_published_at  ON comments (published_at);
CREATE INDEX IF NOT EXISTS idx_comments_is_synthetic  ON comments (is_synthetic);
CREATE INDEX IF NOT EXISTS idx_comments_video_id      ON comments (video_id);

-- REPLICA IDENTITY FULL: Debezium receives full before/after images for UPDATE/DELETE.
ALTER TABLE comments REPLICA IDENTITY FULL;

-- Publication for Debezium (pgoutput). Safe if re-run.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        CREATE PUBLICATION dbz_publication FOR TABLE comments;
    END IF;
END$$;

COMMENT ON COLUMN comments.author_hash IS 'Salted SHA-256 of platform author id. Raw identifiers must never be stored.';
COMMENT ON COLUMN comments.is_synthetic IS 'True for generator rows. MUST be excluded from ML evaluation.';
COMMENT ON COLUMN comments.script IS 'Deterministic script detection from content: arabic|latin|mixed|none. Not a language label.';
