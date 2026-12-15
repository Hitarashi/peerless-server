CREATE TABLE artists
(
    apple_id    TEXT PRIMARY KEY,
    name        TEXT,
    last_run_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_artists_last_run_at ON artists (last_run_at);

CREATE TABLE scheduler_state
(
    id                 SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_run_at        TIMESTAMPTZ,
    last_status        VARCHAR(32) NOT NULL DEFAULT 'idle',
    last_artists_count INTEGER     NOT NULL DEFAULT 0,
    last_albums_count  INTEGER     NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO scheduler_state (id)
VALUES (1);
