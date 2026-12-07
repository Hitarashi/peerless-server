CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    telegram_id BIGINT UNIQUE,
    username TEXT,
    name TEXT,
    role VARCHAR(16) NOT NULL DEFAULT 'user',
    active BOOLEAN NOT NULL DEFAULT TRUE,
    added_by_tg_id BIGINT,
    created_at TIMESTAMPTZ DEFAULT now() NOT NULL
);
CREATE INDEX idx_users_username ON users (username);
CREATE INDEX idx_users_role_active ON users (role, active);

CREATE TABLE tracks (
    id SERIAL PRIMARY KEY,
    track_id TEXT NOT NULL,
    codec VARCHAR(16) NOT NULL DEFAULT 'alac',
    message_id INTEGER NOT NULL,
    file_id TEXT NOT NULL,
    file_unique_id TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now() NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now() NOT NULL,
    CONSTRAINT tracks_codec_check CHECK (codec IN ('alac', 'ec-3', 'aac')),
    CONSTRAINT tracks_track_id_codec_unique UNIQUE (track_id, codec)
);
CREATE INDEX tracks_codec_idx ON tracks (codec);
CREATE UNIQUE INDEX tracks_file_unique_id_idx ON tracks (file_unique_id);

CREATE TABLE settings (
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    data JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ DEFAULT now() NOT NULL
);
INSERT INTO settings (id, data) VALUES (1, '{}'::jsonb);

CREATE TABLE albums (
    id SERIAL PRIMARY KEY,
    album_id TEXT NOT NULL,
    codec VARCHAR(16) NOT NULL DEFAULT 'alac',
    part_index INTEGER NOT NULL,
    total_parts INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    file_id TEXT NOT NULL,
    file_unique_id TEXT NOT NULL,
    file_size BIGINT NOT NULL,
    generation_hash VARCHAR NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_albums_album_codec_part UNIQUE (album_id, codec, part_index),
    CONSTRAINT albums_codec_check CHECK (codec IN ('alac', 'ec-3', 'aac')),
    CONSTRAINT ck_albums_part_index_positive CHECK (part_index > 0),
    CONSTRAINT ck_albums_total_parts_positive CHECK (total_parts > 0),
    CONSTRAINT ck_albums_part_index_within_total CHECK (part_index <= total_parts),
    CONSTRAINT ck_albums_message_id_positive CHECK (message_id > 0),
    CONSTRAINT ck_albums_file_size_positive CHECK (file_size > 0)
);
CREATE INDEX idx_albums_album ON albums (album_id);
CREATE INDEX idx_albums_codec ON albums (codec);
CREATE UNIQUE INDEX idx_albums_file_unique_id ON albums (file_unique_id);

CREATE TABLE tg_worker_sessions (
    bot_token_hash VARCHAR(64) PRIMARY KEY,
    session_data TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE channels (
    id SERIAL PRIMARY KEY,
    chat_id BIGINT UNIQUE NOT NULL,
    purpose VARCHAR(32) NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_channels_purpose_enabled ON channels (purpose, enabled);

CREATE TABLE pending_invites (
    id SERIAL PRIMARY KEY,
    user_tg_id BIGINT NOT NULL,
    chat_id BIGINT NOT NULL,
    purpose VARCHAR(32) NOT NULL,
    invite_link TEXT UNIQUE NOT NULL,
    prompt_msg_id INTEGER,
    command_msg_id INTEGER,
    status VARCHAR(16) NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_pending_user_status ON pending_invites (user_tg_id, status);
CREATE INDEX idx_pending_prompt_msg ON pending_invites (user_tg_id, prompt_msg_id);
