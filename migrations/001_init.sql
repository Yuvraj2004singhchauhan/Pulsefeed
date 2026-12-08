-- 001_init.sql — Phase 00 schema: users, follows, posts.

CREATE TABLE IF NOT EXISTS users (
    id              TEXT PRIMARY KEY,                 -- ULID
    handle          TEXT UNIQUE NOT NULL,
    display_name    TEXT NOT NULL,
    password_hash   TEXT,
    follower_count  INT DEFAULT 0,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS follows (
    follower_id  TEXT,
    followee_id  TEXT,
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (follower_id, followee_id)
);

-- Covering index: reads the follower list of a followee without a heap fetch.
CREATE INDEX IF NOT EXISTS idx_follows_by_followee
    ON follows (followee_id, follower_id);

CREATE TABLE IF NOT EXISTS posts (
    id          TEXT PRIMARY KEY,                     -- ULID
    author_id   TEXT NOT NULL REFERENCES users(id),
    body        TEXT NOT NULL,
    deleted_at  TIMESTAMPTZ,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_posts_by_author
    ON posts (author_id, created_at DESC);
