CREATE TABLE IF NOT EXISTS bot_config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    is_secret INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS music_settings (
    guild_id TEXT PRIMARY KEY,
    channel_id TEXT,
    dj_role_id TEXT,
    queue_mode TEXT NOT NULL DEFAULT 'fair' CHECK (queue_mode IN ('linear', 'fair')),
    repeat_mode TEXT NOT NULL DEFAULT 'off' CHECK (repeat_mode IN ('off', 'track', 'queue')),
    volume INTEGER NOT NULL DEFAULT 80 CHECK (volume BETWEEN 0 AND 200),
    max_queue_size INTEGER NOT NULL DEFAULT 250 CHECK (max_queue_size BETWEEN 10 AND 1000),
    max_track_secs INTEGER NOT NULL DEFAULT 1800 CHECK (max_track_secs BETWEEN 60 AND 14400),
    vote_skip_ratio INTEGER NOT NULL DEFAULT 50 CHECK (vote_skip_ratio BETWEEN 1 AND 100),
    auto_playlist_id TEXT,
    auto_playlist_shuffle INTEGER NOT NULL DEFAULT 1,
    auto_playlist_auto_skip INTEGER NOT NULL DEFAULT 1,
    current_track_id TEXT,
    is_playing INTEGER NOT NULL DEFAULT 0,
    position_ms INTEGER NOT NULL DEFAULT 0,
    started_at_ms INTEGER,
    vote_skips_json TEXT NOT NULL DEFAULT '[]',
    history_json TEXT NOT NULL DEFAULT '[]',
    updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS music_queue (
    id TEXT PRIMARY KEY,
    guild_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    title TEXT NOT NULL,
    artist TEXT NOT NULL DEFAULT '',
    duration_ms INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT 'youtube',
    source_url TEXT NOT NULL,
    resolved_url TEXT,
    resolved_query TEXT NOT NULL DEFAULT '',
    thumbnail_url TEXT,
    requested_by TEXT NOT NULL DEFAULT '',
    requested_by_name TEXT NOT NULL DEFAULT '',
    is_auto INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'resolving', 'ready', 'playing', 'error')),
    error_message TEXT,
    cached_file TEXT,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_music_queue_guild_pos ON music_queue(guild_id, position ASC, created_at ASC);

CREATE TABLE IF NOT EXISTS music_playlists (
    id TEXT PRIMARY KEY,
    guild_id TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    source_url TEXT,
    cover_url TEXT,
    created_by TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_music_playlists_guild ON music_playlists(guild_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS music_playlist_items (
    id TEXT PRIMARY KEY,
    playlist_id TEXT NOT NULL REFERENCES music_playlists(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    title TEXT NOT NULL,
    artist TEXT NOT NULL DEFAULT '',
    duration_ms INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT 'youtube',
    source_url TEXT NOT NULL,
    resolved_query TEXT NOT NULL DEFAULT '',
    thumbnail_url TEXT,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_music_pl_items_pl ON music_playlist_items(playlist_id, position ASC);
