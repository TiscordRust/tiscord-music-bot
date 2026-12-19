//! Complete standalone Music Bot Engine (SQLite queue/playlists/settings, FairQueue,
//! Spotify API + embed fallback, artist radio, background lookahead prefetching, LRU cache,
//! proxy, multi-cookie failover pool, and optional yt-dlp + bgutil PO-Token sidecar).

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use tokio::sync::{Mutex, RwLock, mpsc};
use url::Url;

use crate::{
    config::BotConfig,
    error::{ApiError, ApiResult},
    media_resolver::{
        ArtistProfile, CookieEntry, CookieEntryView, CookieStats, NativeResolver, ProxyInfo,
        ResolvedStream, build_outbound_client, extract_youtube_video_id, interleave_artist_tracks,
        normalize_cookie_input, parse_cookie_pool, serialize_cookie_pool, validate_proxy_url,
    },
    new_id, now,
};

const MAX_PLAYLIST_IMPORT: usize = 100;
const MAX_SEARCH_RESULTS: usize = 10;
const DEFAULT_CACHE_LIMIT_MB: u64 = 1024;
const MUSIC_UA: &str = "Mozilla/5.0 (compatible; TiscordMusicBot/0.1)";

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrackDraft {
    pub title: String,
    pub artist: String,
    pub duration_ms: i64,
    pub source: String,
    pub source_url: String,
    pub resolved_query: String,
    #[serde(default)]
    pub thumbnail_url: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct EngineStatus {
    pub engine: String,
    pub native_rust: bool,
    pub youtube_innertube: bool,
    pub youtube_cookie_configured: bool,
    pub youtube_sidecar_configured: bool,
    pub soundcloud_v2: bool,
    pub spotify_api_configured: bool,
    pub invidious_fallbacks: usize,
    pub piped_fallbacks: usize,
    pub proxy_configured: bool,
    pub cache_dir: String,
    pub cache_limit_mb: u64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CacheStats {
    pub file_count: usize,
    pub total_bytes: u64,
    pub limit_bytes: u64,
    pub cache_dir: String,
}

#[derive(Clone, Debug, sqlx::FromRow, Serialize)]
pub struct MusicSettings {
    pub guild_id: String,
    pub channel_id: Option<String>,
    pub dj_role_id: Option<String>,
    pub queue_mode: String,
    pub repeat_mode: String,
    pub volume: i64,
    pub max_queue_size: i64,
    pub max_track_secs: i64,
    pub vote_skip_ratio: i64,
    pub auto_playlist_id: Option<String>,
    pub auto_playlist_shuffle: i64,
    pub auto_playlist_auto_skip: i64,
    pub current_track_id: Option<String>,
    pub is_playing: i64,
    pub position_ms: i64,
    pub started_at_ms: Option<i64>,
    pub vote_skips_json: String,
    pub history_json: String,
    pub updated_at: i64,
}

#[derive(Clone, Debug, sqlx::FromRow, Serialize)]
pub struct QueueTrack {
    pub id: String,
    pub guild_id: String,
    pub position: i64,
    pub title: String,
    pub artist: String,
    pub duration_ms: i64,
    pub source: String,
    pub source_url: String,
    pub resolved_url: Option<String>,
    pub resolved_query: String,
    pub thumbnail_url: Option<String>,
    pub requested_by: String,
    pub requested_by_name: String,
    pub is_auto: i64,
    pub status: String,
    pub error_message: Option<String>,
    #[serde(skip_serializing)]
    pub cached_file: Option<String>,
    pub created_at: i64,
}

#[derive(Clone, Debug, sqlx::FromRow, Serialize)]
pub struct MusicPlaylist {
    pub id: String,
    pub guild_id: String,
    pub name: String,
    pub description: String,
    pub source_url: Option<String>,
    pub cover_url: Option<String>,
    pub created_by: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, sqlx::FromRow, Serialize)]
pub struct MusicPlaylistItem {
    pub id: String,
    pub playlist_id: String,
    pub position: i64,
    pub title: String,
    pub artist: String,
    pub duration_ms: i64,
    pub source: String,
    pub source_url: String,
    pub resolved_query: String,
    pub thumbnail_url: Option<String>,
    pub created_at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MusicRole {
    Admin,
    Dj,
    Member,
}

impl MusicRole {
    pub fn parse(s: &str) -> Self {
        match s {
            "admin" => Self::Admin,
            "dj" => Self::Dj,
            _ => Self::Member,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Dj => "dj",
            Self::Member => "member",
        }
    }
    pub fn is_dj(self) -> bool {
        matches!(self, Self::Admin | Self::Dj)
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct ActorInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub listeners: usize,
}

#[derive(Clone)]
struct RuntimeCfg {
    cache_limit_bytes: u64,
    spotify_client_id: Option<String>,
    spotify_client_secret: Option<String>,
    proxy_url: Option<String>,
}

type PushSender = mpsc::UnboundedSender<(String, Value)>;

#[derive(Clone)]
pub struct BotEngine {
    pub db: SqlitePool,
    pub resolver: NativeResolver,
    pub cache_dir: PathBuf,
    runtime: Arc<std::sync::RwLock<RuntimeCfg>>,
    http: Arc<std::sync::RwLock<Client>>,
    spotify_token: Arc<Mutex<Option<(String, i64)>>>,
    inflight_downloads: Arc<Mutex<HashSet<String>>>,
    prefetch_workers: Arc<Mutex<HashSet<String>>>,
    /// Channel sending `(guild_id, state_json)` to the outbound Tiscord WS bridge.
    push_tx: Arc<RwLock<Option<PushSender>>>,
}

pub const SECRET_KEYS: &[&str] = &[
    "YOUTUBE_COOKIE",
    "MUSIC_PROXY",
    "SPOTIFY_CLIENT_SECRET",
    "YTDLP_SIDECAR_TOKEN",
];

impl BotEngine {
    pub async fn new(db: SqlitePool, cfg: &BotConfig) -> ApiResult<Self> {
        let cache_dir = PathBuf::from(&cfg.cache_dir);
        tokio::fs::create_dir_all(&cache_dir)
            .await
            .map_err(|e| ApiError::Internal(format!("create cache dir: {e}")))?;
        let resolver = NativeResolver::from_env();
        let http = build_outbound_client(15, MUSIC_UA, None)?;
        let engine = Self {
            db,
            resolver,
            cache_dir,
            runtime: Arc::new(std::sync::RwLock::new(RuntimeCfg {
                cache_limit_bytes: cfg.cache_limit_mb.clamp(64, 51_200) * 1024 * 1024,
                spotify_client_id: None,
                spotify_client_secret: None,
                proxy_url: None,
            })),
            http: Arc::new(std::sync::RwLock::new(http)),
            spotify_token: Arc::new(Mutex::new(None)),
            inflight_downloads: Arc::new(Mutex::new(HashSet::new())),
            prefetch_workers: Arc::new(Mutex::new(HashSet::new())),
            push_tx: Arc::new(RwLock::new(None)),
        };
        engine.reload_config().await?;
        Ok(engine)
    }

    pub async fn set_push_sender(&self, tx: mpsc::UnboundedSender<(String, Value)>) {
        *self.push_tx.write().await = Some(tx);
    }

    fn client(&self) -> Client {
        self.http.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub async fn get_config_value(&self, key: &str, env_fallback: &[&str]) -> Option<String> {
        let db_val: Option<String> =
            sqlx::query_scalar("SELECT value FROM bot_config WHERE key = ?")
                .bind(key)
                .fetch_optional(&self.db)
                .await
                .ok()
                .flatten();
        if let Some(v) = db_val
            && !v.trim().is_empty()
        {
            return Some(v);
        }
        for env_key in env_fallback {
            if let Ok(v) = std::env::var(env_key)
                && !v.trim().is_empty()
            {
                return Some(v);
            }
        }
        None
    }

    pub async fn set_config_value(&self, key: &str, value: &str) -> ApiResult<()> {
        let is_secret = i64::from(SECRET_KEYS.contains(&key));
        sqlx::query(
            "INSERT INTO bot_config (key, value, is_secret, updated_at)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, is_secret = excluded.is_secret, updated_at = excluded.updated_at",
        )
        .bind(key)
        .bind(value)
        .bind(is_secret)
        .bind(now())
        .execute(&self.db)
        .await?;
        self.reload_config().await
    }

    pub async fn delete_config_value(&self, key: &str) -> ApiResult<()> {
        sqlx::query("DELETE FROM bot_config WHERE key = ?")
            .bind(key)
            .execute(&self.db)
            .await?;
        self.reload_config().await
    }

    pub async fn reload_config(&self) -> ApiResult<()> {
        let yt_cookie = self
            .get_config_value(
                "YOUTUBE_COOKIE",
                &["YOUTUBE_COOKIE", "TISCORD_YOUTUBE_COOKIE"],
            )
            .await;
        let proxy_raw = self
            .get_config_value("MUSIC_PROXY", &["MUSIC_PROXY", "TISCORD_MUSIC_PROXY"])
            .await;
        let sc_id = self
            .get_config_value("SOUNDCLOUD_CLIENT_ID", &["SOUNDCLOUD_CLIENT_ID"])
            .await;
        let sp_id = self
            .get_config_value("SPOTIFY_CLIENT_ID", &["SPOTIFY_CLIENT_ID"])
            .await;
        let sp_sec = self
            .get_config_value("SPOTIFY_CLIENT_SECRET", &["SPOTIFY_CLIENT_SECRET"])
            .await;
        let inv = self
            .get_config_value(
                "INVIDIOUS_INSTANCES",
                &["INVIDIOUS_INSTANCES", "TISCORD_INVIDIOUS_INSTANCES"],
            )
            .await
            .map(|v| split_urls(&v))
            .unwrap_or_default();
        let piped = self
            .get_config_value(
                "PIPED_INSTANCES",
                &["PIPED_INSTANCES", "TISCORD_PIPED_INSTANCES"],
            )
            .await
            .map(|v| split_urls(&v))
            .unwrap_or_default();
        let sidecar_url = self
            .get_config_value(
                "YTDLP_SIDECAR_URL",
                &["YTDLP_SIDECAR_URL", "TISCORD_YTDLP_SIDECAR_URL"],
            )
            .await;
        let sidecar_tok = self
            .get_config_value(
                "YTDLP_SIDECAR_TOKEN",
                &["YTDLP_SIDECAR_TOKEN", "TISCORD_YTDLP_SIDECAR_TOKEN"],
            )
            .await;
        let cache_mb = self
            .get_config_value(
                "MUSIC_BOT_CACHE_LIMIT_MB",
                &["MUSIC_BOT_CACHE_LIMIT_MB", "TISCORD_MUSIC_CACHE_LIMIT_MB"],
            )
            .await
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_CACHE_LIMIT_MB)
            .clamp(64, 51_200);

        let norm_proxy = proxy_raw
            .and_then(|s| validate_proxy_url(&s).ok())
            .filter(|s| !s.is_empty());

        self.resolver
            .apply_config(sc_id, yt_cookie, norm_proxy.clone(), inv, piped);
        self.resolver.apply_sidecar_config(sidecar_url, sidecar_tok);

        let (creds_changed, proxy_changed) = {
            let mut rt = self.runtime.write().unwrap_or_else(|e| e.into_inner());
            let new_cid = sp_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let new_sec = sp_sec
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let cc = rt.spotify_client_id != new_cid || rt.spotify_client_secret != new_sec;
            let pc = rt.proxy_url != norm_proxy;
            rt.spotify_client_id = new_cid;
            rt.spotify_client_secret = new_sec;
            rt.proxy_url = norm_proxy.clone();
            rt.cache_limit_bytes = cache_mb * 1024 * 1024;
            (cc, pc)
        };
        if proxy_changed
            && let Ok(new_client) = build_outbound_client(15, MUSIC_UA, norm_proxy.as_deref())
        {
            *self.http.write().unwrap_or_else(|e| e.into_inner()) = new_client;
        }
        if creds_changed {
            *self.spotify_token.lock().await = None;
        }
        Ok(())
    }

    pub async fn status(&self) -> EngineStatus {
        let rt = self
            .runtime
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let (inv, piped) = self.resolver.fallback_lists();
        EngineStatus {
            engine: "tiscord-music-bot/0.1.0".to_string(),
            native_rust: true,
            youtube_innertube: true,
            youtube_cookie_configured: self.resolver.has_yt_cookie(),
            youtube_sidecar_configured: self.resolver.sidecar_info()["configured"]
                .as_bool()
                .unwrap_or(false),
            soundcloud_v2: true,
            spotify_api_configured: rt.spotify_client_id.is_some()
                && rt.spotify_client_secret.is_some(),
            invidious_fallbacks: inv.len(),
            piped_fallbacks: piped.len(),
            proxy_configured: rt.proxy_url.is_some(),
            cache_dir: self.cache_dir.display().to_string(),
            cache_limit_mb: rt.cache_limit_bytes / (1024 * 1024),
        }
    }

    pub async fn cache_stats(&self) -> CacheStats {
        let limit_bytes = self
            .runtime
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .cache_limit_bytes;
        let mut count = 0usize;
        let mut total = 0u64;
        if let Ok(mut rd) = tokio::fs::read_dir(&self.cache_dir).await {
            while let Ok(Some(entry)) = rd.next_entry().await {
                if let Ok(meta) = entry.metadata().await
                    && meta.is_file()
                {
                    count += 1;
                    total += meta.len();
                }
            }
        }
        CacheStats {
            file_count: count,
            total_bytes: total,
            limit_bytes,
            cache_dir: self.cache_dir.display().to_string(),
        }
    }

    pub async fn clear_cache(&self) -> (usize, u64) {
        let mut removed = 0usize;
        let mut freed = 0u64;
        if let Ok(mut rd) = tokio::fs::read_dir(&self.cache_dir).await {
            while let Ok(Some(entry)) = rd.next_entry().await {
                if let Ok(meta) = entry.metadata().await
                    && meta.is_file()
                    && tokio::fs::remove_file(entry.path()).await.is_ok()
                {
                    removed += 1;
                    freed += meta.len();
                }
            }
        }
        let _ = sqlx::query("UPDATE music_queue SET cached_file = NULL WHERE status = 'ready'")
            .execute(&self.db)
            .await;
        (removed, freed)
    }

    pub fn cookie_stats(&self) -> CookieStats {
        self.resolver.cookie_stats()
    }

    pub fn cookie_pool_views(&self) -> Vec<CookieEntryView> {
        self.resolver.cookie_pool_views()
    }

    pub fn reset_cookie_health(&self, id: &str) {
        self.resolver.reset_cookie_health(id);
    }

    pub fn proxy_info(&self) -> ProxyInfo {
        self.resolver.proxy_info()
    }

    pub fn sidecar_info(&self) -> Value {
        self.resolver.sidecar_info()
    }

    pub fn spotify_client_id(&self) -> Option<String> {
        self.runtime
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .spotify_client_id
            .clone()
    }

    pub fn has_spotify_secret(&self) -> bool {
        self.runtime
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .spotify_client_secret
            .is_some()
    }

    pub async fn load_cookie_pool(&self) -> Vec<CookieEntry> {
        let raw = self
            .get_config_value(
                "YOUTUBE_COOKIE",
                &["YOUTUBE_COOKIE", "TISCORD_YOUTUBE_COOKIE"],
            )
            .await
            .unwrap_or_default();
        parse_cookie_pool(&raw)
    }

    pub async fn save_cookie_pool(&self, pool: &[CookieEntry]) -> ApiResult<()> {
        if pool.is_empty() {
            self.delete_config_value("YOUTUBE_COOKIE").await
        } else {
            self.set_config_value("YOUTUBE_COOKIE", &serialize_cookie_pool(pool))
                .await
        }
    }

    pub async fn add_cookie(&self, label: &str, raw_cookie: &str) -> ApiResult<()> {
        let normalized = normalize_cookie_input(raw_cookie);
        if normalized.is_empty() {
            return Err(ApiError::BadRequest(
                "no valid YouTube/Google cookies found in input",
            ));
        }
        let mut pool = self.load_cookie_pool().await;
        if pool.len() >= 20 {
            return Err(ApiError::BadRequest("cookie pool limit reached (max 20)"));
        }
        let lbl = if label.trim().is_empty() {
            format!("Cookie {}", pool.len() + 1)
        } else {
            label.trim().chars().take(48).collect()
        };
        let id = format!("ck_{}", &new_id().replace('-', "")[..12]);
        pool.push(CookieEntry {
            id,
            label: lbl,
            value: normalized,
        });
        self.save_cookie_pool(&pool).await
    }

    pub async fn test_proxy(&self) -> Value {
        let info = self.proxy_info();
        let client = self.client();
        let targets = [
            ("YouTube Music", "https://music.youtube.com/robots.txt"),
            ("SoundCloud", "https://soundcloud.com/robots.txt"),
            (
                "Spotify",
                "https://open.spotify.com/oembed?url=https://open.spotify.com/track/4cOdK2wGLETKBW3PvgPWqT",
            ),
        ];
        let mut results = Vec::new();
        for (platform, url) in targets {
            let t0 = std::time::Instant::now();
            match client
                .get(url)
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                Ok(resp) => {
                    let code = resp.status().as_u16();
                    results.push(json!({
                        "platform": platform,
                        "ok": (200..400).contains(&code),
                        "status": code,
                        "elapsed_ms": t0.elapsed().as_millis() as u64,
                    }));
                }
                Err(e) => {
                    results.push(json!({
                        "platform": platform,
                        "ok": false,
                        "status": Value::Null,
                        "elapsed_ms": t0.elapsed().as_millis() as u64,
                        "error": e.to_string(),
                    }));
                }
            }
        }
        json!({
            "via_proxy": info.configured,
            "proxy": info,
            "results": results,
        })
    }

    pub async fn test_resolve(&self, input: &str, source: &str) -> Value {
        let t0 = std::time::Instant::now();
        let res = match classify_input(input, source) {
            ClassifiedInput::Spotify { kind, id } => self
                .fetch_spotify_tracks(&kind, &id)
                .await
                .map(|(_, trs)| ("spotify", trs)),
            ClassifiedInput::YouTubeMusicUrl(u) => self
                .resolver
                .extract_youtube_url(&u, "ytmusic")
                .await
                .map(|trs| ("ytmusic", trs)),
            ClassifiedInput::YouTubeUrl(u) => self
                .resolver
                .extract_youtube_url(&u, "youtube")
                .await
                .map(|trs| ("youtube", trs)),
            ClassifiedInput::SoundCloudUrl(u) => self
                .resolver
                .extract_soundcloud_url(&u)
                .await
                .map(|trs| ("soundcloud", trs)),
            ClassifiedInput::DirectUrl(u) => Ok((
                "url",
                vec![TrackDraft {
                    title: u.rsplit('/').next().unwrap_or("Direct Audio").to_string(),
                    artist: String::new(),
                    duration_ms: 0,
                    source: "url".into(),
                    source_url: u.clone(),
                    resolved_query: u,
                    thumbnail_url: None,
                }],
            )),
            ClassifiedInput::Search { query, source } => match source.as_str() {
                "soundcloud" => self
                    .resolver
                    .search_soundcloud(&query, 5)
                    .await
                    .map(|trs| ("soundcloud", trs)),
                "youtube" => self
                    .resolver
                    .search_youtube(&query, false, 5)
                    .await
                    .map(|trs| ("youtube", trs)),
                _ => self
                    .resolver
                    .search_youtube(&query, true, 5)
                    .await
                    .map(|trs| ("ytmusic", trs)),
            },
        };
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        match res {
            Ok((kind, tracks)) => json!({
                "ok": true,
                "kind": kind,
                "count": tracks.len(),
                "elapsed_ms": elapsed_ms,
                "sample": tracks.into_iter().take(5).collect::<Vec<_>>(),
            }),
            Err(e) => json!({
                "ok": false,
                "elapsed_ms": elapsed_ms,
                "error": e.message(),
            }),
        }
    }

    async fn evict_lru_cache(&self) {
        let limit = self
            .runtime
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .cache_limit_bytes;
        let mut files = Vec::new();
        let mut total = 0u64;
        if let Ok(mut rd) = tokio::fs::read_dir(&self.cache_dir).await {
            while let Ok(Some(entry)) = rd.next_entry().await {
                if let Ok(meta) = entry.metadata().await
                    && meta.is_file()
                {
                    let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    total += meta.len();
                    files.push((mtime, meta.len(), entry.path()));
                }
            }
        }
        if total <= limit {
            return;
        }
        files.sort_by_key(|(m, _, _)| *m);
        for (_, len, path) in files {
            if total <= limit {
                break;
            }
            if tokio::fs::remove_file(&path).await.is_ok() {
                total = total.saturating_sub(len);
            }
        }
    }

    async fn find_cached_file(&self, key: &str) -> Option<PathBuf> {
        if key.len() != 64 || !key.chars().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        for ext in ["opus", "webm", "m4a", "mp3", "ogg", "mp4"] {
            let p = self.cache_dir.join(format!("{key}.{ext}"));
            if let Ok(meta) = tokio::fs::metadata(&p).await
                && meta.is_file()
                && meta.len() > 0
            {
                return Some(p);
            }
        }
        None
    }

    pub async fn ensure_cached(
        &self,
        target: &str,
        expected_title: &str,
        expected_artist: &str,
        expected_duration_ms: i64,
    ) -> ApiResult<(PathBuf, Option<ResolvedStream>)> {
        tokio::fs::create_dir_all(&self.cache_dir)
            .await
            .map_err(|e| ApiError::Internal(format!("music cache dir error: {e}")))?;
        let key = NativeResolver::cache_key(target);
        if let Some(existing) = self.find_cached_file(&key).await {
            return Ok((existing, None));
        }

        {
            let mut inflight = self.inflight_downloads.lock().await;
            if inflight.contains(&key) {
                drop(inflight);
                for _ in 0..45 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if let Some(p) = self.find_cached_file(&key).await {
                        return Ok((p, None));
                    }
                    if !self.inflight_downloads.lock().await.contains(&key) {
                        break;
                    }
                }
                if let Some(p) = self.find_cached_file(&key).await {
                    return Ok((p, None));
                }
            } else {
                inflight.insert(key.clone());
            }
        }

        struct Guard {
            set: Arc<Mutex<HashSet<String>>>,
            key: String,
        }
        impl Drop for Guard {
            fn drop(&mut self) {
                let set = self.set.clone();
                let key = self.key.clone();
                tokio::spawn(async move {
                    set.lock().await.remove(&key);
                });
            }
        }
        let _guard = Guard {
            set: self.inflight_downloads.clone(),
            key: key.clone(),
        };

        // Prefer optional yt-dlp + bgutil sidecar when configured for YouTube URLs.
        if let Some(vid) = extract_youtube_video_id(target)
            && let Some(sidecar_res) = self
                .resolver
                .download_youtube_via_sidecar(&vid, &self.cache_dir, &key)
                .await
        {
            match sidecar_res {
                Ok((p, r)) => {
                    self.evict_lru_cache().await;
                    return Ok((p, Some(r)));
                }
                Err(e) => {
                    tracing::warn!(video_id = %vid, err = %e.message(), "yt-dlp sidecar failed, falling back to native resolver");
                }
            }
        }

        let resolved = self
            .resolver
            .resolve_target(
                target,
                expected_title,
                expected_artist,
                expected_duration_ms,
            )
            .await?;

        let save_key_for = |stream: &ResolvedStream| -> String {
            if stream.matched_source.as_deref() == Some("soundcloud")
                && !target.contains("soundcloud.com/")
            {
                let fallback_id = stream
                    .matched_title
                    .as_deref()
                    .unwrap_or(&stream.webpage_url);
                NativeResolver::cache_key(&format!(
                    "fallback:sc:{}:{}",
                    stream.webpage_url, fallback_id
                ))
            } else {
                key.clone()
            }
        };

        let primary_key = save_key_for(&resolved);
        let (path, final_resolved) = match self
            .resolver
            .download_to_cache(&resolved, &self.cache_dir, &primary_key)
            .await
        {
            Ok(p) => (p, resolved),
            Err(dl_err) => {
                tracing::warn!(
                    target = %target,
                    title = %expected_title,
                    err = %dl_err.message(),
                    "primary audio download failed"
                );
                let is_403 = dl_err.message().contains("HTTP 403")
                    || dl_err.message().contains("HTTP 401")
                    || dl_err.message().contains("HTTP 410");
                let already_sc = target.contains("soundcloud.com/")
                    || resolved.matched_source.as_deref() == Some("soundcloud");
                if is_403
                    && !already_sc
                    && !expected_title.trim().is_empty()
                    && let Some(sc_stream) = self
                        .resolver
                        .fallback_soundcloud_match(
                            expected_title,
                            expected_artist,
                            expected_duration_ms,
                        )
                        .await
                    && let Ok(p) = self
                        .resolver
                        .download_to_cache(&sc_stream, &self.cache_dir, &save_key_for(&sc_stream))
                        .await
                {
                    (p, sc_stream)
                } else {
                    return Err(dl_err);
                }
            }
        };
        self.evict_lru_cache().await;
        Ok((path, Some(final_resolved)))
    }

    async fn spotify_api_token(&self) -> Option<String> {
        let (cid, secret) = {
            let rt = self.runtime.read().unwrap_or_else(|e| e.into_inner());
            (
                rt.spotify_client_id.clone()?,
                rt.spotify_client_secret.clone()?,
            )
        };
        let mut guard = self.spotify_token.lock().await;
        if let Some((tok, exp)) = guard.as_ref()
            && *exp > now() + 30
        {
            return Some(tok.clone());
        }
        let resp = self
            .client()
            .post("https://accounts.spotify.com/api/token")
            .basic_auth(&cid, Some(&secret))
            .form(&[("grant_type", "client_credentials")])
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let v: Value = resp.json().await.ok()?;
        let tok = v.get("access_token")?.as_str()?.to_string();
        let ttl = v.get("expires_in").and_then(Value::as_i64).unwrap_or(3600);
        *guard = Some((tok.clone(), now() + ttl));
        Some(tok)
    }

    pub async fn fetch_spotify_tracks(
        &self,
        kind: &str,
        id: &str,
    ) -> ApiResult<(Option<String>, Vec<TrackDraft>)> {
        if let Some(tok) = self.spotify_api_token().await {
            let api_url = match kind {
                "track" => format!("https://api.spotify.com/v1/tracks/{id}"),
                "album" => format!("https://api.spotify.com/v1/albums/{id}"),
                _ => format!("https://api.spotify.com/v1/playlists/{id}"),
            };
            if let Ok(resp) = self.client().get(&api_url).bearer_auth(&tok).send().await
                && resp.status().is_success()
                && let Ok(v) = resp.json::<Value>().await
            {
                let (name, tracks) = parse_spotify_api_json(kind, &v);
                if !tracks.is_empty() {
                    return Ok((name, tracks));
                }
            }
        }
        // Key-free Spotify embed HTML fallback.
        let embed_url = format!("https://open.spotify.com/embed/{kind}/{id}");
        if let Ok(resp) = self.client().get(&embed_url).send().await
            && resp.status().is_success()
            && let Ok(html) = resp.text().await
            && let Some((name, tracks)) = parse_spotify_embed_html(kind, id, &html)
            && !tracks.is_empty()
        {
            return Ok((name, tracks));
        }
        // Minimal oEmbed fallback.
        let oembed_url =
            format!("https://open.spotify.com/oembed?url=https://open.spotify.com/{kind}/{id}");
        if let Ok(resp) = self.client().get(&oembed_url).send().await
            && resp.status().is_success()
            && let Ok(v) = resp.json::<Value>().await
            && let Some(title) = v.get("title").and_then(Value::as_str)
        {
            let thumb = v
                .get("thumbnail_url")
                .and_then(Value::as_str)
                .map(String::from);
            return Ok((
                Some(title.to_string()),
                vec![TrackDraft {
                    title: title.to_string(),
                    artist: String::new(),
                    duration_ms: 0,
                    source: "spotify".into(),
                    source_url: format!("https://open.spotify.com/{kind}/{id}"),
                    resolved_query: format!("ytsearch1:{title} audio"),
                    thumbnail_url: thumb,
                }],
            ));
        }
        Err(ApiError::BadRequest(
            "could not load Spotify track/playlist metadata",
        ))
    }

    pub async fn ensure_settings(&self, guild_id: &str) -> ApiResult<MusicSettings> {
        sqlx::query("INSERT OR IGNORE INTO music_settings (guild_id, updated_at) VALUES (?, ?)")
            .bind(guild_id)
            .bind(now())
            .execute(&self.db)
            .await?;
        let st: MusicSettings = sqlx::query_as("SELECT * FROM music_settings WHERE guild_id = ?")
            .bind(guild_id)
            .fetch_one(&self.db)
            .await?;
        Ok(st)
    }

    pub async fn load_queue(&self, guild_id: &str) -> ApiResult<Vec<QueueTrack>> {
        let rows: Vec<QueueTrack> = sqlx::query_as(
            "SELECT * FROM music_queue WHERE guild_id = ? ORDER BY position ASC, created_at ASC",
        )
        .bind(guild_id)
        .fetch_all(&self.db)
        .await?;
        Ok(rows)
    }

    async fn load_playlists_json(&self, guild_id: &str) -> ApiResult<Vec<Value>> {
        let pls: Vec<MusicPlaylist> = sqlx::query_as(
            "SELECT * FROM music_playlists WHERE guild_id = ? ORDER BY updated_at DESC",
        )
        .bind(guild_id)
        .fetch_all(&self.db)
        .await?;
        let mut out = Vec::with_capacity(pls.len());
        for pl in pls {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM music_playlist_items WHERE playlist_id = ?",
            )
            .bind(&pl.id)
            .fetch_one(&self.db)
            .await?;
            let items: Vec<MusicPlaylistItem> = sqlx::query_as(
                "SELECT * FROM music_playlist_items WHERE playlist_id = ? ORDER BY position ASC LIMIT 50",
            )
            .bind(&pl.id)
            .fetch_all(&self.db)
            .await?;
            out.push(json!({
                "id": pl.id,
                "guild_id": pl.guild_id,
                "name": pl.name,
                "description": pl.description,
                "source_url": pl.source_url,
                "cover_url": pl.cover_url,
                "created_by": pl.created_by,
                "created_at": pl.created_at,
                "updated_at": pl.updated_at,
                "item_count": count,
                "items": items,
            }));
        }
        Ok(out)
    }

    pub async fn build_state_payload(
        &self,
        guild_id: &str,
        my_role: Option<MusicRole>,
        listeners: usize,
    ) -> ApiResult<Value> {
        let st = self.ensure_settings(guild_id).await?;
        let queue_raw = self.load_queue(guild_id).await?;
        let vote_skips = parse_string_vec(&st.vote_skips_json);
        let vote_skip_needed = ((listeners.max(1) as f64) * (st.vote_skip_ratio as f64 / 100.0))
            .ceil()
            .max(1.0) as usize;
        let now_m = now_ms();
        let pos = effective_position_ms(&st, now_m);
        let decorate = |t: &QueueTrack| -> Value {
            let mut v = serde_json::to_value(t).unwrap_or(Value::Null);
            if let Some(obj) = v.as_object_mut() {
                obj.remove("cached_file");
                obj.remove("resolved_url");
                obj.insert(
                    "stream_url".into(),
                    json!(format!("/api/guilds/{}/music/stream/{}", t.guild_id, t.id)),
                );
            }
            v
        };
        let current = st
            .current_track_id
            .as_deref()
            .and_then(|cid| queue_raw.iter().find(|t| t.id == cid))
            .map(decorate);
        let queue: Vec<Value> = queue_raw.iter().map(decorate).collect();
        let playlists = self.load_playlists_json(guild_id).await?;
        let engine = self.status().await;

        Ok(json!({
            "guild_id": guild_id,
            "server_time_ms": now_m,
            "my_role": my_role.map(MusicRole::as_str),
            "settings": {
                "channel_id": st.channel_id,
                "dj_role_id": st.dj_role_id,
                "queue_mode": st.queue_mode,
                "repeat_mode": st.repeat_mode,
                "volume": st.volume,
                "max_queue_size": st.max_queue_size,
                "max_track_secs": st.max_track_secs,
                "vote_skip_ratio": st.vote_skip_ratio,
                "auto_playlist_id": st.auto_playlist_id,
                "auto_playlist_shuffle": st.auto_playlist_shuffle != 0,
                "auto_playlist_auto_skip": st.auto_playlist_auto_skip != 0,
            },
            "playback": {
                "is_playing": st.is_playing != 0,
                "position_ms": pos,
                "started_at_ms": st.started_at_ms,
                "current_track_id": st.current_track_id,
                "current_track": current,
                "vote_skips": vote_skips,
                "vote_skip_needed": vote_skip_needed,
                "listeners": listeners,
            },
            "queue": queue,
            "playlists": playlists,
            "engine": engine,
        }))
    }

    async fn push_state(&self, guild_id: &str) {
        let tx = self.push_tx.read().await.clone();
        if let Some(tx) = tx
            && let Ok(state) = self.build_state_payload(guild_id, None, 1).await
        {
            let _ = tx.send((guild_id.to_string(), state));
        }
    }

    pub async fn get_track_cache_path(&self, guild_id: &str, track_id: &str) -> ApiResult<PathBuf> {
        let row: Option<QueueTrack> =
            sqlx::query_as("SELECT * FROM music_queue WHERE id = ? AND guild_id = ?")
                .bind(track_id)
                .bind(guild_id)
                .fetch_optional(&self.db)
                .await?;
        let track = row.ok_or(ApiError::NotFound)?;
        if let Some(ref name) = track.cached_file {
            let p = self.cache_dir.join(name);
            if let Ok(meta) = tokio::fs::metadata(&p).await
                && meta.is_file()
                && meta.len() > 0
            {
                return Ok(p);
            }
        }
        let target = if !track.resolved_query.is_empty() {
            track.resolved_query.clone()
        } else {
            track.source_url.clone()
        };
        let (path, resolved) = self
            .ensure_cached(&target, &track.title, &track.artist, track.duration_ms)
            .await?;
        self.mark_track_ready(track_id, &path, resolved.as_ref())
            .await;
        self.push_state(guild_id).await;
        Ok(path)
    }

    async fn mark_track_ready(
        &self,
        track_id: &str,
        path: &Path,
        resolved: Option<&ResolvedStream>,
    ) {
        let filename = path
            .file_name()
            .and_then(|f| f.to_str())
            .unwrap_or_default();
        if let Some(r) = resolved {
            let _ = sqlx::query(
                "UPDATE music_queue SET
                    status = 'ready',
                    cached_file = ?,
                    resolved_url = ?,
                    error_message = NULL,
                    source = COALESCE(?, source),
                    title = COALESCE(?, title),
                    artist = COALESCE(?, artist),
                    duration_ms = CASE WHEN ? IS NOT NULL AND ? > 0 THEN ? ELSE duration_ms END,
                    thumbnail_url = COALESCE(?, thumbnail_url)
                 WHERE id = ?",
            )
            .bind(filename)
            .bind(&r.webpage_url)
            .bind(r.matched_source.as_deref())
            .bind(
                r.matched_title
                    .as_deref()
                    .map(|t| t.chars().take(200).collect::<String>()),
            )
            .bind(
                r.matched_artist
                    .as_deref()
                    .map(|a| a.chars().take(120).collect::<String>()),
            )
            .bind(r.matched_duration_ms)
            .bind(r.matched_duration_ms)
            .bind(r.matched_duration_ms)
            .bind(r.matched_thumbnail.as_deref())
            .bind(track_id)
            .execute(&self.db)
            .await;
        } else {
            let _ = sqlx::query(
                "UPDATE music_queue SET status = 'ready', cached_file = ?, error_message = NULL WHERE id = ?",
            )
            .bind(filename)
            .bind(track_id)
            .execute(&self.db)
            .await;
        }
    }

    async fn mark_track_error(&self, track_id: &str, msg: &str) {
        let _ =
            sqlx::query("UPDATE music_queue SET status = 'error', error_message = ? WHERE id = ?")
                .bind(msg.chars().take(240).collect::<String>())
                .bind(track_id)
                .execute(&self.db)
                .await;
    }

    fn spawn_prefetch(&self, guild_id: String, track_id: String) {
        let this = self.clone();
        tokio::spawn(async move {
            let Ok(Some(track)) = sqlx::query_as::<_, QueueTrack>(
                "SELECT * FROM music_queue WHERE id = ? AND guild_id = ?",
            )
            .bind(&track_id)
            .bind(&guild_id)
            .fetch_optional(&this.db)
            .await
            else {
                return;
            };
            if track.cached_file.is_some() && track.status == "ready" {
                return;
            }
            let target = if !track.resolved_query.is_empty() {
                track.resolved_query.clone()
            } else {
                track.source_url.clone()
            };
            let _ = sqlx::query(
                "UPDATE music_queue SET status = 'resolving', error_message = NULL WHERE id = ?",
            )
            .bind(&track_id)
            .execute(&this.db)
            .await;
            this.push_state(&guild_id).await;
            match this
                .ensure_cached(&target, &track.title, &track.artist, track.duration_ms)
                .await
            {
                Ok((p, r)) => this.mark_track_ready(&track_id, &p, r.as_ref()).await,
                Err(e) => this.mark_track_error(&track_id, &e.message()).await,
            }
            this.push_state(&guild_id).await;
        });
    }

    pub async fn prefetch_current_and_next(&self, guild_id: &str) {
        {
            let mut workers = self.prefetch_workers.lock().await;
            if workers.contains(guild_id) {
                return;
            }
            workers.insert(guild_id.to_string());
        }
        let this = self.clone();
        let gid = guild_id.to_string();
        tokio::spawn(async move {
            struct Guard {
                set: Arc<Mutex<HashSet<String>>>,
                gid: String,
            }
            impl Drop for Guard {
                fn drop(&mut self) {
                    let set = self.set.clone();
                    let gid = self.gid.clone();
                    tokio::spawn(async move {
                        set.lock().await.remove(&gid);
                    });
                }
            }
            let _guard = Guard {
                set: this.prefetch_workers.clone(),
                gid: gid.clone(),
            };
            for _ in 0..6 {
                let Ok(queue) = this.load_queue(&gid).await else {
                    break;
                };
                let Ok(st) = this.ensure_settings(&gid).await else {
                    break;
                };
                let idx = st
                    .current_track_id
                    .as_deref()
                    .and_then(|cid| queue.iter().position(|t| t.id == cid))
                    .unwrap_or(0);
                let Some(track) = queue
                    .iter()
                    .skip(idx)
                    .take(6)
                    .find(|t| t.cached_file.is_none() && t.status == "queued")
                    .cloned()
                else {
                    break;
                };
                let target = if !track.resolved_query.is_empty() {
                    track.resolved_query.clone()
                } else {
                    track.source_url.clone()
                };
                let _ = sqlx::query(
                    "UPDATE music_queue SET status = 'resolving', error_message = NULL WHERE id = ?",
                )
                .bind(&track.id)
                .execute(&this.db)
                .await;
                this.push_state(&gid).await;
                match this
                    .ensure_cached(&target, &track.title, &track.artist, track.duration_ms)
                    .await
                {
                    Ok((p, r)) => this.mark_track_ready(&track.id, &p, r.as_ref()).await,
                    Err(e) => this.mark_track_error(&track.id, &e.message()).await,
                }
                this.push_state(&gid).await;
            }
        });
    }

    async fn renumber_queue(&self, guild_id: &str) -> ApiResult<()> {
        let ids: Vec<(String,)> = sqlx::query_as(
            "SELECT id FROM music_queue WHERE guild_id = ? ORDER BY position ASC, created_at ASC",
        )
        .bind(guild_id)
        .fetch_all(&self.db)
        .await?;
        for (idx, (id,)) in ids.into_iter().enumerate() {
            sqlx::query("UPDATE music_queue SET position = ? WHERE id = ?")
                .bind(idx as i64)
                .bind(&id)
                .execute(&self.db)
                .await?;
        }
        Ok(())
    }

    async fn apply_fair_queue(&self, guild_id: &str, start_idx: usize) -> ApiResult<()> {
        let queue = self.load_queue(guild_id).await?;
        if start_idx >= queue.len() {
            return Ok(());
        }
        // Include the current song in the first round so its requester goes last next.
        let ordered = interleave_fair_queue(&queue);
        for (i, t) in ordered.iter().skip(start_idx).enumerate() {
            sqlx::query("UPDATE music_queue SET position = ? WHERE id = ?")
                .bind((start_idx + i) as i64)
                .bind(&t.id)
                .execute(&self.db)
                .await?;
        }
        Ok(())
    }

    async fn advance_track(&self, guild_id: &str, force_skip: bool) -> ApiResult<()> {
        let st = self.ensure_settings(guild_id).await?;
        let queue = self.load_queue(guild_id).await?;
        let now_m = now_ms();

        if let Some(ref cur_id) = st.current_track_id {
            if st.repeat_mode == "track" && !force_skip {
                sqlx::query(
                    "UPDATE music_settings SET is_playing = 1, position_ms = 0, started_at_ms = ?, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                )
                .bind(now_m)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
                return Ok(());
            }
            if st.repeat_mode == "queue" {
                let max_pos = queue.iter().map(|t| t.position).max().unwrap_or(0);
                sqlx::query("UPDATE music_queue SET position = ? WHERE id = ?")
                    .bind(max_pos + 1)
                    .bind(cur_id)
                    .execute(&self.db)
                    .await?;
            } else {
                sqlx::query("DELETE FROM music_queue WHERE id = ? AND guild_id = ?")
                    .bind(cur_id)
                    .bind(guild_id)
                    .execute(&self.db)
                    .await?;
            }
            self.renumber_queue(guild_id).await?;
        }

        let remaining = self.load_queue(guild_id).await?;
        if let Some(next) = remaining.first() {
            sqlx::query(
                "UPDATE music_settings SET current_track_id = ?, is_playing = 1, position_ms = 0, started_at_ms = ?, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
            )
            .bind(&next.id)
            .bind(now_m)
            .bind(now())
            .bind(guild_id)
            .execute(&self.db)
            .await?;
            self.prefetch_current_and_next(guild_id).await;
            return Ok(());
        }

        // Auto-playlist fallback if configured.
        if let Some(ref ap_id) = st.auto_playlist_id {
            let items: Vec<MusicPlaylistItem> = sqlx::query_as(
                "SELECT * FROM music_playlist_items WHERE playlist_id = ? ORDER BY position ASC",
            )
            .bind(ap_id)
            .fetch_all(&self.db)
            .await?;
            if !items.is_empty() {
                let pick_idx = if st.auto_playlist_shuffle != 0 {
                    let b = *uuid::Uuid::new_v4().as_bytes();
                    u64::from_le_bytes(b[0..8].try_into().unwrap()) as usize % items.len()
                } else {
                    0
                };
                let it = &items[pick_idx];
                let tid = new_id();
                sqlx::query(
                    "INSERT INTO music_queue (id, guild_id, position, title, artist, duration_ms, source, source_url, resolved_query, thumbnail_url, requested_by, requested_by_name, is_auto, status, created_at)
                     VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?, ?, 'system', 'Auto-Playlist', 1, 'queued', ?)",
                )
                .bind(&tid)
                .bind(guild_id)
                .bind(&it.title)
                .bind(&it.artist)
                .bind(it.duration_ms)
                .bind(&it.source)
                .bind(&it.source_url)
                .bind(&it.resolved_query)
                .bind(&it.thumbnail_url)
                .bind(now())
                .execute(&self.db)
                .await?;
                sqlx::query(
                    "UPDATE music_settings SET current_track_id = ?, is_playing = 1, position_ms = 0, started_at_ms = ?, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                )
                .bind(&tid)
                .bind(now_m)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
                self.prefetch_current_and_next(guild_id).await;
                return Ok(());
            }
        }

        sqlx::query(
            "UPDATE music_settings SET current_track_id = NULL, is_playing = 0, position_ms = 0, started_at_ms = NULL, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
        )
        .bind(now())
        .bind(guild_id)
        .execute(&self.db)
        .await?;
        Ok(())
    }

    pub async fn handle_rpc(
        &self,
        op: &str,
        guild_id: &str,
        actor: ActorInfo,
        payload: Value,
    ) -> ApiResult<Value> {
        let role = MusicRole::parse(&actor.role);
        match op {
            "get_state" => {
                self.build_state_payload(guild_id, Some(role), actor.listeners)
                    .await
            }
            "search" => {
                let query = payload["q"].as_str().unwrap_or("").trim();
                let source = payload["source"].as_str().unwrap_or("auto");
                if query.is_empty() {
                    return Ok(json!({ "results": [], "playlist_name": null }));
                }
                match classify_input(query, source) {
                    ClassifiedInput::Spotify { kind, id } => {
                        let (name, tracks) = self.fetch_spotify_tracks(&kind, &id).await?;
                        Ok(json!({ "results": tracks, "playlist_name": name, "source": "spotify" }))
                    }
                    ClassifiedInput::YouTubeMusicUrl(u) => {
                        let tracks = self.resolver.extract_youtube_url(&u, "ytmusic").await?;
                        Ok(json!({ "results": tracks, "playlist_name": null, "source": "ytmusic" }))
                    }
                    ClassifiedInput::YouTubeUrl(u) => {
                        let tracks = self.resolver.extract_youtube_url(&u, "youtube").await?;
                        Ok(json!({ "results": tracks, "playlist_name": null, "source": "youtube" }))
                    }
                    ClassifiedInput::SoundCloudUrl(u) => {
                        let tracks = self.resolver.extract_soundcloud_url(&u).await?;
                        Ok(
                            json!({ "results": tracks, "playlist_name": null, "source": "soundcloud" }),
                        )
                    }
                    ClassifiedInput::DirectUrl(u) => Ok(json!({
                        "results": [TrackDraft {
                            title: u.rsplit('/').next().unwrap_or("Direct Audio").to_string(),
                            artist: String::new(),
                            duration_ms: 0,
                            source: "url".into(),
                            source_url: u.clone(),
                            resolved_query: u,
                            thumbnail_url: None,
                        }],
                        "playlist_name": null,
                        "source": "url"
                    })),
                    ClassifiedInput::Search { query, source } => {
                        let (tracks, used) = match source.as_str() {
                            "soundcloud" => (
                                self.resolver
                                    .search_soundcloud(&query, MAX_SEARCH_RESULTS)
                                    .await?,
                                "soundcloud",
                            ),
                            "youtube" => (
                                self.resolver
                                    .search_youtube(&query, false, MAX_SEARCH_RESULTS)
                                    .await?,
                                "youtube",
                            ),
                            _ => match self
                                .resolver
                                .search_youtube(&query, true, MAX_SEARCH_RESULTS)
                                .await
                            {
                                Ok(t) if !t.is_empty() => (t, "ytmusic"),
                                _ => (
                                    self.resolver
                                        .search_soundcloud(&query, MAX_SEARCH_RESULTS)
                                        .await?,
                                    "soundcloud",
                                ),
                            },
                        };
                        Ok(json!({ "results": tracks, "playlist_name": null, "source": used }))
                    }
                }
            }
            "search_artists" => {
                let q = payload["q"].as_str().unwrap_or("").trim();
                let artists: Vec<ArtistProfile> = if q.is_empty() {
                    Vec::new()
                } else {
                    self.resolver.search_artists(q, 8).await?
                };
                Ok(json!({ "artists": artists }))
            }
            "artist_radio" => {
                let artists: Vec<ArtistProfile> =
                    serde_json::from_value(payload["artists"].clone())
                        .map_err(|_| ApiError::BadRequest("invalid artists list"))?;
                if artists.is_empty() {
                    return Err(ApiError::BadRequest("select at least one artist"));
                }
                let total = payload["count"].as_u64().unwrap_or(20).clamp(5, 60) as usize;
                let shuffle = payload["shuffle"].as_bool().unwrap_or(true);
                let per_artist = (total.div_ceil(artists.len())).clamp(3, 25);
                let mut groups = Vec::new();
                for a in artists.iter().take(10) {
                    if let Ok(tracks) = self.resolver.fetch_artist_tracks(a, per_artist).await
                        && !tracks.is_empty()
                    {
                        groups.push(tracks);
                    }
                }
                let artists_used = groups.len();
                let mixed = interleave_artist_tracks(groups, total, shuffle);
                if mixed.is_empty() {
                    return Err(ApiError::BadRequest("no tracks found for selected artists"));
                }
                let mut res = self
                    .enqueue_drafts(guild_id, &actor, role, mixed, None, false)
                    .await?;
                res["artists_used"] = json!(artists_used);
                Ok(res)
            }
            "enqueue" => {
                let mut tracks_to_add = Vec::new();
                let mut pl_name: Option<String> = None;
                if let Some(arr) = payload["tracks"].as_array()
                    && !arr.is_empty()
                {
                    for item in arr.iter().take(MAX_PLAYLIST_IMPORT) {
                        if let Ok(d) = serde_json::from_value::<TrackDraft>(item.clone()) {
                            tracks_to_add.push(d);
                        }
                    }
                } else if let Ok(d) = serde_json::from_value::<TrackDraft>(payload["track"].clone())
                {
                    tracks_to_add.push(d);
                } else if let Some(q) = payload["query"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let src = payload["source"].as_str().unwrap_or("auto");
                    match classify_input(q, src) {
                        ClassifiedInput::Spotify { kind, id } => {
                            let (n, trs) = self.fetch_spotify_tracks(&kind, &id).await?;
                            pl_name = n;
                            tracks_to_add = trs;
                        }
                        ClassifiedInput::YouTubeMusicUrl(u) => {
                            tracks_to_add =
                                self.resolver.extract_youtube_url(&u, "ytmusic").await?;
                        }
                        ClassifiedInput::YouTubeUrl(u) => {
                            tracks_to_add =
                                self.resolver.extract_youtube_url(&u, "youtube").await?;
                        }
                        ClassifiedInput::SoundCloudUrl(u) => {
                            tracks_to_add = self.resolver.extract_soundcloud_url(&u).await?;
                        }
                        ClassifiedInput::DirectUrl(u) => {
                            tracks_to_add.push(TrackDraft {
                                title: u.rsplit('/').next().unwrap_or("Direct Audio").to_string(),
                                artist: String::new(),
                                duration_ms: 0,
                                source: "url".into(),
                                source_url: u.clone(),
                                resolved_query: u,
                                thumbnail_url: None,
                            });
                        }
                        ClassifiedInput::Search { query, source } => {
                            let trs = match source.as_str() {
                                "soundcloud" => self.resolver.search_soundcloud(&query, 1).await?,
                                "youtube" => self.resolver.search_youtube(&query, false, 1).await?,
                                _ => match self.resolver.search_youtube(&query, true, 1).await {
                                    Ok(t) if !t.is_empty() => t,
                                    _ => self.resolver.search_soundcloud(&query, 1).await?,
                                },
                            };
                            tracks_to_add = trs;
                        }
                    }
                }
                if tracks_to_add.is_empty() {
                    return Err(ApiError::BadRequest("no playable tracks found"));
                }
                self.enqueue_drafts(
                    guild_id,
                    &actor,
                    role,
                    tracks_to_add,
                    pl_name,
                    payload["play_next"].as_bool().unwrap_or(false),
                )
                .await
            }
            "clear_queue" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to clear the queue"));
                }
                sqlx::query("DELETE FROM music_queue WHERE guild_id = ?")
                    .bind(guild_id)
                    .execute(&self.db)
                    .await?;
                sqlx::query(
                    "UPDATE music_settings SET current_track_id = NULL, is_playing = 0, position_ms = 0, started_at_ms = NULL, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                )
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
                self.push_state(guild_id).await;
                self.build_state_payload(guild_id, Some(role), actor.listeners)
                    .await
            }
            "remove_track" => {
                let tid = payload["track_id"]
                    .as_str()
                    .ok_or(ApiError::BadRequest("missing track_id"))?;
                let row: Option<(String,)> = sqlx::query_as(
                    "SELECT requested_by FROM music_queue WHERE id = ? AND guild_id = ?",
                )
                .bind(tid)
                .bind(guild_id)
                .fetch_optional(&self.db)
                .await?;
                let (requester,) = row.ok_or(ApiError::NotFound)?;
                if !role.is_dj() && requester != actor.id {
                    return Err(ApiError::Forbidden(
                        "only the requester or a DJ can remove this track",
                    ));
                }
                let st = self.ensure_settings(guild_id).await?;
                if st.current_track_id.as_deref() == Some(tid) {
                    self.advance_track(guild_id, true).await?;
                } else {
                    sqlx::query("DELETE FROM music_queue WHERE id = ? AND guild_id = ?")
                        .bind(tid)
                        .bind(guild_id)
                        .execute(&self.db)
                        .await?;
                    self.renumber_queue(guild_id).await?;
                }
                self.push_state(guild_id).await;
                self.build_state_payload(guild_id, Some(role), actor.listeners)
                    .await
            }
            "move_track" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to reorder the queue"));
                }
                let tid = payload["track_id"]
                    .as_str()
                    .ok_or(ApiError::BadRequest("missing track_id"))?;
                let dir = payload["direction"].as_str().unwrap_or("");
                let mut queue = self.load_queue(guild_id).await?;
                let Some(idx) = queue.iter().position(|t| t.id == tid) else {
                    return Err(ApiError::NotFound);
                };
                match dir {
                    "up" if idx > 0 => queue.swap(idx - 1, idx),
                    "down" if idx + 1 < queue.len() => queue.swap(idx, idx + 1),
                    "top" if idx > 0 => {
                        let it = queue.remove(idx);
                        queue.insert(0, it);
                    }
                    _ => {}
                }
                for (i, t) in queue.iter().enumerate() {
                    sqlx::query("UPDATE music_queue SET position = ? WHERE id = ?")
                        .bind(i as i64)
                        .bind(&t.id)
                        .execute(&self.db)
                        .await?;
                }
                self.push_state(guild_id).await;
                self.build_state_payload(guild_id, Some(role), actor.listeners)
                    .await
            }
            "control" => self.handle_control(guild_id, &actor, role, &payload).await,
            "update_settings" => {
                self.handle_update_settings(guild_id, &actor, role, &payload)
                    .await
            }
            "create_playlist" => {
                self.handle_create_playlist(guild_id, &actor, role, &payload)
                    .await
            }
            "delete_playlist" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to delete playlists"));
                }
                let pid = payload["playlist_id"]
                    .as_str()
                    .ok_or(ApiError::BadRequest("missing playlist_id"))?;
                sqlx::query("DELETE FROM music_playlists WHERE id = ? AND guild_id = ?")
                    .bind(pid)
                    .bind(guild_id)
                    .execute(&self.db)
                    .await?;
                self.push_state(guild_id).await;
                self.build_state_payload(guild_id, Some(role), actor.listeners)
                    .await
            }
            "queue_playlist" => {
                let pid = payload["playlist_id"]
                    .as_str()
                    .ok_or(ApiError::BadRequest("missing playlist_id"))?;
                let items: Vec<MusicPlaylistItem> = sqlx::query_as(
                    "SELECT i.* FROM music_playlist_items i JOIN music_playlists p ON p.id=i.playlist_id WHERE i.playlist_id=? AND p.guild_id=? ORDER BY i.position ASC",
                )
                .bind(pid)
                .bind(guild_id)
                .fetch_all(&self.db)
                .await?;
                if items.is_empty() {
                    return Err(ApiError::BadRequest("playlist is empty"));
                }
                let drafts = items
                    .into_iter()
                    .map(|it| TrackDraft {
                        title: it.title,
                        artist: it.artist,
                        duration_ms: it.duration_ms,
                        source: it.source,
                        source_url: it.source_url,
                        resolved_query: it.resolved_query,
                        thumbnail_url: it.thumbnail_url,
                    })
                    .collect();
                self.enqueue_drafts(guild_id, &actor, role, drafts, None, false)
                    .await
            }
            _ => Err(ApiError::BadRequest("unknown music RPC op")),
        }
    }

    async fn enqueue_drafts(
        &self,
        guild_id: &str,
        actor: &ActorInfo,
        role: MusicRole,
        drafts: Vec<TrackDraft>,
        playlist_name: Option<String>,
        play_next: bool,
    ) -> ApiResult<Value> {
        let st = self.ensure_settings(guild_id).await?;
        let existing = self.load_queue(guild_id).await?;
        let max_q = st.max_queue_size.max(10) as usize;
        let max_ms = st.max_track_secs.max(60) * 1000;
        let space = max_q.saturating_sub(existing.len());
        if space == 0 {
            return Err(ApiError::BadRequest("music queue is full"));
        }
        let mut next_pos = existing.iter().map(|t| t.position).max().unwrap_or(-1) + 1;
        let mut added = 0usize;
        let mut first_id: Option<String> = None;
        for d in drafts.into_iter().take(space) {
            if d.duration_ms > 0 && d.duration_ms > max_ms {
                continue;
            }
            let tid = new_id();
            if first_id.is_none() {
                first_id = Some(tid.clone());
            }
            sqlx::query(
                "INSERT INTO music_queue (id, guild_id, position, title, artist, duration_ms, source, source_url, resolved_query, thumbnail_url, requested_by, requested_by_name, is_auto, status, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'queued', ?)",
            )
            .bind(&tid)
            .bind(guild_id)
            .bind(next_pos)
            .bind(d.title.chars().take(200).collect::<String>())
            .bind(d.artist.chars().take(120).collect::<String>())
            .bind(d.duration_ms.max(0))
            .bind(&d.source)
            .bind(&d.source_url)
            .bind(&d.resolved_query)
            .bind(&d.thumbnail_url)
            .bind(&actor.id)
            .bind(&actor.username)
            .bind(now())
            .execute(&self.db)
            .await?;
            next_pos += 1;
            added += 1;
        }
        if added == 0 {
            return Err(ApiError::BadRequest(
                "all tracks exceeded max duration limit",
            ));
        }
        let start_idx = if st.current_track_id.is_some() { 1 } else { 0 };
        if play_next && !existing.is_empty() {
            let mut queue = self.load_queue(guild_id).await?;
            queue[start_idx..].rotate_right(added);
            for (i, t) in queue.iter().enumerate() {
                sqlx::query("UPDATE music_queue SET position=? WHERE id=?")
                    .bind(i as i64)
                    .bind(&t.id)
                    .execute(&self.db)
                    .await?;
            }
        } else if st.queue_mode == "fair" {
            self.apply_fair_queue(guild_id, start_idx).await?;
        }
        let cur_is_auto = st
            .current_track_id
            .as_deref()
            .and_then(|cid| existing.iter().find(|t| t.id == cid))
            .is_some_and(|t| t.is_auto != 0);
        if st.current_track_id.is_none() || (cur_is_auto && st.auto_playlist_auto_skip != 0) {
            if cur_is_auto && let Some(ref cid) = st.current_track_id {
                let _ = sqlx::query("DELETE FROM music_queue WHERE id = ?")
                    .bind(cid)
                    .execute(&self.db)
                    .await;
                let _ = self.renumber_queue(guild_id).await;
            }
            if let Some(ref fid) = first_id {
                sqlx::query(
                    "UPDATE music_settings SET current_track_id = ?, is_playing = 1, position_ms = 0, started_at_ms = ?, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                )
                .bind(fid)
                .bind(now_ms())
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
        }
        self.prefetch_current_and_next(guild_id).await;
        self.push_state(guild_id).await;
        let state = self
            .build_state_payload(guild_id, Some(role), actor.listeners)
            .await?;
        Ok(
            json!({ "added": added, "added_count":added, "playlist_name": playlist_name, "state": state }),
        )
    }

    async fn handle_control(
        &self,
        guild_id: &str,
        actor: &ActorInfo,
        role: MusicRole,
        b: &Value,
    ) -> ApiResult<Value> {
        let st = self.ensure_settings(guild_id).await?;
        let now_m = now_ms();
        let action = b["action"].as_str().unwrap_or("");
        match action {
            "vote_skip" => {
                if st.current_track_id.is_none() {
                    return Err(ApiError::BadRequest("nothing is playing"));
                }
                let mut votes = parse_string_vec(&st.vote_skips_json);
                if !votes.contains(&actor.id) {
                    votes.push(actor.id.clone());
                }
                let needed = ((actor.listeners.max(1) as f64) * (st.vote_skip_ratio as f64 / 100.0))
                    .ceil()
                    .max(1.0) as usize;
                if votes.len() >= needed {
                    self.advance_track(guild_id, true).await?;
                } else {
                    sqlx::query("UPDATE music_settings SET vote_skips_json = ?, updated_at = ? WHERE guild_id = ?")
                        .bind(serde_json::to_string(&votes).unwrap_or_else(|_| "[]".into()))
                        .bind(now())
                        .bind(guild_id)
                        .execute(&self.db)
                        .await?;
                }
            }
            "ended" => {
                if b["track_id"].as_str() == st.current_track_id.as_deref()
                    && st.current_track_id.is_some()
                {
                    self.advance_track(guild_id, false).await?;
                }
            }
            "pause" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to pause"));
                }
                let pos = effective_position_ms(&st, now_m);
                sqlx::query(
                    "UPDATE music_settings SET is_playing = 0, position_ms = ?, started_at_ms = NULL, updated_at = ? WHERE guild_id = ?",
                )
                .bind(pos)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
            "resume" | "play" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to control playback"));
                }
                if st.current_track_id.is_none() {
                    self.advance_track(guild_id, true).await?;
                } else {
                    let cur_status: Option<String> = sqlx::query_scalar(
                        "SELECT status FROM music_queue WHERE id = ? AND guild_id = ?",
                    )
                    .bind(st.current_track_id.as_deref())
                    .bind(guild_id)
                    .fetch_optional(&self.db)
                    .await?;
                    if cur_status.as_deref() == Some("error") {
                        return Err(ApiError::BadRequest(
                            "this track failed to load — retry, skip, or remove it",
                        ));
                    }
                    let started = now_m - st.position_ms.max(0);
                    sqlx::query(
                        "UPDATE music_settings SET is_playing = 1, started_at_ms = ?, updated_at = ? WHERE guild_id = ?",
                    )
                    .bind(started)
                    .bind(now())
                    .bind(guild_id)
                    .execute(&self.db)
                    .await?;
                    self.prefetch_current_and_next(guild_id).await;
                }
            }
            "retry" => {
                let tid = b["track_id"]
                    .as_str()
                    .or(st.current_track_id.as_deref())
                    .ok_or(ApiError::BadRequest("missing track_id"))?;
                let row: Option<(String,)> = sqlx::query_as(
                    "SELECT requested_by FROM music_queue WHERE id = ? AND guild_id = ?",
                )
                .bind(tid)
                .bind(guild_id)
                .fetch_optional(&self.db)
                .await?;
                let (requester,) = row.ok_or(ApiError::NotFound)?;
                if !role.is_dj() && requester != actor.id {
                    return Err(ApiError::Forbidden(
                        "only the requester or a DJ can retry this track",
                    ));
                }
                sqlx::query(
                    "UPDATE music_queue SET status = 'queued', error_message = NULL, cached_file = NULL, resolved_url = NULL WHERE id = ? AND guild_id = ?",
                )
                .bind(tid)
                .bind(guild_id)
                .execute(&self.db)
                .await?;
                if st.current_track_id.as_deref() == Some(tid) {
                    sqlx::query(
                        "UPDATE music_settings SET is_playing = 1, position_ms = 0, started_at_ms = ?, updated_at = ? WHERE guild_id = ?",
                    )
                    .bind(now_m)
                    .bind(now())
                    .bind(guild_id)
                    .execute(&self.db)
                    .await?;
                }
                self.spawn_prefetch(guild_id.to_string(), tid.to_string());
            }
            "stop" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to stop playback"));
                }
                sqlx::query(
                    "UPDATE music_settings SET is_playing = 0, position_ms = 0, started_at_ms = NULL, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                )
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
            "skip" | "next" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden(
                        "DJ role required to force-skip (use Vote Skip)",
                    ));
                }
                self.advance_track(guild_id, true).await?;
            }
            "prev" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to jump backwards"));
                }
                let queue = self.load_queue(guild_id).await?;
                if let Some(cur) = st
                    .current_track_id
                    .as_deref()
                    .and_then(|cid| queue.iter().position(|t| t.id == cid))
                {
                    let prev_idx = cur.saturating_sub(1);
                    sqlx::query(
                        "UPDATE music_settings SET current_track_id = ?, is_playing = 1, position_ms = 0, started_at_ms = ?, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                    )
                    .bind(&queue[prev_idx].id)
                    .bind(now_m)
                    .bind(now())
                    .bind(guild_id)
                    .execute(&self.db)
                    .await?;
                    self.prefetch_current_and_next(guild_id).await;
                }
            }
            "play_track" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to jump to a track"));
                }
                let tid = b["track_id"]
                    .as_str()
                    .ok_or(ApiError::BadRequest("missing track_id"))?;
                let status: Option<String> = sqlx::query_scalar(
                    "SELECT status FROM music_queue WHERE id = ? AND guild_id = ?",
                )
                .bind(tid)
                .bind(guild_id)
                .fetch_optional(&self.db)
                .await?;
                let status = status.ok_or(ApiError::NotFound)?;
                if status == "error" {
                    return Err(ApiError::BadRequest(
                        "this track failed to load — retry or remove it first",
                    ));
                }
                sqlx::query(
                    "UPDATE music_settings SET current_track_id = ?, is_playing = 1, position_ms = 0, started_at_ms = ?, vote_skips_json = '[]', updated_at = ? WHERE guild_id = ?",
                )
                .bind(tid)
                .bind(now_m)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
                self.prefetch_current_and_next(guild_id).await;
            }
            "seek" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to seek"));
                }
                let pos = b["position_ms"].as_i64().unwrap_or(0).max(0);
                let started = (st.is_playing != 0).then_some(now_m - pos);
                sqlx::query(
                    "UPDATE music_settings SET position_ms = ?, started_at_ms = ?, updated_at = ? WHERE guild_id = ?",
                )
                .bind(pos)
                .bind(started)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
            "shuffle" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to shuffle the queue"));
                }
                let queue = self.load_queue(guild_id).await?;
                let start = st
                    .current_track_id
                    .as_deref()
                    .and_then(|cid| queue.iter().position(|t| t.id == cid))
                    .map(|i| i + 1)
                    .unwrap_or(0);
                if start < queue.len() {
                    let mut upcoming = queue[start..].to_vec();
                    for i in (1..upcoming.len()).rev() {
                        let bytes = *uuid::Uuid::new_v4().as_bytes();
                        let j =
                            u64::from_le_bytes(bytes[0..8].try_into().unwrap()) as usize % (i + 1);
                        upcoming.swap(i, j);
                    }
                    for (offset, t) in upcoming.iter().enumerate() {
                        sqlx::query("UPDATE music_queue SET position = ? WHERE id = ?")
                            .bind((start + offset) as i64)
                            .bind(&t.id)
                            .execute(&self.db)
                            .await?;
                    }
                    self.prefetch_current_and_next(guild_id).await;
                }
            }
            "set_volume" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden(
                        "DJ role required to change server volume",
                    ));
                }
                let vol = b["volume"].as_i64().unwrap_or(80).clamp(0, 200);
                sqlx::query(
                    "UPDATE music_settings SET volume = ?, updated_at = ? WHERE guild_id = ?",
                )
                .bind(vol)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
            "set_repeat" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden(
                        "DJ role required to change repeat mode",
                    ));
                }
                let mode = match b["repeat_mode"].as_str() {
                    Some("track") => "track",
                    Some("queue") => "queue",
                    _ => "off",
                };
                sqlx::query(
                    "UPDATE music_settings SET repeat_mode = ?, updated_at = ? WHERE guild_id = ?",
                )
                .bind(mode)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
            "set_queue_mode" => {
                if !role.is_dj() {
                    return Err(ApiError::Forbidden("DJ role required to change queue mode"));
                }
                let mode = match b["queue_mode"].as_str() {
                    Some("linear") => "linear",
                    _ => "fair",
                };
                sqlx::query(
                    "UPDATE music_settings SET queue_mode = ?, updated_at = ? WHERE guild_id = ?",
                )
                .bind(mode)
                .bind(now())
                .bind(guild_id)
                .execute(&self.db)
                .await?;
            }
            _ => return Err(ApiError::BadRequest("unknown music control action")),
        }
        self.push_state(guild_id).await;
        self.build_state_payload(guild_id, Some(role), actor.listeners)
            .await
    }

    async fn handle_update_settings(
        &self,
        guild_id: &str,
        actor: &ActorInfo,
        role: MusicRole,
        b: &Value,
    ) -> ApiResult<Value> {
        if role != MusicRole::Admin {
            return Err(ApiError::Forbidden(
                "Manage Server permission required to change Music Bot settings",
            ));
        }
        let st = self.ensure_settings(guild_id).await?;
        let dj_role_id = if let Some(val) = b.get("dj_role_id") {
            val.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        } else {
            st.dj_role_id
        };
        let auto_playlist_id = if let Some(val) = b.get("auto_playlist_id") {
            match val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                Some(pid) => {
                    let exists: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM music_playlists WHERE id = ? AND guild_id = ?",
                    )
                    .bind(pid)
                    .bind(guild_id)
                    .fetch_one(&self.db)
                    .await?;
                    if exists == 0 {
                        return Err(ApiError::BadRequest(
                            "auto-playlist not found in this server",
                        ));
                    }
                    Some(pid.to_string())
                }
                None => None,
            }
        } else {
            st.auto_playlist_id
        };
        let queue_mode = match b["queue_mode"].as_str() {
            Some("linear") => "linear",
            Some("fair") => "fair",
            _ => st.queue_mode.as_str(),
        };
        let repeat_mode = match b["repeat_mode"].as_str() {
            Some("track") => "track",
            Some("queue") => "queue",
            Some("off") => "off",
            _ => st.repeat_mode.as_str(),
        };
        let volume = b["volume"].as_i64().unwrap_or(st.volume).clamp(0, 200);
        let max_q = b["max_queue_size"]
            .as_i64()
            .unwrap_or(st.max_queue_size)
            .clamp(10, 1000);
        let max_secs = b["max_track_secs"]
            .as_i64()
            .unwrap_or(st.max_track_secs)
            .clamp(60, 14400);
        let vote_ratio = b["vote_skip_ratio"]
            .as_i64()
            .unwrap_or(st.vote_skip_ratio)
            .clamp(1, 100);
        let auto_shuf = b["auto_playlist_shuffle"]
            .as_bool()
            .map(i64::from)
            .unwrap_or(st.auto_playlist_shuffle);
        let auto_skip = b["auto_playlist_auto_skip"]
            .as_bool()
            .map(i64::from)
            .unwrap_or(st.auto_playlist_auto_skip);

        sqlx::query(
            "UPDATE music_settings SET dj_role_id = ?, queue_mode = ?, repeat_mode = ?, volume = ?, max_queue_size = ?, max_track_secs = ?, vote_skip_ratio = ?, auto_playlist_id = ?, auto_playlist_shuffle = ?, auto_playlist_auto_skip = ?, updated_at = ? WHERE guild_id = ?",
        )
        .bind(dj_role_id)
        .bind(queue_mode)
        .bind(repeat_mode)
        .bind(volume)
        .bind(max_q)
        .bind(max_secs)
        .bind(vote_ratio)
        .bind(auto_playlist_id)
        .bind(auto_shuf)
        .bind(auto_skip)
        .bind(now())
        .bind(guild_id)
        .execute(&self.db)
        .await?;
        self.push_state(guild_id).await;
        self.build_state_payload(guild_id, Some(role), actor.listeners)
            .await
    }

    async fn handle_create_playlist(
        &self,
        guild_id: &str,
        actor: &ActorInfo,
        _role: MusicRole,
        b: &Value,
    ) -> ApiResult<Value> {
        let name = b["name"].as_str().unwrap_or("").trim();
        if name.is_empty() || name.len() > 80 {
            return Err(ApiError::BadRequest(
                "playlist name must be 1-80 characters",
            ));
        }
        let description = b["description"]
            .as_str()
            .unwrap_or("")
            .trim()
            .chars()
            .take(240)
            .collect::<String>();
        let mut items: Vec<TrackDraft> = Vec::new();
        let mut source_url = b["source_url"]
            .as_str()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if b["from_queue"].as_bool().unwrap_or(false) {
            let queue = self.load_queue(guild_id).await?;
            items = queue
                .into_iter()
                .map(|t| TrackDraft {
                    title: t.title,
                    artist: t.artist,
                    duration_ms: t.duration_ms,
                    source: t.source,
                    source_url: t.source_url,
                    resolved_query: t.resolved_query,
                    thumbnail_url: t.thumbnail_url,
                })
                .collect();
        } else if let Some(ref url) = source_url {
            items = match classify_input(url, "auto") {
                ClassifiedInput::Spotify { kind, id } => {
                    self.fetch_spotify_tracks(&kind, &id).await?.1
                }
                ClassifiedInput::YouTubeMusicUrl(u) => {
                    self.resolver.extract_youtube_url(&u, "ytmusic").await?
                }
                ClassifiedInput::YouTubeUrl(u) => {
                    self.resolver.extract_youtube_url(&u, "youtube").await?
                }
                ClassifiedInput::SoundCloudUrl(u) => {
                    self.resolver.extract_soundcloud_url(&u).await?
                }
                _ => Vec::new(),
            };
            if source_url.is_none() {
                source_url = Some(url.clone());
            }
        }
        if items.is_empty() {
            return Err(ApiError::BadRequest("no tracks found for playlist"));
        }
        let cover = items.iter().find_map(|t| t.thumbnail_url.clone());
        let pid = new_id();
        let ts = now();
        sqlx::query(
            "INSERT INTO music_playlists (id, guild_id, name, description, source_url, cover_url, created_by, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&pid)
        .bind(guild_id)
        .bind(name)
        .bind(&description)
        .bind(&source_url)
        .bind(&cover)
        .bind(&actor.id)
        .bind(ts)
        .bind(ts)
        .execute(&self.db)
        .await?;
        let item_count = items.len().min(MAX_PLAYLIST_IMPORT);
        for (i, d) in items.into_iter().take(MAX_PLAYLIST_IMPORT).enumerate() {
            sqlx::query(
                "INSERT INTO music_playlist_items (id, playlist_id, position, title, artist, duration_ms, source, source_url, resolved_query, thumbnail_url, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(new_id())
            .bind(&pid)
            .bind(i as i64)
            .bind(&d.title)
            .bind(&d.artist)
            .bind(d.duration_ms)
            .bind(&d.source)
            .bind(&d.source_url)
            .bind(&d.resolved_query)
            .bind(&d.thumbnail_url)
            .bind(ts)
            .execute(&self.db)
            .await?;
        }
        self.push_state(guild_id).await;
        Ok(json!({"id":pid,"item_count":item_count}))
    }

    pub async fn list_guilds_summary(&self) -> Vec<Value> {
        let gids: Vec<(String,)> =
            sqlx::query_as("SELECT guild_id FROM music_settings ORDER BY updated_at DESC")
                .fetch_all(&self.db)
                .await
                .unwrap_or_default();
        let mut out = Vec::new();
        for (gid,) in gids {
            if let Ok(st) = self.ensure_settings(&gid).await {
                let qlen: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM music_queue WHERE guild_id = ?")
                        .bind(&gid)
                        .fetch_one(&self.db)
                        .await
                        .unwrap_or(0);
                let title: Option<String> = if let Some(ref cid) = st.current_track_id {
                    sqlx::query_scalar("SELECT title FROM music_queue WHERE id = ?")
                        .bind(cid)
                        .fetch_optional(&self.db)
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                };
                out.push(json!({
                    "guild_id": gid,
                    "is_playing": st.is_playing != 0,
                    "queue_len": qlen,
                    "queue_mode": st.queue_mode,
                    "repeat_mode": st.repeat_mode,
                    "volume": st.volume,
                    "current_title": title,
                }));
            }
        }
        out
    }
}

pub fn split_urls(raw: &str) -> Vec<String> {
    raw.split([',', '\n'])
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| s.starts_with("https://") || s.starts_with("http://"))
        .collect()
}

fn effective_position_ms(st: &MusicSettings, now_millis: i64) -> i64 {
    if st.is_playing != 0
        && let Some(started) = st.started_at_ms
    {
        return (now_millis - started).max(0);
    }
    st.position_ms.max(0)
}

fn parse_string_vec(json_str: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(json_str).unwrap_or_default()
}

pub fn interleave_fair_queue(tracks: &[QueueTrack]) -> Vec<QueueTrack> {
    let mut buckets: Vec<(String, std::collections::VecDeque<QueueTrack>)> = Vec::new();
    for t in tracks {
        if let Some((_, q)) = buckets.iter_mut().find(|(u, _)| u == &t.requested_by) {
            q.push_back(t.clone());
        } else {
            let mut q = std::collections::VecDeque::new();
            q.push_back(t.clone());
            buckets.push((t.requested_by.clone(), q));
        }
    }
    let mut out = Vec::with_capacity(tracks.len());
    loop {
        let mut pushed = false;
        for (_, q) in &mut buckets {
            if let Some(t) = q.pop_front() {
                out.push(t);
                pushed = true;
            }
        }
        if !pushed {
            break;
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClassifiedInput {
    Spotify { kind: String, id: String },
    YouTubeMusicUrl(String),
    YouTubeUrl(String),
    SoundCloudUrl(String),
    DirectUrl(String),
    Search { query: String, source: String },
}

pub fn classify_input(raw: &str, default_source: &str) -> ClassifiedInput {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix("spotify:") {
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() >= 2
            && matches!(parts[0], "track" | "album" | "playlist")
            && !parts[1].is_empty()
            && parts[1].chars().all(|c| c.is_ascii_alphanumeric())
        {
            return ClassifiedInput::Spotify {
                kind: parts[0].to_string(),
                id: parts[1].to_string(),
            };
        }
    }
    if let Ok(url) = Url::parse(s)
        && matches!(url.scheme(), "http" | "https")
    {
        let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
        if host == "open.spotify.com" || host.ends_with(".spotify.com") {
            let segs: Vec<&str> = url
                .path_segments()
                .map(|it| it.filter(|p| !p.is_empty()).collect())
                .unwrap_or_default();
            let offset = usize::from(segs.first().is_some_and(|p| p.starts_with("intl-")));
            if segs.len() >= offset + 2 {
                let kind = segs[offset];
                let id = segs[offset + 1];
                if matches!(kind, "track" | "album" | "playlist")
                    && id.chars().all(|c| c.is_ascii_alphanumeric())
                {
                    return ClassifiedInput::Spotify {
                        kind: kind.to_string(),
                        id: id.to_string(),
                    };
                }
            }
        }
        if host == "music.youtube.com" {
            return ClassifiedInput::YouTubeMusicUrl(s.to_string());
        }
        if host == "youtube.com" || host.ends_with(".youtube.com") || host == "youtu.be" {
            return ClassifiedInput::YouTubeUrl(s.to_string());
        }
        if host == "soundcloud.com" || host.ends_with(".soundcloud.com") {
            return ClassifiedInput::SoundCloudUrl(s.to_string());
        }
        return ClassifiedInput::DirectUrl(s.to_string());
    }
    let source = match default_source {
        "sc" | "soundcloud" => "soundcloud",
        "ytmusic" | "ytm" => "ytmusic",
        "yt" | "youtube" => "youtube",
        _ => "auto",
    };
    ClassifiedInput::Search {
        query: s.to_string(),
        source: source.to_string(),
    }
}

pub fn parse_spotify_api_json(kind: &str, v: &Value) -> (Option<String>, Vec<TrackDraft>) {
    let join_artists = |item: &Value| -> String {
        item.get("artists")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|a| a.get("name").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default()
    };
    let track_draft = |t: &Value, fallback_cover: Option<&str>| -> Option<TrackDraft> {
        let title = t.get("name").and_then(Value::as_str)?.trim();
        let artist = join_artists(t);
        let duration_ms = t.get("duration_ms").and_then(Value::as_i64).unwrap_or(0);
        let id = t.get("id").and_then(Value::as_str).unwrap_or_default();
        let source_url = t
            .get("external_urls")
            .and_then(|u| u.get("spotify"))
            .and_then(Value::as_str)
            .map(String::from)
            .unwrap_or_else(|| format!("https://open.spotify.com/track/{id}"));
        let cover = t
            .get("album")
            .and_then(|a| a.get("images"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|img| img.get("url"))
            .and_then(Value::as_str)
            .or(fallback_cover)
            .map(String::from);
        let q = if artist.is_empty() {
            format!("ytsearch1:{title} audio")
        } else {
            format!("ytsearch1:{artist} - {title} audio")
        };
        Some(TrackDraft {
            title: title.chars().take(200).collect(),
            artist: artist.chars().take(120).collect(),
            duration_ms,
            source: "spotify".into(),
            source_url,
            resolved_query: q,
            thumbnail_url: cover,
        })
    };
    let name = v.get("name").and_then(Value::as_str).map(String::from);
    let cover = v
        .get("images")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str);
    let mut tracks = Vec::new();
    match kind {
        "track" => {
            if let Some(d) = track_draft(v, cover) {
                tracks.push(d);
            }
        }
        "album" => {
            if let Some(items) = v
                .get("tracks")
                .and_then(|t| t.get("items"))
                .and_then(Value::as_array)
            {
                for it in items.iter().take(MAX_PLAYLIST_IMPORT) {
                    if let Some(d) = track_draft(it, cover) {
                        tracks.push(d);
                    }
                }
            }
        }
        "playlist" => {
            if let Some(items) = v
                .get("tracks")
                .and_then(|t| t.get("items"))
                .and_then(Value::as_array)
            {
                for it in items.iter().take(MAX_PLAYLIST_IMPORT) {
                    if let Some(tr) = it.get("track")
                        && let Some(d) = track_draft(tr, cover)
                    {
                        tracks.push(d);
                    }
                }
            }
        }
        _ => {}
    }
    (name, tracks)
}

pub fn parse_spotify_embed_html(
    kind: &str,
    id: &str,
    html: &str,
) -> Option<(Option<String>, Vec<TrackDraft>)> {
    let marker = "id=\"__NEXT_DATA__\"";
    let start = html.find(marker)?;
    let gt = html[start..].find('>')? + start + 1;
    let end = html[gt..].find("</script>")? + gt;
    let data: Value = serde_json::from_str(html[gt..end].trim()).ok()?;
    let entity = data
        .get("props")?
        .get("pageProps")?
        .get("state")?
        .get("data")?
        .get("entity")?;
    let name = entity
        .get("name")
        .or_else(|| entity.get("title"))
        .and_then(Value::as_str)
        .map(String::from);
    let cover = entity
        .get("visualIdentity")
        .and_then(|v| v.get("image"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|i| i.get("url"))
        .and_then(Value::as_str)
        .or_else(|| {
            entity
                .get("coverArt")
                .and_then(|c| c.get("sources"))
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|i| i.get("url"))
                .and_then(Value::as_str)
        });
    let mut tracks = Vec::new();
    if let Some(list) = entity.get("trackList").and_then(Value::as_array) {
        for item in list.iter().take(MAX_PLAYLIST_IMPORT) {
            let Some(title) = item.get("title").and_then(Value::as_str).map(str::trim) else {
                continue;
            };
            if title.is_empty() {
                continue;
            }
            let artist = item
                .get("subtitle")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .replace('\u{00a0}', " ")
                .trim()
                .to_string();
            let duration_ms = item.get("duration").and_then(Value::as_i64).unwrap_or(0);
            let uri = item.get("uri").and_then(Value::as_str).unwrap_or_default();
            let source_url = if let Some(tid) = uri.strip_prefix("spotify:track:") {
                format!("https://open.spotify.com/track/{tid}")
            } else {
                format!("https://open.spotify.com/{kind}/{id}")
            };
            let q = if artist.is_empty() {
                format!("ytsearch1:{title} audio")
            } else {
                format!("ytsearch1:{artist} - {title} audio")
            };
            tracks.push(TrackDraft {
                title: title.chars().take(200).collect(),
                artist: artist.chars().take(120).collect(),
                duration_ms,
                source: "spotify".into(),
                source_url,
                resolved_query: q,
                thumbnail_url: cover.map(String::from),
            });
        }
    }
    Some((name, tracks))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_input_parses_all_sources() {
        assert!(matches!(
            classify_input(
                "https://open.spotify.com/track/4cOdK2wGLETKBW3PvgPWqT",
                "auto"
            ),
            ClassifiedInput::Spotify { .. }
        ));
        assert!(matches!(
            classify_input("https://music.youtube.com/watch?v=dQw4w9WgXcQ", "auto"),
            ClassifiedInput::YouTubeMusicUrl(_)
        ));
        assert!(matches!(
            classify_input("https://soundcloud.com/artist/song", "auto"),
            ClassifiedInput::SoundCloudUrl(_)
        ));
        assert_eq!(
            classify_input("hello world", "sc"),
            ClassifiedInput::Search {
                query: "hello world".into(),
                source: "soundcloud".into(),
            }
        );
    }
}
