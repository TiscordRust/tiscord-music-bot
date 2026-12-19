//! 100% Pure-Rust Media Resolver & Extractor (zero Python, zero `yt-dlp`, zero `ffmpeg`).
//!
//! Tailored specifically for Tiscord's Interactive Music Bot:
//! - **YouTube & YouTube Music**: Native InnerTube JSON API (`youtubei/v1/search`,
//!   `youtubei/v1/browse`, `youtubei/v1/player`) with multi-client audio profile fallback
//!   (`ANDROID_VR` → `ANDROID` → `IOS` → `TVHTML5_SIMPLY_EMBEDDED_PLAYER` → watch HTML →
//!   optional Invidious/Piped instances).
//! - **SoundCloud**: Native API v2 (`search/tracks`, `resolve`, progressive/HLS transcodings)
//!   with automatic JS-bundle `client_id` discovery & refresh on 401/403.
//! - **Spotify → YouTube Matching**: Muse-style candidate scoring (title/artist token overlap,
//!   duration proximity, official audio/topic boost, cover/karaoke/slowed penalty).
//! - **Direct Audio URLs**: SSRF-safe validation via `crate::unfurl::is_public_ip`.

use std::{
    collections::HashSet,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use futures_util::StreamExt;
use reqwest::{Client, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{io::AsyncWriteExt, sync::Mutex};
use url::Url;

use crate::{
    engine::TrackDraft,
    error::{ApiError, ApiResult},
    now,
    unfurl::is_public_ip,
};

const MAX_AUDIO_DOWNLOAD_BYTES: u64 = 60 * 1024 * 1024; // 60 MiB
const MAX_PLAYLIST_ITEMS: usize = 100;
const SC_CLIENT_ID_TTL_SECS: i64 = 6 * 3600;

struct InnertubeProfile {
    name: &'static str,
    client_name: &'static str,
    client_version: &'static str,
    client_id_header: &'static str,
    user_agent: &'static str,
    extra_client_json: &'static str,
    origin: Option<&'static str>,
}

const PLAYER_PROFILES: &[InnertubeProfile] = &[
    InnertubeProfile {
        name: "ANDROID",
        client_name: "ANDROID",
        client_version: "20.10.38",
        client_id_header: "3",
        user_agent: "com.google.android.youtube/20.10.38 (Linux; U; Android 15) gzip",
        extra_client_json: r#","androidSdkVersion":35,"osName":"Android","osVersion":"15","hl":"en","gl":"US""#,
        origin: None,
    },
    InnertubeProfile {
        name: "IOS",
        client_name: "IOS",
        client_version: "20.10.4",
        client_id_header: "5",
        user_agent: "com.google.ios.youtube/20.10.4 (iPhone16,2; U; CPU iOS 18_3_2 like Mac OS X;)",
        extra_client_json: r#","deviceMake":"Apple","deviceModel":"iPhone16,2","osName":"iPhone","osVersion":"18.3.2.22D82","hl":"en","gl":"US""#,
        origin: None,
    },
    InnertubeProfile {
        name: "ANDROID_VR",
        client_name: "ANDROID_VR",
        client_version: "1.61.48",
        client_id_header: "28",
        user_agent: "com.google.android.apps.youtube.vr.oculus/1.61.48 (Linux; U; Android 12L; eureka-user Build/SQ3A.220605.009.A1) gzip",
        extra_client_json: r#","androidSdkVersion":32,"osName":"Android","osVersion":"12L","hl":"en","gl":"US""#,
        origin: None,
    },
    InnertubeProfile {
        name: "TVHTML5_SIMPLY_EMBEDDED_PLAYER",
        client_name: "TVHTML5_SIMPLY_EMBEDDED_PLAYER",
        client_version: "2.0",
        client_id_header: "85",
        user_agent: "Mozilla/5.0 (ChromiumStylePlatform) Cobalt/Version",
        extra_client_json: r#","hl":"en","gl":"US""#,
        origin: Some("https://www.youtube.com"),
    },
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtistProfile {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub subtitle: String,
    pub source: String, // "ytmusic" | "soundcloud"
    #[serde(default)]
    pub thumbnail_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ResolvedStream {
    pub url: String,
    pub ext: String,
    pub webpage_url: String,
    pub user_agent: Option<String>,
    pub origin: Option<String>,
    pub referer: Option<String>,
    pub content_length: Option<u64>,
    pub is_hls: bool,
    /// Actual metadata of the matched track (populated when fallback/search matched a track).
    pub matched_source: Option<String>,
    pub matched_title: Option<String>,
    pub matched_artist: Option<String>,
    pub matched_duration_ms: Option<i64>,
    pub matched_thumbnail: Option<String>,
}

impl ResolvedStream {
    fn direct(url: String, ext: String, webpage_url: String) -> Self {
        Self {
            url,
            ext,
            webpage_url,
            user_agent: None,
            origin: None,
            referer: None,
            content_length: None,
            is_hls: false,
            matched_source: None,
            matched_title: None,
            matched_artist: None,
            matched_duration_ms: None,
            matched_thumbnail: None,
        }
    }

    fn with_match(mut self, draft: &TrackDraft) -> Self {
        self.matched_source = Some(draft.source.clone());
        self.matched_title = Some(draft.title.clone());
        self.matched_artist = Some(draft.artist.clone());
        if draft.duration_ms > 0 {
            self.matched_duration_ms = Some(draft.duration_ms);
        }
        self.matched_thumbnail = draft.thumbnail_url.clone();
        self
    }
}

fn apply_stream_headers(
    mut req: reqwest::RequestBuilder,
    stream: &ResolvedStream,
) -> reqwest::RequestBuilder {
    if let Some(ref ua) = stream.user_agent {
        req = req.header(header::USER_AGENT, ua);
    }
    if let Some(ref origin) = stream.origin {
        req = req.header(header::ORIGIN, origin);
    }
    if let Some(ref referer) = stream.referer {
        req = req.header(header::REFERER, referer);
    }
    req
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CookieStats {
    pub configured: bool,
    pub cookie_count: usize,
    pub byte_len: usize,
    pub auth_keys: Vec<String>,
    pub looks_authenticated: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CookieEntry {
    pub id: String,
    pub label: String,
    pub value: String,
}

#[derive(Clone, Debug, Default)]
struct CookieHealth {
    ok_count: u64,
    fail_count: u64,
    last_ok_at: Option<i64>,
    last_fail_at: Option<i64>,
    last_error: Option<String>,
    cooldown_until: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct CookieHealthView {
    pub state: String, // "healthy" | "cooldown" | "untested"
    pub ok_count: u64,
    pub fail_count: u64,
    pub last_ok_at: Option<i64>,
    pub last_fail_at: Option<i64>,
    pub cooldown_secs_left: i64,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CookieEntryView {
    pub id: String,
    pub label: String,
    pub stats: CookieStats,
    pub health: CookieHealthView,
}

const MAX_COOKIE_POOL_SIZE: usize = 20;

fn make_cookie_id(index: usize, value: &str) -> String {
    let mut h = Sha256::new();
    h.update(index.to_string().as_bytes());
    h.update(b":");
    h.update(value.as_bytes());
    let hex: String = h
        .finalize()
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("ck_{hex}")
}

/// Parses either:
/// - a JSON array of `CookieEntry` objects (`[{"id":"...","label":"...","value":"..."}]`)
/// - multiple cookies separated by a standalone `---` line
/// - or a single raw `Cookie:` header / Netscape `cookies.txt` export.
pub fn parse_cookie_pool(raw: &str) -> Vec<CookieEntry> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.starts_with('[')
        && let Ok(parsed) = serde_json::from_str::<Vec<CookieEntry>>(trimmed)
    {
        let mut out = Vec::new();
        for (idx, item) in parsed.into_iter().take(MAX_COOKIE_POOL_SIZE).enumerate() {
            let norm = normalize_cookie_input(&item.value);
            if norm.is_empty() {
                continue;
            }
            let id = if item.id.trim().is_empty() {
                make_cookie_id(idx, &norm)
            } else {
                item.id.trim().chars().take(32).collect()
            };
            let label = if item.label.trim().is_empty() {
                format!("Cookie {}", idx + 1)
            } else {
                item.label.trim().chars().take(48).collect()
            };
            out.push(CookieEntry {
                id,
                label,
                value: norm,
            });
        }
        return out;
    }

    // Split on lines that are exactly "---" so operators can paste multiple cookies at once.
    let mut sections: Vec<String> = Vec::new();
    let mut cur = Vec::new();
    for line in trimmed.lines() {
        if line.trim() == "---" {
            if !cur.is_empty() {
                sections.push(cur.join("\n"));
                cur.clear();
            }
        } else {
            cur.push(line);
        }
    }
    if !cur.is_empty() {
        sections.push(cur.join("\n"));
    }

    let mut out = Vec::new();
    for (idx, sec) in sections.into_iter().take(MAX_COOKIE_POOL_SIZE).enumerate() {
        let norm = normalize_cookie_input(&sec);
        if norm.is_empty() {
            continue;
        }
        let id = make_cookie_id(idx, &norm);
        out.push(CookieEntry {
            id,
            label: if idx == 0 {
                "Primary Cookie".to_string()
            } else {
                format!("Backup Cookie {}", idx + 1)
            },
            value: norm,
        });
    }
    out
}

pub fn serialize_cookie_pool(entries: &[CookieEntry]) -> String {
    if entries.is_empty() {
        return String::new();
    }
    serde_json::to_string(entries).unwrap_or_default()
}

fn classify_cookie_failure(http_status: Option<u16>, reason: Option<&str>) -> Option<i64> {
    if let Some(code) = http_status {
        match code {
            429 => return Some(120),
            401 | 403 => return Some(180),
            _ => {}
        }
    }
    if let Some(r) = reason {
        let lower = r.to_ascii_lowercase();
        if lower.contains("not a bot")
            || lower.contains("login_required")
            || lower.contains("sign in")
            || lower.contains("confirm your age")
            || lower.contains("bot")
            || lower.contains("too many requests")
            || lower.contains("rate limit")
        {
            return Some(300);
        }
    }
    None
}

/// Converts either a raw `Cookie:` header value or a Netscape `cookies.txt` export
/// into a safe single-line HTTP `Cookie` header string (filtering to YouTube/Google
/// domains when parsing Netscape format).
pub fn normalize_cookie_input(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    // Strip leading "Cookie:" header prefix if pasted directly from DevTools.
    let without_prefix = trimmed
        .strip_prefix("Cookie:")
        .or_else(|| trimmed.strip_prefix("cookie:"))
        .map(str::trim)
        .unwrap_or(trimmed);

    // Detect Netscape cookies.txt (tab-separated 7-column lines or header comment).
    let looks_netscape = without_prefix.contains("# Netscape HTTP Cookie File")
        || without_prefix.contains("# HTTP Cookie File")
        || without_prefix
            .lines()
            .any(|l| !l.trim_start().starts_with('#') && l.split('\t').count() >= 7);

    if looks_netscape {
        let mut seen = HashSet::new();
        let mut pairs = Vec::new();
        for line in without_prefix.lines() {
            let line = line.trim();
            let line = if let Some(rest) = line.strip_prefix("#HttpOnly_") {
                rest
            } else if line.is_empty() || line.starts_with('#') {
                continue;
            } else {
                line
            };
            let cols: Vec<&str> = line.split('\t').collect();
            if cols.len() < 7 {
                continue;
            }
            let domain = cols[0].trim().to_ascii_lowercase();
            if !domain.is_empty()
                && !domain.contains("youtube.com")
                && !domain.contains("google.com")
                && !domain.contains("youtu.be")
                && !domain.contains("ytimg.com")
            {
                continue;
            }
            let name = cols[5].trim();
            let value = cols[6].trim();
            if name.is_empty()
                || name.chars().any(|c| c.is_control() || c == '=' || c == ';')
                || value.chars().any(|c| c.is_control() || c == ';')
            {
                continue;
            }
            if seen.insert(name.to_string()) {
                pairs.push(format!("{name}={value}"));
            }
        }
        return pairs.join("; ");
    }

    // Raw header format: collapse stray line breaks safely.
    without_prefix
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect::<Vec<_>>()
        .join("; ")
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_string()
}

pub fn inspect_cookie_stats(cookie: Option<&str>) -> CookieStats {
    let Some(raw) = cookie.map(str::trim).filter(|s| !s.is_empty()) else {
        return CookieStats::default();
    };
    const KNOWN_AUTH: &[&str] = &[
        "SID",
        "HSID",
        "SSID",
        "APISID",
        "SAPISID",
        "__Secure-1PSID",
        "__Secure-3PSID",
        "__Secure-1PAPISID",
        "__Secure-3PAPISID",
        "__Secure-1PSIDTS",
        "__Secure-3PSIDTS",
        "LOGIN_INFO",
    ];
    let mut count = 0usize;
    let mut auth_keys = Vec::new();
    for part in raw.split(';') {
        if let Some((name, val)) = part.trim().split_once('=') {
            let n = name.trim();
            if !n.is_empty() && !val.trim().is_empty() {
                count += 1;
                if KNOWN_AUTH.contains(&n) && !auth_keys.iter().any(|k| k == n) {
                    auth_keys.push(n.to_string());
                }
            }
        }
    }
    let looks_authenticated = auth_keys.iter().any(|k| {
        matches!(
            k.as_str(),
            "SAPISID" | "__Secure-3PAPISID" | "__Secure-1PSID" | "__Secure-3PSID" | "LOGIN_INFO"
        )
    });
    CookieStats {
        configured: true,
        cookie_count: count,
        byte_len: raw.len(),
        auth_keys,
        looks_authenticated,
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ProxyInfo {
    pub configured: bool,
    pub scheme: String,
    pub endpoint_redacted: String,
    pub has_auth: bool,
    pub remote_dns: bool,
}

/// Validates an outbound HTTP/HTTPS/SOCKS proxy URL for the music bot.
/// Accepts `http://`, `https://`, `socks4://`, `socks4a://`, `socks5://`, `socks5h://`.
pub fn validate_proxy_url(raw: &str) -> ApiResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(ApiError::BadRequest(
            "proxy URL cannot contain whitespace or control characters",
        ));
    }
    let parsed = Url::parse(trimmed).map_err(|_| {
        ApiError::BadRequest(
            "invalid proxy URL (use e.g. socks5h://127.0.0.1:1080 or http://user:pass@host:port)",
        )
    })?;
    let scheme = parsed.scheme().to_ascii_lowercase();
    if !matches!(
        scheme.as_str(),
        "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h"
    ) {
        return Err(ApiError::BadRequest(
            "unsupported proxy scheme (allowed: http, https, socks4, socks4a, socks5, socks5h)",
        ));
    }
    if parsed.host_str().is_none_or(|h| h.is_empty()) {
        return Err(ApiError::BadRequest("proxy URL must include a host"));
    }
    // Verify reqwest accepts the proxy format too.
    reqwest::Proxy::all(trimmed).map_err(|_| ApiError::BadRequest("invalid proxy URL format"))?;
    Ok(trimmed.to_string())
}

pub fn redact_proxy_url(raw: &str) -> String {
    let Ok(parsed) = Url::parse(raw.trim()) else {
        return "(invalid)".into();
    };
    let scheme = parsed.scheme();
    let host = parsed.host_str().unwrap_or("");
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    let auth = if !parsed.username().is_empty() || parsed.password().is_some() {
        "***@"
    } else {
        ""
    };
    format!("{scheme}://{auth}{host}{port}")
}

pub fn parse_proxy_info(raw: Option<&str>) -> ProxyInfo {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return ProxyInfo::default();
    };
    let Ok(parsed) = Url::parse(s) else {
        return ProxyInfo::default();
    };
    let scheme = parsed.scheme().to_ascii_lowercase();
    let has_auth = !parsed.username().is_empty() || parsed.password().is_some();
    let remote_dns = matches!(scheme.as_str(), "http" | "https" | "socks4a" | "socks5h");
    ProxyInfo {
        configured: true,
        scheme,
        endpoint_redacted: redact_proxy_url(s),
        has_auth,
        remote_dns,
    }
}

pub fn build_outbound_client(
    timeout_secs: u64,
    user_agent: &str,
    proxy_url: Option<&str>,
) -> ApiResult<Client> {
    let mut builder = Client::builder()
        .use_preconfigured_tls(crate::config::outbound_tls_config())
        .timeout(Duration::from_secs(timeout_secs))
        .user_agent(user_agent);
    if let Some(p) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        let proxy =
            reqwest::Proxy::all(p).map_err(|_| ApiError::BadRequest("invalid proxy URL format"))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| ApiError::Internal(format!("failed to build HTTP client: {e}")))
}

#[derive(Clone, Default)]
struct ResolverConfig {
    sc_client_id_override: Option<String>,
    yt_cookies: Vec<CookieEntry>,
    proxy_url: Option<String>,
    invidious_instances: Vec<String>,
    piped_instances: Vec<String>,
    ytdlp_sidecar_url: Option<String>,
    ytdlp_sidecar_token: Option<String>,
}

const RESOLVER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36";

#[derive(Clone)]
pub struct NativeResolver {
    http: Arc<std::sync::RwLock<Client>>,
    sidecar_http: Client,
    sc_client_id: Arc<Mutex<Option<(String, i64)>>>,
    cfg: Arc<std::sync::RwLock<ResolverConfig>>,
    cookie_health: Arc<std::sync::RwLock<std::collections::HashMap<String, CookieHealth>>>,
}

fn build_sidecar_client() -> Client {
    Client::builder()
        .use_preconfigured_tls(crate::config::outbound_tls_config())
        .no_proxy()
        .timeout(Duration::from_secs(95))
        .connect_timeout(Duration::from_secs(8))
        .user_agent("TiscordServer/sidecar-client")
        .build()
        .expect("sidecar reqwest client")
}

pub fn normalize_sidecar_url(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let parsed = Url::parse(trimmed).map_err(|_| "invalid sidecar URL")?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err("sidecar URL must use http:// or https:// with a valid host");
    }
    Ok(trimmed.to_string())
}

impl NativeResolver {
    pub fn from_env() -> Self {
        let split_env = |key: &str| -> Vec<String> {
            std::env::var(key)
                .ok()
                .unwrap_or_default()
                .split([',', '\n'])
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| s.starts_with("https://") || s.starts_with("http://"))
                .collect()
        };
        let sc_override = std::env::var("SOUNDCLOUD_CLIENT_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let yt_cookies = std::env::var("TISCORD_YOUTUBE_COOKIE")
            .ok()
            .map(|s| parse_cookie_pool(&s))
            .unwrap_or_default();
        let proxy_url = std::env::var("TISCORD_MUSIC_PROXY")
            .ok()
            .and_then(|s| validate_proxy_url(&s).ok())
            .filter(|s| !s.is_empty());
        let ytdlp_sidecar_url = std::env::var("TISCORD_YTDLP_SIDECAR_URL")
            .ok()
            .and_then(|s| normalize_sidecar_url(&s).ok())
            .filter(|s| !s.is_empty());
        let ytdlp_sidecar_token = std::env::var("TISCORD_YTDLP_SIDECAR_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let http =
            build_outbound_client(20, RESOLVER_UA, proxy_url.as_deref()).unwrap_or_else(|_| {
                build_outbound_client(20, RESOLVER_UA, None)
                    .expect("native resolver reqwest client")
            });
        Self {
            http: Arc::new(std::sync::RwLock::new(http)),
            sidecar_http: build_sidecar_client(),
            sc_client_id: Arc::new(Mutex::new(None)),
            cfg: Arc::new(std::sync::RwLock::new(ResolverConfig {
                sc_client_id_override: sc_override,
                yt_cookies,
                proxy_url,
                invidious_instances: split_env("TISCORD_INVIDIOUS_INSTANCES"),
                piped_instances: split_env("TISCORD_PIPED_INSTANCES"),
                ytdlp_sidecar_url,
                ytdlp_sidecar_token,
            })),
            cookie_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        }
    }

    pub fn apply_sidecar_config(&self, url: Option<String>, token: Option<String>) {
        let norm_url = url
            .and_then(|s| normalize_sidecar_url(&s).ok())
            .filter(|s| !s.is_empty());
        let norm_token = token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let mut guard = self.cfg.write().unwrap_or_else(|e| e.into_inner());
        guard.ytdlp_sidecar_url = norm_url;
        guard.ytdlp_sidecar_token = norm_token;
    }

    pub fn sidecar_info(&self) -> Value {
        let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
        json!({
            "configured": guard.ytdlp_sidecar_url.is_some(),
            "url": guard.ytdlp_sidecar_url,
            "token_set": guard.ytdlp_sidecar_token.is_some(),
        })
    }

    pub async fn test_sidecar(&self) -> Value {
        let (url, token) = {
            let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
            (
                guard.ytdlp_sidecar_url.clone(),
                guard.ytdlp_sidecar_token.clone(),
            )
        };
        let Some(base) = url else {
            return json!({
                "ok": false,
                "configured": false,
                "error": "TISCORD_YTDLP_SIDECAR_URL is not configured",
            });
        };
        let t0 = std::time::Instant::now();
        let mut req = self.sidecar_http.get(format!("{base}/healthz"));
        if let Some(tok) = token {
            req = req.bearer_auth(tok);
        }
        match req.timeout(Duration::from_secs(8)).send().await {
            Ok(resp) => {
                let code = resp.status().as_u16();
                let body = resp.json::<Value>().await.unwrap_or(Value::Null);
                json!({
                    "ok": (200..300).contains(&code) && body["ok"].as_bool().unwrap_or(false),
                    "configured": true,
                    "url": base,
                    "http_status": code,
                    "latency_ms": t0.elapsed().as_millis() as u64,
                    "health": body,
                })
            }
            Err(e) => json!({
                "ok": false,
                "configured": true,
                "url": base,
                "latency_ms": t0.elapsed().as_millis() as u64,
                "error": format!("Sidecar unreachable: {e}"),
            }),
        }
    }

    /// Downloads a YouTube video's audio via the optional `yt-dlp` + `bgutil` sidecar,
    /// rotating through Tiscord's Cookie Pool (and anonymous fallback) on cookie errors.
    /// Returns `None` when the sidecar is not configured.
    pub async fn download_youtube_via_sidecar(
        &self,
        video_id: &str,
        cache_dir: &Path,
        key: &str,
    ) -> Option<ApiResult<(PathBuf, ResolvedStream)>> {
        let (base_url, token, proxy_url) = {
            let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
            (
                guard.ytdlp_sidecar_url.clone()?,
                guard.ytdlp_sidecar_token.clone(),
                guard.proxy_url.clone(),
            )
        };
        let webpage = format!("https://www.youtube.com/watch?v={video_id}");
        let mut attempts: Vec<Option<CookieEntry>> = self
            .ordered_cookie_candidates()
            .into_iter()
            .map(Some)
            .collect();
        attempts.push(None);

        let mut last_err = String::from("sidecar download failed");
        for candidate in attempts {
            let cookie_header = candidate.as_ref().map(|c| c.value.as_str());
            let mut req = self
                .sidecar_http
                .post(format!("{base_url}/download"))
                .json(&json!({
                    "video_id": video_id,
                    "proxy_url": proxy_url,
                    "cookie_header": cookie_header,
                }));
            if let Some(ref tok) = token {
                req = req.bearer_auth(tok);
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    tracing::warn!(err = %e, "yt-dlp sidecar request failed");
                    return Some(Err(ApiError::BadRequestMsg(format!(
                        "yt-dlp sidecar unreachable: {e}"
                    ))));
                }
            };
            let status = resp.status();
            if !status.is_success() {
                let code = status.as_u16();
                let j = resp.json::<Value>().await.unwrap_or(Value::Null);
                let msg = j
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("sidecar error")
                    .to_string();
                let ck_err = j
                    .get("cookie_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                last_err = format!("sidecar HTTP {code}: {msg}");
                tracing::warn!(video_id, status = code, err = %msg, "yt-dlp sidecar returned error");
                if let Some(ref c) = candidate
                    && (ck_err || matches!(code, 401 | 403 | 429))
                {
                    let cd = classify_cookie_failure(Some(code), Some(&msg)).unwrap_or(180);
                    self.mark_cookie_fail(&c.id, last_err.clone(), cd);
                    continue;
                }
                if candidate.is_some() && ck_err {
                    continue;
                }
                return Some(Err(ApiError::BadRequestMsg(last_err)));
            }

            let ext = resp
                .headers()
                .get("x-audio-ext")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| matches!(s.as_str(), "webm" | "m4a" | "opus" | "ogg" | "mp3" | "mp4"))
                .unwrap_or_else(|| "webm".to_string());
            let final_path = cache_dir.join(format!("{key}.{ext}"));
            let part_path = cache_dir.join(format!("{key}.{ext}.part"));

            let mut file = match tokio::fs::File::create(&part_path).await {
                Ok(f) => f,
                Err(e) => {
                    return Some(Err(ApiError::Internal(format!(
                        "create cache file failed: {e}"
                    ))));
                }
            };
            let mut total = 0u64;
            let mut body = resp.bytes_stream();
            while let Some(chunk) = body.next().await {
                let bytes = match chunk {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tokio::fs::remove_file(&part_path).await;
                        return Some(Err(ApiError::Internal(format!(
                            "sidecar stream read error: {e}"
                        ))));
                    }
                };
                total += bytes.len() as u64;
                if total > MAX_AUDIO_DOWNLOAD_BYTES {
                    drop(file);
                    let _ = tokio::fs::remove_file(&part_path).await;
                    return Some(Err(ApiError::BadRequest(
                        "audio stream exceeded 60 MB limit",
                    )));
                }
                if let Err(e) = file.write_all(&bytes).await {
                    drop(file);
                    let _ = tokio::fs::remove_file(&part_path).await;
                    return Some(Err(ApiError::Internal(format!("cache write error: {e}"))));
                }
            }
            if let Err(e) = file.flush().await {
                let _ = tokio::fs::remove_file(&part_path).await;
                return Some(Err(ApiError::Internal(format!("cache flush error: {e}"))));
            }
            drop(file);
            if total == 0 {
                let _ = tokio::fs::remove_file(&part_path).await;
                last_err = "sidecar returned empty audio stream".to_string();
                continue;
            }
            if let Err(e) = tokio::fs::rename(&part_path, &final_path).await {
                return Some(Err(ApiError::Internal(format!(
                    "cache finalize failed: {e}"
                ))));
            }
            if let Some(ref c) = candidate {
                self.mark_cookie_ok(&c.id);
            }
            return Some(Ok((
                final_path,
                ResolvedStream::direct(webpage.clone(), ext, webpage),
            )));
        }
        Some(Err(ApiError::BadRequestMsg(last_err)))
    }

    pub fn client(&self) -> Client {
        self.http.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn apply_config(
        &self,
        sc_client_id_override: Option<String>,
        yt_cookie: Option<String>,
        proxy_url: Option<String>,
        invidious_instances: Vec<String>,
        piped_instances: Vec<String>,
    ) {
        let yt_cookies = yt_cookie.map(|s| parse_cookie_pool(&s)).unwrap_or_default();
        let norm_sc = sc_client_id_override
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let norm_proxy = proxy_url
            .and_then(|s| validate_proxy_url(&s).ok())
            .filter(|s| !s.is_empty());
        let norm_urls = |urls: Vec<String>| -> Vec<String> {
            urls.into_iter()
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| s.starts_with("https://") || s.starts_with("http://"))
                .collect()
        };
        let keep_ids: HashSet<String> = yt_cookies.iter().map(|c| c.id.clone()).collect();
        let proxy_changed = {
            let mut guard = self.cfg.write().unwrap_or_else(|e| e.into_inner());
            let changed = guard.proxy_url != norm_proxy;
            guard.sc_client_id_override = norm_sc;
            guard.yt_cookies = yt_cookies;
            guard.proxy_url = norm_proxy.clone();
            guard.invidious_instances = norm_urls(invidious_instances);
            guard.piped_instances = norm_urls(piped_instances);
            changed
        };
        self.cookie_health
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|k, _| keep_ids.contains(k));
        if proxy_changed
            && let Ok(new_client) = build_outbound_client(20, RESOLVER_UA, norm_proxy.as_deref())
        {
            *self.http.write().unwrap_or_else(|e| e.into_inner()) = new_client;
        }
    }

    pub fn has_proxy(&self) -> bool {
        self.cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .proxy_url
            .is_some()
    }

    pub fn proxy_info(&self) -> ProxyInfo {
        let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
        parse_proxy_info(guard.proxy_url.as_deref())
    }

    pub fn has_yt_cookie(&self) -> bool {
        !self
            .cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .yt_cookies
            .is_empty()
    }

    pub fn cookie_stats(&self) -> CookieStats {
        let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
        if guard.yt_cookies.is_empty() {
            return CookieStats::default();
        }
        let mut total_cookies = 0usize;
        let mut total_bytes = 0usize;
        let mut auth_keys: Vec<String> = Vec::new();
        let mut looks_auth = false;
        for c in &guard.yt_cookies {
            let st = inspect_cookie_stats(Some(&c.value));
            total_cookies += st.cookie_count;
            total_bytes += st.byte_len;
            if st.looks_authenticated {
                looks_auth = true;
            }
            for k in st.auth_keys {
                if !auth_keys.iter().any(|x| x == &k) {
                    auth_keys.push(k);
                }
            }
        }
        CookieStats {
            configured: true,
            cookie_count: total_cookies,
            byte_len: total_bytes,
            auth_keys,
            looks_authenticated: looks_auth,
        }
    }

    pub fn cookie_pool_views(&self) -> Vec<CookieEntryView> {
        let entries = self
            .cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .yt_cookies
            .clone();
        let health_map = self.cookie_health.read().unwrap_or_else(|e| e.into_inner());
        let ts = now();
        entries
            .into_iter()
            .map(|entry| {
                let stats = inspect_cookie_stats(Some(&entry.value));
                let h = health_map.get(&entry.id);
                let (state, cooldown_left) = match h {
                    Some(x) if x.cooldown_until > ts => ("cooldown", x.cooldown_until - ts),
                    Some(x) if x.ok_count > 0 => ("healthy", 0),
                    _ => ("untested", 0),
                };
                CookieEntryView {
                    id: entry.id,
                    label: entry.label,
                    stats,
                    health: CookieHealthView {
                        state: state.to_string(),
                        ok_count: h.map(|x| x.ok_count).unwrap_or(0),
                        fail_count: h.map(|x| x.fail_count).unwrap_or(0),
                        last_ok_at: h.and_then(|x| x.last_ok_at),
                        last_fail_at: h.and_then(|x| x.last_fail_at),
                        cooldown_secs_left: cooldown_left,
                        last_error: h.and_then(|x| x.last_error.clone()),
                    },
                }
            })
            .collect()
    }

    pub fn reset_cookie_health(&self, id: &str) {
        self.cookie_health
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    fn mark_cookie_ok(&self, id: &str) {
        let mut map = self
            .cookie_health
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(id.to_string()).or_default();
        entry.ok_count += 1;
        entry.last_ok_at = Some(now());
        entry.cooldown_until = 0;
        entry.last_error = None;
    }

    fn mark_cookie_fail(&self, id: &str, err: String, cooldown_secs: i64) {
        let ts = now();
        let mut map = self
            .cookie_health
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(id.to_string()).or_default();
        entry.fail_count += 1;
        entry.last_fail_at = Some(ts);
        entry.last_error = Some(err.chars().take(180).collect());
        if cooldown_secs > 0 {
            let mult = (entry.fail_count.min(4)) as i64;
            let dur = (cooldown_secs * mult).min(1800);
            entry.cooldown_until = ts + dur;
        }
    }

    fn ordered_cookie_candidates(&self) -> Vec<CookieEntry> {
        let entries = self
            .cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .yt_cookies
            .clone();
        if entries.is_empty() {
            return Vec::new();
        }
        let health_map = self.cookie_health.read().unwrap_or_else(|e| e.into_inner());
        let ts = now();
        let mut healthy = Vec::new();
        let mut cooling: Vec<(i64, CookieEntry)> = Vec::new();
        for e in entries {
            let until = health_map.get(&e.id).map(|h| h.cooldown_until).unwrap_or(0);
            if until > ts {
                cooling.push((until, e));
            } else {
                healthy.push(e);
            }
        }
        cooling.sort_by_key(|(until, _)| *until);
        healthy.extend(cooling.into_iter().map(|(_, e)| e));
        healthy
    }

    pub fn has_sc_override(&self) -> bool {
        self.cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .sc_client_id_override
            .is_some()
    }

    #[allow(dead_code)]
    pub fn fallback_counts(&self) -> (usize, usize) {
        let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
        (guard.invidious_instances.len(), guard.piped_instances.len())
    }

    pub fn fallback_lists(&self) -> (Vec<String>, Vec<String>) {
        let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
        (
            guard.invidious_instances.clone(),
            guard.piped_instances.clone(),
        )
    }

    pub async fn refresh_soundcloud_client_id(&self) -> ApiResult<bool> {
        *self.sc_client_id.lock().await = None;
        if self.has_sc_override() {
            return Ok(true);
        }
        self.get_soundcloud_client_id(true).await?;
        Ok(true)
    }

    // ---------- Verified Artist Search & Multi-Artist Radio ----------

    pub async fn search_artists(&self, query: &str, limit: usize) -> ApiResult<Vec<ArtistProfile>> {
        let q = query.trim();
        if q.is_empty() {
            return Ok(vec![]);
        }
        let max = limit.clamp(1, 12);
        let mut out = Vec::new();
        if let Ok(yt) = self.search_ytmusic_artists(q, max).await {
            out.extend(yt);
        }
        if out.len() < max
            && let Ok(sc) = self.search_soundcloud_artists(q, max - out.len()).await
        {
            out.extend(sc);
        }
        Ok(out)
    }

    async fn search_ytmusic_artists(
        &self,
        query: &str,
        limit: usize,
    ) -> ApiResult<Vec<ArtistProfile>> {
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB_REMIX",
                    "clientVersion": "1.20250301.01.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "query": query,
            "params": "EgWKAQIgAWoKEAMQBBAJEAoQBQ%3D%3D" // Artists filter
        });
        let res = self
            .client()
            .post("https://music.youtube.com/youtubei/v1/search?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ORIGIN, "https://music.youtube.com")
            .header("X-YouTube-Client-Name", "67")
            .header("X-YouTube-Client-Version", "1.20250301.01.00")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("YT Music artist search failed: {e}")))?;
        if !res.status().is_success() {
            return Err(ApiError::BadRequest("YT Music artist search failed"));
        }
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("YT Music artist read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt)
            .map_err(|e| ApiError::Internal(format!("invalid YT Music artist JSON: {e}")))?;
        Ok(parse_ytmusic_artists_json(&val, limit))
    }

    async fn search_soundcloud_artists(
        &self,
        query: &str,
        limit: usize,
    ) -> ApiResult<Vec<ArtistProfile>> {
        let max = limit.clamp(1, 10);
        for attempt in 0..2 {
            let cid = self.get_soundcloud_client_id(attempt == 1).await?;
            let mut u = Url::parse("https://api-v2.soundcloud.com/search/users").unwrap();
            u.query_pairs_mut()
                .append_pair("q", query.trim())
                .append_pair("client_id", &cid)
                .append_pair("limit", &max.to_string());
            let res =
                self.client().get(u).send().await.map_err(|e| {
                    ApiError::Internal(format!("SoundCloud user search failed: {e}"))
                })?;
            if (res.status() == reqwest::StatusCode::UNAUTHORIZED
                || res.status() == reqwest::StatusCode::FORBIDDEN)
                && attempt == 0
                && !self.has_sc_override()
            {
                continue;
            }
            if !res.status().is_success() {
                return Err(ApiError::BadRequest("SoundCloud user search failed"));
            }
            let txt = res
                .text()
                .await
                .map_err(|e| ApiError::Internal(format!("SoundCloud user read error: {e}")))?;
            let val: Value = serde_json::from_str(&txt)
                .map_err(|e| ApiError::Internal(format!("invalid SoundCloud user JSON: {e}")))?;
            let list = val
                .get("collection")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|u| {
                            let id = u.get("id")?.as_i64()?.to_string();
                            let name = u.get("username")?.as_str()?.trim().to_string();
                            if name.is_empty() {
                                return None;
                            }
                            let followers = u
                                .get("followers_count")
                                .and_then(Value::as_i64)
                                .unwrap_or(0);
                            let subtitle = if followers > 0 {
                                format!("SoundCloud • {} followers", format_count(followers))
                            } else {
                                "SoundCloud artist".into()
                            };
                            let thumb = u
                                .get("avatar_url")
                                .and_then(Value::as_str)
                                .map(|s| s.replace("-large", "-t200x200"));
                            Some(ArtistProfile {
                                id,
                                name,
                                subtitle,
                                source: "soundcloud".into(),
                                thumbnail_url: thumb,
                            })
                        })
                        .take(max)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            return Ok(list);
        }
        Err(ApiError::BadRequest("SoundCloud artist search failed"))
    }

    pub async fn fetch_artist_tracks(
        &self,
        artist: &ArtistProfile,
        limit: usize,
    ) -> ApiResult<Vec<TrackDraft>> {
        let max = limit.clamp(1, 50);
        if artist.source == "soundcloud" {
            return self.fetch_soundcloud_artist_tracks(&artist.id, max).await;
        }

        // YT Music verified artist browse (`UC...`) -> extract Top songs shelf (or full playlist VLOLAK...).
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB_REMIX",
                    "clientVersion": "1.20250301.01.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "browseId": artist.id
        });
        if let Ok(res) = self
            .client()
            .post("https://music.youtube.com/youtubei/v1/browse?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ORIGIN, "https://music.youtube.com")
            .header("X-YouTube-Client-Name", "67")
            .header("X-YouTube-Client-Version", "1.20250301.01.00")
            .body(body.to_string())
            .send()
            .await
            && res.status().is_success()
            && let Ok(txt) = res.text().await
            && let Ok(val) = serde_json::from_str::<Value>(&txt)
        {
            let (playlist_bid, mut shelf_tracks) =
                parse_ytmusic_artist_top_songs(&val, &artist.name, max);
            if shelf_tracks.len() < max
                && let Some(pl_bid) = playlist_bid
                && let Ok(more) = self
                    .fetch_ytmusic_browse_playlist(&pl_bid, &artist.name, max)
                    .await
                && more.len() > shelf_tracks.len()
            {
                shelf_tracks = more;
            }
            if !shelf_tracks.is_empty() {
                shelf_tracks.truncate(max);
                return Ok(shelf_tracks);
            }
        }

        // Strict fallback: search YT Music and ONLY keep tracks whose artist matches exact artist name.
        let candidates = self.search_youtube(&artist.name, true, 15).await?;
        let filtered: Vec<TrackDraft> = candidates
            .into_iter()
            .filter(|t| artist_matches_exact(&artist.name, &t.artist))
            .take(max)
            .collect();
        Ok(filtered)
    }

    async fn fetch_ytmusic_browse_playlist(
        &self,
        browse_id: &str,
        artist_name: &str,
        limit: usize,
    ) -> ApiResult<Vec<TrackDraft>> {
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB_REMIX",
                    "clientVersion": "1.20250301.01.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "browseId": browse_id
        });
        let res = self
            .client()
            .post("https://music.youtube.com/youtubei/v1/browse?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ORIGIN, "https://music.youtube.com")
            .header("X-YouTube-Client-Name", "67")
            .header("X-YouTube-Client-Version", "1.20250301.01.00")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("YT Music artist playlist failed: {e}")))?;
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("YT Music artist playlist read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt).map_err(|e| {
            ApiError::Internal(format!("invalid YT Music artist playlist JSON: {e}"))
        })?;
        let (_, tracks) = parse_ytmusic_artist_top_songs(&val, artist_name, limit);
        Ok(tracks)
    }

    async fn fetch_soundcloud_artist_tracks(
        &self,
        user_id: &str,
        limit: usize,
    ) -> ApiResult<Vec<TrackDraft>> {
        let cid = self.get_soundcloud_client_id(false).await?;
        let mut u = Url::parse(&format!(
            "https://api-v2.soundcloud.com/users/{user_id}/tracks"
        ))
        .map_err(|_| ApiError::BadRequest("invalid SoundCloud artist ID"))?;
        u.query_pairs_mut()
            .append_pair("client_id", &cid)
            .append_pair("limit", &limit.min(50).to_string());
        let res = self
            .client()
            .get(u)
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("SoundCloud artist tracks failed: {e}")))?;
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("SoundCloud artist tracks read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt).map_err(|e| {
            ApiError::Internal(format!("invalid SoundCloud artist tracks JSON: {e}"))
        })?;
        let tracks = val
            .get("collection")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(draft_from_sc_track)
                    .take(limit)
                    .collect()
            })
            .unwrap_or_default();
        Ok(tracks)
    }

    // ---------- YouTube & YouTube Music Search / Playlists / Streams ----------

    pub async fn search_youtube(
        &self,
        query: &str,
        ytmusic: bool,
        limit: usize,
    ) -> ApiResult<Vec<TrackDraft>> {
        let q = query.trim();
        if q.is_empty() {
            return Ok(vec![]);
        }
        let max = limit.clamp(1, 15);
        if ytmusic
            && let Ok(list) = self.search_ytmusic_inner(q, max).await
            && !list.is_empty()
        {
            return Ok(list);
        }
        // Fallback to standard YouTube InnerTube search if WEB_REMIX fails.
        self.search_youtube_web(q, max, if ytmusic { "ytmusic" } else { "youtube" })
            .await
    }

    async fn search_youtube_web(
        &self,
        query: &str,
        limit: usize,
        source_tag: &str,
    ) -> ApiResult<Vec<TrackDraft>> {
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20250301.00.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "query": query,
            "params": "EgIQAQ%3D%3D" // Videos filter
        });
        let res = self
            .client()
            .post("https://www.youtube.com/youtubei/v1/search?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-YouTube-Client-Name", "1")
            .header("X-YouTube-Client-Version", "2.20250301.00.00")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("YouTube search failed: {e}")))?;
        if !res.status().is_success() {
            return Err(ApiError::BadRequestMsg(format!(
                "YouTube search returned HTTP {}",
                res.status().as_u16()
            )));
        }
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("YouTube search read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt)
            .map_err(|e| ApiError::Internal(format!("invalid YouTube search JSON: {e}")))?;
        Ok(parse_youtube_search_json(&val, limit, source_tag))
    }

    async fn search_ytmusic_inner(&self, query: &str, limit: usize) -> ApiResult<Vec<TrackDraft>> {
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB_REMIX",
                    "clientVersion": "1.20250301.01.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "query": query,
            "params": "EgWKAQIIAWoKEAMQBBAJEAoQBQ%3D%3D" // Songs filter
        });
        let res = self
            .client()
            .post("https://music.youtube.com/youtubei/v1/search?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ORIGIN, "https://music.youtube.com")
            .header("X-YouTube-Client-Name", "67")
            .header("X-YouTube-Client-Version", "1.20250301.01.00")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("YT Music search failed: {e}")))?;
        if !res.status().is_success() {
            return Err(ApiError::BadRequest("YT Music search failed"));
        }
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("YT Music read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt)
            .map_err(|e| ApiError::Internal(format!("invalid YT Music JSON: {e}")))?;
        Ok(parse_ytmusic_search_json(&val, limit))
    }

    pub async fn extract_youtube_url(
        &self,
        raw_url: &str,
        source_tag: &str,
    ) -> ApiResult<Vec<TrackDraft>> {
        if let Some(pid) = extract_youtube_playlist_id(raw_url)
            && !raw_url.contains("watch?v=")
        {
            return self.fetch_youtube_playlist(&pid, source_tag).await;
        }
        if let Some(pid) = extract_youtube_playlist_id(raw_url)
            && raw_url.contains("/playlist")
        {
            return self.fetch_youtube_playlist(&pid, source_tag).await;
        }
        if let Some(vid) = extract_youtube_video_id(raw_url) {
            if let Ok(draft) = self.fetch_youtube_video_meta(&vid, source_tag).await {
                return Ok(vec![draft]);
            }
            return Ok(vec![TrackDraft {
                title: format!("YouTube ({vid})"),
                artist: String::new(),
                duration_ms: 0,
                source: source_tag.to_string(),
                source_url: format!("https://www.youtube.com/watch?v={vid}"),
                resolved_query: format!("https://www.youtube.com/watch?v={vid}"),
                thumbnail_url: Some(format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")),
            }]);
        }
        Err(ApiError::BadRequest(
            "could not parse YouTube video or playlist ID",
        ))
    }

    async fn fetch_youtube_playlist(
        &self,
        playlist_id: &str,
        source_tag: &str,
    ) -> ApiResult<Vec<TrackDraft>> {
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20250301.00.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "browseId": format!("VL{playlist_id}")
        });
        let res = self
            .client()
            .post("https://www.youtube.com/youtubei/v1/browse?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-YouTube-Client-Name", "1")
            .header("X-YouTube-Client-Version", "2.20250301.00.00")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("YouTube playlist fetch failed: {e}")))?;
        if !res.status().is_success() {
            return Err(ApiError::BadRequestMsg(format!(
                "YouTube playlist returned HTTP {}",
                res.status().as_u16()
            )));
        }
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("YouTube playlist read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt)
            .map_err(|e| ApiError::Internal(format!("invalid YouTube playlist JSON: {e}")))?;
        let tracks = parse_youtube_playlist_json(&val, source_tag);
        if tracks.is_empty() {
            return Err(ApiError::BadRequest(
                "no playable tracks found in that YouTube playlist (make sure it is public or unlisted)",
            ));
        }
        Ok(tracks)
    }

    async fn fetch_youtube_video_meta(
        &self,
        video_id: &str,
        source_tag: &str,
    ) -> ApiResult<TrackDraft> {
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20250301.00.00",
                    "hl": "en",
                    "gl": "US"
                }
            },
            "videoId": video_id
        });
        let res = self
            .client()
            .post("https://www.youtube.com/youtubei/v1/player?prettyPrint=false")
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("YouTube metadata failed: {e}")))?;
        let txt = res
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("YouTube metadata read error: {e}")))?;
        let val: Value = serde_json::from_str(&txt)
            .map_err(|e| ApiError::Internal(format!("invalid YouTube metadata JSON: {e}")))?;
        let vd = val.get("videoDetails").ok_or(ApiError::NotFound)?;
        let title = vd
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("YouTube Track")
            .trim();
        let artist = vd
            .get("author")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        let duration_ms = vd
            .get("lengthSeconds")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .map(|s| s * 1000)
            .unwrap_or(0);
        let url = format!("https://www.youtube.com/watch?v={video_id}");
        Ok(TrackDraft {
            title: title.chars().take(200).collect(),
            artist: artist.chars().take(120).collect(),
            duration_ms,
            source: source_tag.to_string(),
            source_url: url.clone(),
            resolved_query: url,
            thumbnail_url: Some(format!("https://i.ytimg.com/vi/{video_id}/hqdefault.jpg")),
        })
    }

    async fn probe_stream_url_raw(&self, stream: &ResolvedStream) -> Result<(), u16> {
        // YouTube's PO-Token/range gate can allow the first 256 KiB (or first 1 MiB) while
        // returning HTTP 403 later in the stream. Probing 2 bytes near the end of the file
        // catches any cutoff across the entire track without downloading extra data.
        let range = if let Some(cl) = stream.content_length.filter(|&l| l > 320 * 1024) {
            format!("bytes={}-{}", cl - 2, cl - 1)
        } else if stream.url.contains("googlevideo.com") {
            "bytes=300000-300001".to_string()
        } else {
            "bytes=0-1".to_string()
        };
        let req = apply_stream_headers(
            self.client()
                .get(&stream.url)
                .header(header::ACCEPT, "*/*")
                .header(header::RANGE, &range),
            stream,
        )
        .timeout(Duration::from_secs(8));
        match req.send().await {
            Ok(resp) => {
                let code = resp.status().as_u16();
                if resp.status().is_success()
                    || resp.status() == reqwest::StatusCode::PARTIAL_CONTENT
                {
                    Ok(())
                } else {
                    tracing::info!(
                        range = %range,
                        status = code,
                        "stream probe rejected upstream audio URL"
                    );
                    Err(code)
                }
            }
            Err(_) => Err(0),
        }
    }

    async fn probe_stream_url(&self, stream: &ResolvedStream) -> Result<(), u16> {
        if validate_public_http_url_with_proxy(&stream.url, self.has_proxy())
            .await
            .is_err()
        {
            return Err(403);
        }
        self.probe_stream_url_raw(stream).await
    }

    pub async fn resolve_youtube_stream(&self, video_id: &str) -> ApiResult<ResolvedStream> {
        let webpage = format!("https://www.youtube.com/watch?v={video_id}");
        let mut last_err = String::from("no direct audio stream found");
        let (invidious_instances, piped_instances) = {
            let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
            (
                guard.invidious_instances.clone(),
                guard.piped_instances.clone(),
            )
        };

        // Build failover attempt list: healthy cookies first, then cooling cookies,
        // and finally anonymous (no cookie) if every cookie fails.
        let mut attempts: Vec<Option<CookieEntry>> = self
            .ordered_cookie_candidates()
            .into_iter()
            .map(Some)
            .collect();
        attempts.push(None);

        for candidate in attempts {
            let cookie_header = candidate.as_ref().map(|c| c.value.as_str());
            let mut cookie_failed_reason: Option<(String, i64)> = None;
            let mut cookie_stream_err: Option<(String, i64)> = None;

            for p in PLAYER_PROFILES {
                let payload_str = format!(
                    r#"{{"context":{{"client":{{"clientName":"{}","clientVersion":"{}"{}}}}},"videoId":"{}","contentCheckOk":true,"racyCheckOk":true}}"#,
                    p.client_name, p.client_version, p.extra_client_json, video_id
                );
                let mut req = self
                    .client()
                    .post("https://www.youtube.com/youtubei/v1/player?prettyPrint=false")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::USER_AGENT, p.user_agent)
                    .header("X-YouTube-Client-Name", p.client_id_header)
                    .header("X-YouTube-Client-Version", p.client_version);
                if let Some(origin) = p.origin {
                    req = req
                        .header(header::ORIGIN, origin)
                        .header(header::REFERER, &webpage);
                }
                if let Some(cookie) = cookie_header {
                    req = req.header(header::COOKIE, cookie);
                }
                let res = req.body(payload_str).send().await;
                let Ok(resp) = res else { continue };
                if !resp.status().is_success() {
                    let status_code = resp.status().as_u16();
                    let msg = format!("{} HTTP {status_code}", p.name);
                    if !last_err.contains("not a bot") && !last_err.contains("LOGIN_REQUIRED") {
                        last_err = msg.clone();
                    }
                    if candidate.is_some()
                        && cookie_failed_reason.is_none()
                        && let Some(cd) = classify_cookie_failure(Some(status_code), None)
                    {
                        // Do not break early: another player profile (e.g. ANDROID/IOS) can still
                        // succeed with this same cookie even if TVHTML5/ANDROID_VR returned 403.
                        cookie_failed_reason = Some((msg, cd));
                    }
                    continue;
                }
                let Ok(txt) = resp.text().await else { continue };
                let Ok(val) = serde_json::from_str::<Value>(&txt) else {
                    continue;
                };
                if let Some(mut stream) = pick_best_audio_format(&val, &webpage) {
                    stream.user_agent = Some(p.user_agent.to_string());
                    if let Some(origin) = p.origin {
                        stream.origin = Some(origin.to_string());
                        stream.referer = Some(webpage.clone());
                    }
                    match self.probe_stream_url(&stream).await {
                        Ok(()) => {
                            if let Some(ref c) = candidate {
                                self.mark_cookie_ok(&c.id);
                            }
                            return Ok(stream);
                        }
                        Err(code) => {
                            let msg = if code > 0 {
                                format!("{} stream HTTP {code}", p.name)
                            } else {
                                format!("{} stream unreachable", p.name)
                            };
                            last_err = msg.clone();
                            if candidate.is_some()
                                && cookie_stream_err.is_none()
                                && code > 0
                                && let Some(cd) = classify_cookie_failure(Some(code), None)
                            {
                                cookie_stream_err = Some((msg, cd));
                            }
                            // Continue to next client profile — e.g. ANDROID_VR may 403 while
                            // TVHTML5_SIMPLY_EMBEDDED_PLAYER or anonymous succeeds.
                            continue;
                        }
                    }
                }
                if let Some(reason) = val
                    .get("playabilityStatus")
                    .and_then(|s| s.get("reason"))
                    .and_then(Value::as_str)
                {
                    let msg = format!("{}: {reason}", p.name);
                    last_err = msg.clone();
                    if candidate.is_some()
                        && cookie_failed_reason.is_none()
                        && let Some(cd) = classify_cookie_failure(None, Some(reason))
                    {
                        // Do not break early: ANDROID_VR can report LOGIN_REQUIRED while ANDROID/IOS
                        // play the exact same video cleanly using the same cookie.
                        cookie_failed_reason = Some((msg, cd));
                    }
                }
            }

            // Watch HTML fallback (`ytInitialPlayerResponse`) for this cookie attempt.
            {
                let mut watch_req = self.client().get(&webpage);
                if let Some(cookie) = cookie_header {
                    watch_req = watch_req.header(header::COOKIE, cookie);
                }
                if let Ok(resp) = watch_req.send().await
                    && resp.status().is_success()
                    && let Ok(html) = resp.text().await
                    && let Some(val) =
                        extract_json_after_marker(&html, "ytInitialPlayerResponse = ")
                    && let Some(mut stream) = pick_best_audio_format(&val, &webpage)
                {
                    stream.origin = Some("https://www.youtube.com".to_string());
                    stream.referer = Some(webpage.clone());
                    match self.probe_stream_url(&stream).await {
                        Ok(()) => {
                            if let Some(ref c) = candidate {
                                self.mark_cookie_ok(&c.id);
                            }
                            return Ok(stream);
                        }
                        Err(code) => {
                            let msg = if code > 0 {
                                format!("WATCH stream HTTP {code}")
                            } else {
                                "WATCH stream unreachable".to_string()
                            };
                            last_err = msg.clone();
                            if candidate.is_some()
                                && cookie_stream_err.is_none()
                                && code > 0
                                && let Some(cd) = classify_cookie_failure(Some(code), None)
                            {
                                cookie_stream_err = Some((msg, cd));
                            }
                        }
                    }
                }
            }

            if let (Some(c), Some((err_msg, cd))) = (
                candidate.as_ref(),
                cookie_failed_reason.or(cookie_stream_err),
            ) {
                self.mark_cookie_fail(&c.id, err_msg, cd);
            }
        }

        // Optional Invidious fallback instances.
        for base in &invidious_instances {
            let api_url = format!("{base}/api/v1/videos/{video_id}");
            if let Ok(resp) = self.client().get(&api_url).send().await
                && resp.status().is_success()
                && let Ok(txt) = resp.text().await
                && let Ok(val) = serde_json::from_str::<Value>(&txt)
                && let Some(stream) = pick_invidious_audio(&val, &webpage)
                && self.probe_stream_url(&stream).await.is_ok()
            {
                return Ok(stream);
            }
        }

        // Optional Piped fallback instances.
        for base in &piped_instances {
            let api_url = format!("{base}/streams/{video_id}");
            if let Ok(resp) = self.client().get(&api_url).send().await
                && resp.status().is_success()
                && let Ok(txt) = resp.text().await
                && let Ok(val) = serde_json::from_str::<Value>(&txt)
                && let Some(stream) = pick_piped_audio(&val, &webpage)
                && self.probe_stream_url(&stream).await.is_ok()
            {
                return Ok(stream);
            }
        }

        Err(ApiError::BadRequestMsg(format!(
            "Native YouTube resolver could not obtain an audio stream ({last_err}). Configure TISCORD_INVIDIOUS_INSTANCES or TISCORD_PIPED_INSTANCES as fallback if YouTube restricts this server IP."
        )))
    }

    /// Runs a full secret-safe diagnostic matrix across every cookie (plus anonymous),
    /// every InnerTube player profile, Watch HTML, configured Invidious/Piped instances,
    /// and SoundCloud fallback query matching. Never returns plaintext cookies, proxy creds,
    /// or signed media URLs/IPs.
    pub async fn debug_youtube(&self, raw_input: &str) -> Value {
        let input = raw_input.trim();
        let proxy = self.proxy_info();
        let (invidious_instances, piped_instances) = {
            let guard = self.cfg.read().unwrap_or_else(|e| e.into_inner());
            (
                guard.invidious_instances.clone(),
                guard.piped_instances.clone(),
            )
        };

        let mut target_title = String::new();
        let mut target_artist = String::new();
        let mut target_duration_ms = 0i64;
        let video_id = if let Some(vid) = extract_youtube_video_id(input) {
            vid
        } else if input.len() == 11
            && input
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            input.to_string()
        } else {
            let q = if input.is_empty() {
                "official audio"
            } else {
                input
            };
            match self.search_youtube(q, true, 1).await {
                Ok(mut tracks) if !tracks.is_empty() => {
                    let first = tracks.remove(0);
                    target_title = first.title;
                    target_artist = first.artist;
                    target_duration_ms = first.duration_ms;
                    match extract_youtube_video_id(&first.source_url) {
                        Some(vid) => vid,
                        None => {
                            return json!({
                                "ok": false,
                                "error": "YouTube search result did not contain a video ID",
                                "input": input,
                                "proxy": proxy,
                            });
                        }
                    }
                }
                Ok(_) => {
                    return json!({
                        "ok": false,
                        "error": "No YouTube search results found for that query",
                        "input": input,
                        "proxy": proxy,
                    });
                }
                Err(e) => {
                    return json!({
                        "ok": false,
                        "error": format!("YouTube search failed: {}", format_api_err(&e)),
                        "input": input,
                        "proxy": proxy,
                    });
                }
            }
        };

        let webpage = format!("https://www.youtube.com/watch?v={video_id}");
        let mut attempts: Vec<Option<CookieEntry>> = self
            .ordered_cookie_candidates()
            .into_iter()
            .map(Some)
            .collect();
        attempts.push(None);

        let mut matrix = Vec::new();
        let mut playable_count = 0usize;
        let mut gated_256k_count = 0usize;
        let mut stream_403_count = 0usize;
        let mut bot_check_count = 0usize;

        for candidate in attempts {
            let (cookie_label, cookie_auth_keys, cookie_header) = match &candidate {
                Some(c) => {
                    let st = inspect_cookie_stats(Some(&c.value));
                    (c.label.clone(), st.auth_keys, Some(c.value.as_str()))
                }
                None => ("Anonymous (no cookie)".to_string(), Vec::new(), None),
            };

            for p in PLAYER_PROFILES {
                let t0 = std::time::Instant::now();
                let payload_str = format!(
                    r#"{{"context":{{"client":{{"clientName":"{}","clientVersion":"{}"{}}}}},"videoId":"{}","contentCheckOk":true,"racyCheckOk":true}}"#,
                    p.client_name, p.client_version, p.extra_client_json, video_id
                );
                let mut req = self
                    .client()
                    .post("https://www.youtube.com/youtubei/v1/player?prettyPrint=false")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::USER_AGENT, p.user_agent)
                    .header("X-YouTube-Client-Name", p.client_id_header)
                    .header("X-YouTube-Client-Version", p.client_version);
                if let Some(origin) = p.origin {
                    req = req
                        .header(header::ORIGIN, origin)
                        .header(header::REFERER, &webpage);
                }
                if let Some(cookie) = cookie_header {
                    req = req.header(header::COOKIE, cookie);
                }

                let mut row = json!({
                    "cookie_label": cookie_label,
                    "cookie_auth_keys": cookie_auth_keys,
                    "profile": p.name,
                    "api_status": Value::Null,
                    "playability_status": Value::Null,
                    "playability_reason": Value::Null,
                    "audio_formats": 0,
                    "ciphered_formats": 0,
                    "picked_mime": Value::Null,
                    "content_length": Value::Null,
                    "probe_0_1": Value::Null,
                    "probe_300k": Value::Null,
                    "url_flags": Value::Null,
                    "latency_ms": 0,
                    "verdict": "api_error",
                });

                let resp = match req
                    .timeout(Duration::from_secs(12))
                    .body(payload_str)
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        row["api_status"] = json!(format!("ERR: {e}"));
                        row["latency_ms"] = json!(t0.elapsed().as_millis() as u64);
                        matrix.push(row);
                        continue;
                    }
                };
                let api_code = resp.status().as_u16();
                row["api_status"] = json!(api_code);
                if !resp.status().is_success() {
                    row["latency_ms"] = json!(t0.elapsed().as_millis() as u64);
                    matrix.push(row);
                    continue;
                }
                let Ok(txt) = resp.text().await else {
                    row["verdict"] = json!("api_error");
                    row["latency_ms"] = json!(t0.elapsed().as_millis() as u64);
                    matrix.push(row);
                    continue;
                };
                let Ok(val) = serde_json::from_str::<Value>(&txt) else {
                    row["verdict"] = json!("api_error");
                    row["latency_ms"] = json!(t0.elapsed().as_millis() as u64);
                    matrix.push(row);
                    continue;
                };

                if target_title.is_empty()
                    && let Some(vd) = val.get("videoDetails")
                {
                    if let Some(t) = vd.get("title").and_then(Value::as_str) {
                        target_title = t.to_string();
                    }
                    if let Some(a) = vd.get("author").and_then(Value::as_str) {
                        target_artist = a.to_string();
                    }
                    if let Some(sec) = vd
                        .get("lengthSeconds")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        target_duration_ms = sec * 1000;
                    }
                }

                let play_status = val
                    .get("playabilityStatus")
                    .and_then(|s| s.get("status"))
                    .and_then(Value::as_str);
                let play_reason = val
                    .get("playabilityStatus")
                    .and_then(|s| s.get("reason"))
                    .and_then(Value::as_str);
                row["playability_status"] = json!(play_status);
                row["playability_reason"] = json!(play_reason);

                let (direct_cnt, cipher_cnt) = count_audio_formats(&val);
                row["audio_formats"] = json!(direct_cnt);
                row["ciphered_formats"] = json!(cipher_cnt);

                if let Some(mut stream) = pick_best_audio_format(&val, &webpage) {
                    stream.user_agent = Some(p.user_agent.to_string());
                    if let Some(origin) = p.origin {
                        stream.origin = Some(origin.to_string());
                        stream.referer = Some(webpage.clone());
                    }
                    row["content_length"] = json!(stream.content_length);
                    row["picked_mime"] = json!(stream.ext);
                    row["url_flags"] = safe_googlevideo_flags(&stream.url);

                    let p0 = self.probe_range_status(&stream, "bytes=0-1").await;
                    let p_tail = if let Some(cl) = stream.content_length.filter(|&l| l > 320 * 1024)
                    {
                        Some(
                            self.probe_range_status(
                                &stream,
                                &format!("bytes={}-{}", cl - 2, cl - 1),
                            )
                            .await,
                        )
                    } else if stream.url.contains("googlevideo.com") {
                        Some(
                            self.probe_range_status(&stream, "bytes=300000-300001")
                                .await,
                        )
                    } else {
                        None
                    };
                    row["probe_0_1"] = json!(p0);
                    row["probe_300k"] = json!(p_tail);

                    let p0_ok = matches!(p0, Ok(200 | 206));
                    let p300_ok = p_tail.as_ref().is_none_or(|r| matches!(r, Ok(200 | 206)));
                    let verdict = if p0_ok && p300_ok {
                        playable_count += 1;
                        "playable"
                    } else if p0_ok && matches!(p_tail, Some(Ok(403 | 401 | 429))) {
                        gated_256k_count += 1;
                        "gated_256k"
                    } else if matches!(p0, Ok(403 | 401 | 429)) {
                        stream_403_count += 1;
                        "stream_403"
                    } else {
                        "stream_err"
                    };
                    row["verdict"] = json!(verdict);
                } else if classify_cookie_failure(None, play_reason).is_some()
                    || play_status == Some("LOGIN_REQUIRED")
                {
                    bot_check_count += 1;
                    row["verdict"] = json!("bot_check");
                } else if cipher_cnt > 0 {
                    row["verdict"] = json!("ciphered_only");
                } else {
                    row["verdict"] = json!("no_audio");
                }

                row["latency_ms"] = json!(t0.elapsed().as_millis() as u64);
                matrix.push(row);
            }

            // Watch HTML check for this cookie/anonymous attempt.
            let t0 = std::time::Instant::now();
            let mut watch_req = self.client().get(&webpage);
            if let Some(cookie) = cookie_header {
                watch_req = watch_req.header(header::COOKIE, cookie);
            }
            let mut wrow = json!({
                "cookie_label": cookie_label,
                "cookie_auth_keys": cookie_auth_keys,
                "profile": "WATCH_HTML",
                "api_status": Value::Null,
                "playability_status": Value::Null,
                "playability_reason": Value::Null,
                "audio_formats": 0,
                "ciphered_formats": 0,
                "picked_mime": Value::Null,
                "content_length": Value::Null,
                "probe_0_1": Value::Null,
                "probe_300k": Value::Null,
                "url_flags": Value::Null,
                "latency_ms": 0,
                "verdict": "api_error",
            });
            if let Ok(resp) = watch_req.timeout(Duration::from_secs(12)).send().await {
                let code = resp.status().as_u16();
                wrow["api_status"] = json!(code);
                if resp.status().is_success()
                    && let Ok(html) = resp.text().await
                    && let Some(val) =
                        extract_json_after_marker(&html, "ytInitialPlayerResponse = ")
                {
                    let ps = val
                        .get("playabilityStatus")
                        .and_then(|s| s.get("status"))
                        .and_then(Value::as_str);
                    let pr = val
                        .get("playabilityStatus")
                        .and_then(|s| s.get("reason"))
                        .and_then(Value::as_str);
                    wrow["playability_status"] = json!(ps);
                    wrow["playability_reason"] = json!(pr);
                    let (direct_cnt, cipher_cnt) = count_audio_formats(&val);
                    wrow["audio_formats"] = json!(direct_cnt);
                    wrow["ciphered_formats"] = json!(cipher_cnt);
                    if let Some(mut stream) = pick_best_audio_format(&val, &webpage) {
                        stream.origin = Some("https://www.youtube.com".to_string());
                        stream.referer = Some(webpage.clone());
                        wrow["content_length"] = json!(stream.content_length);
                        wrow["picked_mime"] = json!(stream.ext);
                        wrow["url_flags"] = safe_googlevideo_flags(&stream.url);
                        let p0 = self.probe_range_status(&stream, "bytes=0-1").await;
                        let p_tail =
                            if let Some(cl) = stream.content_length.filter(|&l| l > 320 * 1024) {
                                Some(
                                    self.probe_range_status(
                                        &stream,
                                        &format!("bytes={}-{}", cl - 2, cl - 1),
                                    )
                                    .await,
                                )
                            } else {
                                Some(
                                    self.probe_range_status(&stream, "bytes=300000-300001")
                                        .await,
                                )
                            };
                        wrow["probe_0_1"] = json!(p0);
                        wrow["probe_300k"] = json!(p_tail);
                        let p0_ok = matches!(p0, Ok(200 | 206));
                        let p300_ok = p_tail.as_ref().is_none_or(|r| matches!(r, Ok(200 | 206)));
                        let verdict = if p0_ok && p300_ok {
                            playable_count += 1;
                            "playable"
                        } else if p0_ok && matches!(p_tail, Some(Ok(403 | 401 | 429))) {
                            gated_256k_count += 1;
                            "gated_256k"
                        } else if matches!(p0, Ok(403 | 401 | 429)) {
                            stream_403_count += 1;
                            "stream_403"
                        } else {
                            "stream_err"
                        };
                        wrow["verdict"] = json!(verdict);
                    } else if classify_cookie_failure(None, pr).is_some()
                        || ps == Some("LOGIN_REQUIRED")
                    {
                        bot_check_count += 1;
                        wrow["verdict"] = json!("bot_check");
                    } else if cipher_cnt > 0 {
                        wrow["verdict"] = json!("ciphered_only");
                    } else {
                        wrow["verdict"] = json!("no_audio");
                    }
                } else {
                    wrow["verdict"] = json!("no_audio");
                }
            }
            wrow["latency_ms"] = json!(t0.elapsed().as_millis() as u64);
            matrix.push(wrow);
        }

        // Probe configured Invidious & Piped fallback instances.
        let mut fallbacks = Vec::new();
        for base in &invidious_instances {
            let api_url = format!("{base}/api/v1/videos/{video_id}");
            let t0 = std::time::Instant::now();
            let (status, probe, ok) = match self
                .client()
                .get(&api_url)
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                Ok(resp) => {
                    let code = resp.status().as_u16();
                    if resp.status().is_success()
                        && let Ok(txt) = resp.text().await
                        && let Ok(val) = serde_json::from_str::<Value>(&txt)
                        && let Some(stream) = pick_invidious_audio(&val, &webpage)
                    {
                        let p = self
                            .probe_range_status(&stream, "bytes=300000-300001")
                            .await;
                        let good = matches!(p, Ok(200 | 206));
                        (json!(code), json!(p), good)
                    } else {
                        (json!(code), Value::Null, false)
                    }
                }
                Err(e) => (json!(format!("ERR: {e}")), Value::Null, false),
            };
            if ok {
                playable_count += 1;
            }
            fallbacks.push(json!({
                "kind": "invidious",
                "instance": base,
                "api_status": status,
                "probe_300k": probe,
                "ok": ok,
                "latency_ms": t0.elapsed().as_millis() as u64,
            }));
        }
        for base in &piped_instances {
            let api_url = format!("{base}/streams/{video_id}");
            let t0 = std::time::Instant::now();
            let (status, probe, ok) = match self
                .client()
                .get(&api_url)
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                Ok(resp) => {
                    let code = resp.status().as_u16();
                    if resp.status().is_success()
                        && let Ok(txt) = resp.text().await
                        && let Ok(val) = serde_json::from_str::<Value>(&txt)
                        && let Some(stream) = pick_piped_audio(&val, &webpage)
                    {
                        let p = self
                            .probe_range_status(&stream, "bytes=300000-300001")
                            .await;
                        let good = matches!(p, Ok(200 | 206));
                        (json!(code), json!(p), good)
                    } else {
                        (json!(code), Value::Null, false)
                    }
                }
                Err(e) => (json!(format!("ERR: {e}")), Value::Null, false),
            };
            if ok {
                playable_count += 1;
            }
            fallbacks.push(json!({
                "kind": "piped",
                "instance": base,
                "api_status": status,
                "probe_300k": probe,
                "ok": ok,
                "latency_ms": t0.elapsed().as_millis() as u64,
            }));
        }

        // Check SoundCloud fallback queries & top scored candidates.
        let sc_queries = if !target_title.is_empty() {
            build_soundcloud_fallback_queries(&target_title, &target_artist)
        } else if !input.is_empty() && extract_youtube_video_id(input).is_none() {
            build_soundcloud_fallback_queries(input, "")
        } else {
            Vec::new()
        };
        let mut sc_top = Vec::new();
        let clean_title = clean_youtube_title(&target_title);
        for q in &sc_queries {
            if let Ok(mut cands) = self.search_soundcloud(q, 4).await {
                cands.sort_by_key(|c| {
                    std::cmp::Reverse(score_track_match(
                        &clean_title,
                        &target_artist,
                        target_duration_ms,
                        c,
                    ))
                });
                if let Some(best) = cands.first() {
                    let score =
                        score_track_match(&clean_title, &target_artist, target_duration_ms, best);
                    sc_top.push(json!({
                        "query": q,
                        "title": best.title,
                        "artist": best.artist,
                        "duration_ms": best.duration_ms,
                        "score": score,
                        "accepted": score >= 55 && !is_unwanted_variant(&clean_title, &best.title),
                    }));
                }
            }
        }

        let mut diagnosis = Vec::new();
        if playable_count > 0 {
            diagnosis.push(format!(
                "{playable_count} playable YouTube/fallback path(s) succeeded past 256 KiB."
            ));
        }
        if gated_256k_count > 0 {
            diagnosis.push(format!(
                "{gated_256k_count} attempt(s) returned 206 for bytes 0–1 but HTTP 403 near the end of the file — YouTube is enforcing a PO Token / IP gate on those clients."
            ));
        }
        if stream_403_count > 0 {
            diagnosis.push(format!(
                "{stream_403_count} attempt(s) returned HTTP 403/401/429 immediately on byte 0."
            ));
        }
        if bot_check_count > 0 {
            diagnosis.push(format!(
                "{bot_check_count} attempt(s) hit YouTube bot-check / LOGIN_REQUIRED (proxy/server IP flagged or cookie expired)."
            ));
        }
        if playable_count == 0 {
            diagnosis.push(
                "No direct YouTube client is currently playable from this IP/proxy. Configure a working Invidious/Piped instance or residential proxy for native YouTube; otherwise playback automatically falls back to SoundCloud."
                    .to_string(),
            );
        }

        json!({
            "ok": playable_count > 0,
            "input": input,
            "video_id": video_id,
            "title": target_title,
            "artist": target_artist,
            "duration_ms": target_duration_ms,
            "proxy": proxy,
            "summary": {
                "total_attempts": matrix.len(),
                "playable": playable_count,
                "gated_256k": gated_256k_count,
                "stream_403": stream_403_count,
                "bot_check": bot_check_count,
            },
            "diagnosis": diagnosis,
            "matrix": matrix,
            "fallbacks": fallbacks,
            "soundcloud_fallback": {
                "queries": sc_queries,
                "matches": sc_top,
            },
        })
    }

    async fn probe_range_status(
        &self,
        stream: &ResolvedStream,
        range: &str,
    ) -> Result<u16, String> {
        if validate_public_http_url_with_proxy(&stream.url, self.has_proxy())
            .await
            .is_err()
        {
            return Err("blocked_url".to_string());
        }
        let req = apply_stream_headers(
            self.client()
                .get(&stream.url)
                .header(header::ACCEPT, "*/*")
                .header(header::RANGE, range),
            stream,
        )
        .timeout(Duration::from_secs(8));
        match req.send().await {
            Ok(resp) => Ok(resp.status().as_u16()),
            Err(e) => Err(format!("ERR: {e}")),
        }
    }

    // ---------- SoundCloud API v2 (pure Rust + auto client_id discovery) ----------

    async fn get_soundcloud_client_id(&self, force_refresh: bool) -> ApiResult<String> {
        if let Some(ov) = self
            .cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .sc_client_id_override
            .clone()
        {
            return Ok(ov);
        }
        if !force_refresh {
            let guard = self.sc_client_id.lock().await;
            if let Some((cid, exp)) = guard.as_ref()
                && *exp > now()
            {
                return Ok(cid.clone());
            }
        }
        let html = self
            .client()
            .get("https://soundcloud.com")
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("SoundCloud unreachable: {e}")))?
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("SoundCloud read error: {e}")))?;

        let mut js_urls = Vec::new();
        let mut cursor = 0usize;
        while let Some(pos) = html[cursor..].find("https://a-v2.sndcdn.com/assets/") {
            let start = cursor + pos;
            if let Some(end_rel) = html[start..].find(".js") {
                let end = start + end_rel + 3;
                let u = &html[start..end];
                if !js_urls.contains(&u) {
                    js_urls.push(u);
                }
                cursor = end;
            } else {
                break;
            }
        }
        // Check newest/last bundles first — SoundCloud places client_id near the tail bundles.
        for js_url in js_urls.into_iter().rev().take(8) {
            if let Ok(resp) = self.client().get(js_url).send().await
                && resp.status().is_success()
                && let Ok(js) = resp.text().await
                && let Some(cid) = extract_sc_client_id(&js)
            {
                *self.sc_client_id.lock().await =
                    Some((cid.clone(), now() + SC_CLIENT_ID_TTL_SECS));
                return Ok(cid);
            }
        }
        Err(ApiError::BadRequest(
            "could not discover SoundCloud client_id (set SOUNDCLOUD_CLIENT_ID env var)",
        ))
    }

    pub async fn search_soundcloud(&self, query: &str, limit: usize) -> ApiResult<Vec<TrackDraft>> {
        let max = limit.clamp(1, 15);
        for attempt in 0..2 {
            let cid = self.get_soundcloud_client_id(attempt == 1).await?;
            let mut u = Url::parse("https://api-v2.soundcloud.com/search/tracks").unwrap();
            u.query_pairs_mut()
                .append_pair("q", query.trim())
                .append_pair("client_id", &cid)
                .append_pair("limit", &max.to_string());
            let res = self
                .client()
                .get(u)
                .send()
                .await
                .map_err(|e| ApiError::Internal(format!("SoundCloud search failed: {e}")))?;
            if (res.status() == reqwest::StatusCode::UNAUTHORIZED
                || res.status() == reqwest::StatusCode::FORBIDDEN)
                && attempt == 0
                && !self.has_sc_override()
            {
                continue;
            }
            if !res.status().is_success() {
                return Err(ApiError::BadRequestMsg(format!(
                    "SoundCloud search returned HTTP {}",
                    res.status().as_u16()
                )));
            }
            let txt = res
                .text()
                .await
                .map_err(|e| ApiError::Internal(format!("SoundCloud read error: {e}")))?;
            let val: Value = serde_json::from_str(&txt)
                .map_err(|e| ApiError::Internal(format!("invalid SoundCloud JSON: {e}")))?;
            let tracks = val
                .get("collection")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(draft_from_sc_track)
                        .take(max)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            return Ok(tracks);
        }
        Err(ApiError::BadRequest("SoundCloud search failed"))
    }

    pub async fn extract_soundcloud_url(&self, raw_url: &str) -> ApiResult<Vec<TrackDraft>> {
        let mut target = raw_url.to_string();
        // Expand short links like on.soundcloud.com/...
        if raw_url.contains("on.soundcloud.com")
            && let Ok(resp) = self.client().get(raw_url).send().await
        {
            target = resp.url().to_string();
        }
        let val = self.sc_resolve_json(&target).await?;
        let kind = val.get("kind").and_then(Value::as_str).unwrap_or_default();
        if kind == "playlist"
            && let Some(arr) = val.get("tracks").and_then(Value::as_array)
        {
            let mut out = Vec::new();
            for item in arr.iter().take(MAX_PLAYLIST_ITEMS) {
                if let Some(d) = draft_from_sc_track(item) {
                    out.push(d);
                }
            }
            if !out.is_empty() {
                return Ok(out);
            }
        }
        if let Some(single) = draft_from_sc_track(&val) {
            return Ok(vec![single]);
        }
        Err(ApiError::BadRequest(
            "no playable SoundCloud tracks found at that URL",
        ))
    }

    async fn sc_resolve_json(&self, target_url: &str) -> ApiResult<Value> {
        for attempt in 0..2 {
            let cid = self.get_soundcloud_client_id(attempt == 1).await?;
            let mut u = Url::parse("https://api-v2.soundcloud.com/resolve").unwrap();
            u.query_pairs_mut()
                .append_pair("url", target_url)
                .append_pair("client_id", &cid);
            let res = self
                .client()
                .get(u)
                .send()
                .await
                .map_err(|e| ApiError::Internal(format!("SoundCloud resolve failed: {e}")))?;
            if (res.status() == reqwest::StatusCode::UNAUTHORIZED
                || res.status() == reqwest::StatusCode::FORBIDDEN)
                && attempt == 0
                && !self.has_sc_override()
            {
                continue;
            }
            if !res.status().is_success() {
                return Err(ApiError::BadRequestMsg(format!(
                    "SoundCloud resolve returned HTTP {}",
                    res.status().as_u16()
                )));
            }
            let txt = res
                .text()
                .await
                .map_err(|e| ApiError::Internal(format!("SoundCloud read error: {e}")))?;
            return serde_json::from_str(&txt)
                .map_err(|e| ApiError::Internal(format!("invalid SoundCloud JSON: {e}")));
        }
        Err(ApiError::BadRequest("SoundCloud resolve failed"))
    }

    pub async fn resolve_soundcloud_stream(&self, track_url: &str) -> ApiResult<ResolvedStream> {
        let cid = self.get_soundcloud_client_id(false).await?;
        let val = self.sc_resolve_json(track_url).await?;
        let transcodings = val
            .get("media")
            .and_then(|m| m.get("transcodings"))
            .and_then(Value::as_array)
            .ok_or(ApiError::BadRequest(
                "no audio transcodings available for this SoundCloud track",
            ))?;

        // Prefer progressive MP3 (direct single-file stream); otherwise use unencrypted HLS.
        let progressive = transcodings.iter().find(|t| {
            t.get("format")
                .and_then(|f| f.get("protocol"))
                .and_then(Value::as_str)
                == Some("progressive")
        });
        let (picked, is_hls, ext) = if let Some(p) = progressive {
            (p, false, "mp3")
        } else if let Some(h) = transcodings.iter().find(|t| {
            let f = t.get("format");
            f.and_then(|x| x.get("protocol")).and_then(Value::as_str) == Some("hls")
                && f.and_then(|x| x.get("mime_type"))
                    .and_then(Value::as_str)
                    .is_some_and(|m| m.contains("mp4") || m.contains("mpeg"))
        }) {
            let mime = h
                .get("format")
                .and_then(|f| f.get("mime_type"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let ext = if mime.contains("mp4") { "m4a" } else { "mp3" };
            (h, true, ext)
        } else {
            return Err(ApiError::BadRequest(
                "SoundCloud track has no supported audio stream",
            ));
        };

        let trans_url = picked
            .get("url")
            .and_then(Value::as_str)
            .ok_or(ApiError::BadRequest("missing SoundCloud transcoding URL"))?;
        let mut req_u = Url::parse(trans_url)
            .map_err(|_| ApiError::Internal("invalid SoundCloud transcoding URL".into()))?;
        req_u.query_pairs_mut().append_pair("client_id", &cid);
        let resp = self
            .client()
            .get(req_u)
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("SoundCloud stream URL error: {e}")))?;
        let txt = resp
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("SoundCloud stream read error: {e}")))?;
        let sv: Value = serde_json::from_str(&txt)
            .map_err(|e| ApiError::Internal(format!("invalid SoundCloud stream JSON: {e}")))?;
        let stream_url = sv
            .get("url")
            .and_then(Value::as_str)
            .ok_or(ApiError::BadRequest(
                "SoundCloud did not return a playable stream URL",
            ))?;
        Ok(ResolvedStream {
            is_hls,
            ..ResolvedStream::direct(stream_url.to_string(), ext.into(), track_url.to_string())
        })
    }

    pub async fn fallback_soundcloud_match(
        &self,
        expected_title: &str,
        expected_artist: &str,
        expected_duration_ms: i64,
    ) -> Option<ResolvedStream> {
        let clean_title = clean_youtube_title(expected_title);
        let queries = build_soundcloud_fallback_queries(expected_title, expected_artist);
        for q in queries {
            let Ok(mut sc_cands) = self.search_soundcloud(&q, 8).await else {
                continue;
            };
            sc_cands.sort_by_key(|c| {
                std::cmp::Reverse(score_track_match(
                    &clean_title,
                    expected_artist,
                    expected_duration_ms,
                    c,
                ))
            });
            for cand in sc_cands.into_iter().take(4) {
                let score =
                    score_track_match(&clean_title, expected_artist, expected_duration_ms, &cand);
                // Require strong score, distinctive title overlap (prevent substituting a
                // different song by the same artist), and reject remixes/covers when original.
                if score < 70
                    || is_unwanted_variant(&clean_title, &cand.title)
                    || !has_distinctive_title_match(&clean_title, expected_artist, &cand.title)
                {
                    continue;
                }
                if let Ok(stream) = self.resolve_soundcloud_stream(&cand.source_url).await {
                    tracing::info!(
                        query = %q,
                        matched_title = %cand.title,
                        matched_artist = %cand.artist,
                        score,
                        "fell back from YouTube to SoundCloud"
                    );
                    return Some(stream.with_match(&cand));
                }
            }
        }
        None
    }

    // ---------- Unified Search-to-Stream Resolver (handles Spotify queries too!) ----------

    pub async fn resolve_target(
        &self,
        target: &str,
        expected_title: &str,
        expected_artist: &str,
        expected_duration_ms: i64,
    ) -> ApiResult<ResolvedStream> {
        let t = target.trim();
        // Spotify→YouTube smart search query (e.g. `ytsearch1:Artist - Title audio`)
        if let Some(search_q) = t
            .strip_prefix("ytsearch1:")
            .or_else(|| t.strip_prefix("ytsearch:"))
        {
            if let Ok(mut candidates) = self.search_youtube(search_q.trim(), true, 6).await {
                candidates.sort_by_key(|c| {
                    std::cmp::Reverse(score_track_match(
                        expected_title,
                        expected_artist,
                        expected_duration_ms,
                        c,
                    ))
                });
                for cand in candidates.into_iter().take(3) {
                    if is_unwanted_variant(expected_title, &cand.title) {
                        continue;
                    }
                    if let Some(vid) = extract_youtube_video_id(&cand.source_url)
                        && let Ok(stream) = self.resolve_youtube_stream(&vid).await
                    {
                        return Ok(stream.with_match(&cand));
                    }
                }
            }
            // If YouTube blocks this server IP (LOGIN_REQUIRED / 403), transparently try SoundCloud!
            if let Some(sc_stream) = self
                .fallback_soundcloud_match(expected_title, expected_artist, expected_duration_ms)
                .await
            {
                return Ok(sc_stream);
            }
            return Err(ApiError::BadRequest(
                "could not find a matching playable track on YouTube or SoundCloud",
            ));
        }

        if let Some(vid) = extract_youtube_video_id(t) {
            match self.resolve_youtube_stream(&vid).await {
                Ok(stream) => return Ok(stream),
                Err(yt_err) => {
                    // Seamless automatic fallback to SoundCloud when YouTube restricts this IP/video.
                    if !expected_title.trim().is_empty()
                        && let Some(sc_stream) = self
                            .fallback_soundcloud_match(
                                expected_title,
                                expected_artist,
                                expected_duration_ms,
                            )
                            .await
                    {
                        return Ok(sc_stream);
                    }
                    return Err(yt_err);
                }
            }
        }

        if t.contains("soundcloud.com/") {
            return self.resolve_soundcloud_stream(t).await;
        }

        // Direct HTTP/HTTPS audio URL (SSRF-validated).
        if t.starts_with("https://") || t.starts_with("http://") {
            validate_public_http_url_with_proxy(t, self.has_proxy()).await?;
            let ext = guess_audio_ext_from_url(t);
            return Ok(ResolvedStream::direct(
                t.to_string(),
                ext.to_string(),
                t.to_string(),
            ));
        }

        Err(ApiError::BadRequest("unsupported media target"))
    }

    /// Downloads a resolved audio stream directly into `cache_dir/{key}.{ext}` using pure Rust
    /// chunked HTTP Range requests (avoids YouTube throttling/reset) or unencrypted HLS concat.
    pub async fn download_to_cache(
        &self,
        stream: &ResolvedStream,
        cache_dir: &Path,
        key: &str,
    ) -> ApiResult<PathBuf> {
        validate_public_http_url_with_proxy(&stream.url, self.has_proxy()).await?;
        let final_path = cache_dir.join(format!("{key}.{}", stream.ext));
        let part_path = cache_dir.join(format!("{key}.{}.part", stream.ext));

        if stream.is_hls {
            return self
                .download_hls_to_cache(stream, &part_path, &final_path)
                .await;
        }

        if let Some(total_len) = stream.content_length.filter(|&l| l > 0) {
            if total_len > MAX_AUDIO_DOWNLOAD_BYTES {
                return Err(ApiError::BadRequest("audio file exceeds 60 MB cache limit"));
            }
            match self
                .download_range_chunks(stream, total_len, &part_path, &final_path)
                .await
            {
                Ok(path) => return Ok(path),
                Err(e) => {
                    tracing::warn!(
                        ext = %stream.ext,
                        total_len,
                        err = %format_api_err(&e),
                        "chunked download failed, falling back to single GET"
                    );
                }
            }
            let _ = tokio::fs::remove_file(&part_path).await;
        }

        let req = apply_stream_headers(
            self.client().get(&stream.url).header(header::ACCEPT, "*/*"),
            stream,
        );
        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("audio stream download failed: {e}")))?;
        if !resp.status().is_success() {
            let code = resp.status().as_u16();
            tracing::warn!(
                ext = %stream.ext,
                status = code,
                "single GET audio stream download failed"
            );
            return Err(ApiError::BadRequestMsg(format!(
                "upstream audio host returned HTTP {code}"
            )));
        }
        if let Some(cl) = resp.content_length()
            && cl > MAX_AUDIO_DOWNLOAD_BYTES
        {
            return Err(ApiError::BadRequest("audio file exceeds 60 MB cache limit"));
        }

        let mut file = tokio::fs::File::create(&part_path)
            .await
            .map_err(|e| ApiError::Internal(format!("create cache file failed: {e}")))?;
        let mut total = 0u64;
        let mut body = resp.bytes_stream();
        while let Some(chunk) = body.next().await {
            let bytes = chunk.map_err(|e| ApiError::Internal(format!("stream read error: {e}")))?;
            total += bytes.len() as u64;
            if total > MAX_AUDIO_DOWNLOAD_BYTES {
                drop(file);
                let _ = tokio::fs::remove_file(&part_path).await;
                return Err(ApiError::BadRequest("audio stream exceeded 60 MB limit"));
            }
            file.write_all(&bytes)
                .await
                .map_err(|e| ApiError::Internal(format!("cache write error: {e}")))?;
        }
        file.flush()
            .await
            .map_err(|e| ApiError::Internal(format!("cache flush error: {e}")))?;
        drop(file);

        if total == 0 {
            let _ = tokio::fs::remove_file(&part_path).await;
            return Err(ApiError::BadRequest("upstream returned empty audio stream"));
        }
        tokio::fs::rename(&part_path, &final_path)
            .await
            .map_err(|e| ApiError::Internal(format!("cache finalize failed: {e}")))?;
        Ok(final_path)
    }

    async fn download_range_chunks(
        &self,
        stream: &ResolvedStream,
        total_len: u64,
        part_path: &Path,
        final_path: &Path,
    ) -> ApiResult<PathBuf> {
        const CHUNK: u64 = 256 * 1024; // 256 KiB chunks avoid YouTube HTTP/2 & proxy resets.
        let mut file = tokio::fs::File::create(part_path)
            .await
            .map_err(|e| ApiError::Internal(format!("create cache file failed: {e}")))?;
        let mut offset = 0u64;
        while offset < total_len {
            let end = (offset + CHUNK - 1).min(total_len - 1);
            let req = apply_stream_headers(
                self.client()
                    .get(&stream.url)
                    .header(header::ACCEPT, "*/*")
                    .header(header::RANGE, format!("bytes={offset}-{end}")),
                stream,
            );
            let resp = req
                .send()
                .await
                .map_err(|e| ApiError::Internal(format!("chunk fetch failed: {e}")))?;
            if !(resp.status().is_success()
                || resp.status() == reqwest::StatusCode::PARTIAL_CONTENT)
            {
                let code = resp.status().as_u16();
                tracing::warn!(
                    offset,
                    end,
                    total_len,
                    status = code,
                    "audio chunk HTTP error"
                );
                return Err(ApiError::BadRequestMsg(format!(
                    "chunk returned HTTP {code}"
                )));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| ApiError::Internal(format!("chunk read failed: {e}")))?;
            if bytes.is_empty() {
                break;
            }
            file.write_all(&bytes)
                .await
                .map_err(|e| ApiError::Internal(format!("chunk write failed: {e}")))?;
            offset += bytes.len() as u64;
        }
        file.flush()
            .await
            .map_err(|e| ApiError::Internal(format!("cache flush error: {e}")))?;
        drop(file);
        if offset == 0 {
            return Err(ApiError::BadRequest(
                "upstream returned empty chunked stream",
            ));
        }
        tokio::fs::rename(part_path, final_path)
            .await
            .map_err(|e| ApiError::Internal(format!("cache finalize failed: {e}")))?;
        Ok(final_path.to_path_buf())
    }

    async fn download_hls_to_cache(
        &self,
        stream: &ResolvedStream,
        part_path: &Path,
        final_path: &Path,
    ) -> ApiResult<PathBuf> {
        let base_url =
            Url::parse(&stream.url).map_err(|_| ApiError::BadRequest("invalid HLS URL"))?;
        let manifest = self
            .client()
            .get(&stream.url)
            .send()
            .await
            .map_err(|e| ApiError::Internal(format!("HLS manifest fetch failed: {e}")))?
            .text()
            .await
            .map_err(|e| ApiError::Internal(format!("HLS manifest read failed: {e}")))?;

        let mut seg_urls: Vec<String> = Vec::new();
        for line in manifest.lines() {
            let l = line.trim();
            if l.is_empty() {
                continue;
            }
            if l.starts_with("#EXT-X-KEY") && l.contains("METHOD=") && !l.contains("METHOD=NONE") {
                return Err(ApiError::BadRequest(
                    "encrypted HLS stream is not supported",
                ));
            }
            if let Some(rest) = l.strip_prefix("#EXT-X-MAP:URI=\"")
                && let Some(end) = rest.find('"')
            {
                let init_ref = &rest[..end];
                if let Ok(resolved) = base_url.join(init_ref) {
                    seg_urls.push(resolved.to_string());
                }
                continue;
            }
            if l.starts_with('#') {
                continue;
            }
            if let Ok(resolved) = base_url.join(l) {
                seg_urls.push(resolved.to_string());
            }
        }
        if seg_urls.is_empty() {
            return Err(ApiError::BadRequest(
                "HLS manifest contained no playable segments",
            ));
        }

        let mut file = tokio::fs::File::create(part_path)
            .await
            .map_err(|e| ApiError::Internal(format!("create HLS cache file failed: {e}")))?;
        let mut total = 0u64;
        for seg_url in seg_urls.iter().take(600) {
            validate_public_http_url_with_proxy(seg_url, self.has_proxy()).await?;
            let resp = self
                .client()
                .get(seg_url)
                .send()
                .await
                .map_err(|e| ApiError::Internal(format!("HLS segment fetch failed: {e}")))?;
            if !resp.status().is_success() {
                continue;
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| ApiError::Internal(format!("HLS segment read failed: {e}")))?;
            total += bytes.len() as u64;
            if total > MAX_AUDIO_DOWNLOAD_BYTES {
                drop(file);
                let _ = tokio::fs::remove_file(part_path).await;
                return Err(ApiError::BadRequest("HLS audio exceeded 60 MB cache limit"));
            }
            file.write_all(&bytes)
                .await
                .map_err(|e| ApiError::Internal(format!("HLS write error: {e}")))?;
        }
        file.flush()
            .await
            .map_err(|e| ApiError::Internal(format!("HLS flush error: {e}")))?;
        drop(file);
        if total == 0 {
            let _ = tokio::fs::remove_file(part_path).await;
            return Err(ApiError::BadRequest("HLS stream downloaded 0 bytes"));
        }
        tokio::fs::rename(part_path, final_path)
            .await
            .map_err(|e| ApiError::Internal(format!("HLS finalize failed: {e}")))?;
        Ok(final_path.to_path_buf())
    }

    pub fn cache_key(input: &str) -> String {
        let mut h = Sha256::new();
        h.update(input.as_bytes());
        h.finalize().iter().map(|b| format!("{b:02x}")).collect()
    }
}

// ---------- SSRF Guard ----------

pub async fn validate_public_http_url_with_proxy(
    raw: &str,
    via_proxy: bool,
) -> ApiResult<Vec<SocketAddr>> {
    let url = Url::parse(raw).map_err(|_| ApiError::BadRequest("invalid URL"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(ApiError::BadRequest("only http and https URLs are allowed"));
    }
    let host = url
        .host_str()
        .ok_or(ApiError::BadRequest("URL missing host"))?;
    if via_proxy {
        // When routing through an outbound proxy (e.g. from a filtered network where
        // local DNS returns sinkhole private IPs like 10.10.34.x), block obvious local
        // literals and let the proxy perform remote DNS resolution.
        let lower = host
            .trim_matches(|c| c == '[' || c == ']')
            .to_ascii_lowercase();
        if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
            return Err(ApiError::Forbidden(
                "audio URL resolves to a private or blocked address",
            ));
        }
        if let Ok(ip) = lower.parse::<std::net::IpAddr>()
            && !is_public_ip(ip)
        {
            return Err(ApiError::Forbidden(
                "audio URL resolves to a private or blocked address",
            ));
        }
        return Ok(vec![]);
    }
    let port = url.port_or_known_default().unwrap_or(443);
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| ApiError::BadRequest("could not resolve audio host"))?
        .collect();
    if addrs.is_empty() {
        return Err(ApiError::BadRequest("audio host resolved to no addresses"));
    }
    for addr in &addrs {
        if !is_public_ip(addr.ip()) {
            return Err(ApiError::Forbidden(
                "audio URL resolves to a private or blocked address",
            ));
        }
    }
    Ok(addrs)
}

// ---------- Pure Parsers & Matchers (unit-tested!) ----------

pub fn extract_youtube_video_id(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.len() == 11
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Some(s.to_string());
    }
    let url = Url::parse(s).ok()?;
    let host = url.host_str()?.to_ascii_lowercase();
    if host == "youtu.be" {
        let id = url.path_segments()?.next()?;
        if id.len() == 11 {
            return Some(id.to_string());
        }
    }
    if host.ends_with("youtube.com") {
        for (k, v) in url.query_pairs() {
            if k == "v" && v.len() == 11 {
                return Some(v.into_owned());
            }
        }
        let segs: Vec<&str> = url.path_segments()?.collect();
        if segs.len() >= 2
            && matches!(segs[0], "shorts" | "embed" | "live" | "v")
            && segs[1].len() == 11
        {
            return Some(segs[1].to_string());
        }
    }
    None
}

pub fn extract_youtube_playlist_id(raw: &str) -> Option<String> {
    let url = Url::parse(raw.trim()).ok()?;
    let host = url.host_str()?.to_ascii_lowercase();
    if !host.ends_with("youtube.com") {
        return None;
    }
    for (k, v) in url.query_pairs() {
        if k == "list"
            && !v.is_empty()
            && v.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Some(v.into_owned());
        }
    }
    None
}

pub fn parse_duration_text_ms(text: &str) -> i64 {
    let parts: Vec<&str> = text.trim().split(':').collect();
    if parts.is_empty() || parts.len() > 3 {
        return 0;
    }
    let mut total_secs = 0i64;
    for p in parts {
        let Ok(n) = p.trim().parse::<i64>() else {
            return 0;
        };
        if n < 0 {
            return 0;
        }
        total_secs = total_secs * 60 + n;
    }
    total_secs * 1000
}

pub fn parse_ytmusic_artists_json(val: &Value, limit: usize) -> Vec<ArtistProfile> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut stack = vec![val];
    while let Some(node) = stack.pop() {
        if out.len() >= limit {
            break;
        }
        if let Some(row) = node.get("musicResponsiveListItemRenderer") {
            let bid = row
                .get("navigationEndpoint")
                .and_then(|n| n.get("browseEndpoint"))
                .and_then(|b| b.get("browseId"))
                .and_then(Value::as_str);
            if let Some(bid) = bid
                && bid.starts_with("UC")
                && seen.insert(bid.to_string())
            {
                let cols = row
                    .get("flexColumns")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let name = cols
                    .first()
                    .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                    .map(|r| yt_runs_text(r.get("text")))
                    .unwrap_or_default();
                let subtitle = cols
                    .get(1)
                    .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                    .map(|r| yt_runs_text(r.get("text")))
                    .unwrap_or_default();
                let thumb = row
                    .get("thumbnail")
                    .and_then(|t| t.get("musicThumbnailRenderer"))
                    .and_then(|m| m.get("thumbnail"))
                    .and_then(|t| t.get("thumbnails"))
                    .and_then(Value::as_array)
                    .and_then(|a| a.last())
                    .and_then(|t| t.get("url"))
                    .and_then(Value::as_str)
                    .map(String::from);
                if !name.is_empty() {
                    out.push(ArtistProfile {
                        id: bid.to_string(),
                        name,
                        subtitle,
                        source: "ytmusic".into(),
                        thumbnail_url: thumb,
                    });
                }
                continue;
            }
        }
        match node {
            Value::Object(map) => {
                for v in map.values().rev() {
                    stack.push(v);
                }
            }
            Value::Array(arr) => {
                for v in arr.iter().rev() {
                    stack.push(v);
                }
            }
            _ => {}
        }
    }
    out
}

pub fn parse_ytmusic_artist_top_songs(
    val: &Value,
    artist_name: &str,
    limit: usize,
) -> (Option<String>, Vec<TrackDraft>) {
    let mut playlist_bid: Option<String> = None;
    let mut out = Vec::new();
    let mut seen_vids = HashSet::new();
    let mut stack = vec![val];
    while let Some(node) = stack.pop() {
        if out.len() >= limit {
            break;
        }
        if playlist_bid.is_none()
            && let Some(shelf) = node.get("musicShelfRenderer")
            && let Some(runs) = shelf
                .get("title")
                .and_then(|t| t.get("runs"))
                .and_then(Value::as_array)
            && let Some(bid) = runs
                .first()
                .and_then(|r| r.get("navigationEndpoint"))
                .and_then(|n| n.get("browseEndpoint"))
                .and_then(|b| b.get("browseId"))
                .and_then(Value::as_str)
            && bid.starts_with("VL")
        {
            playlist_bid = Some(bid.to_string());
        }
        if let Some(row) = node.get("musicResponsiveListItemRenderer")
            && let Some(vid) = row
                .get("playlistItemData")
                .and_then(|p| p.get("videoId"))
                .and_then(Value::as_str)
            && seen_vids.insert(vid.to_string())
        {
            let cols = row
                .get("flexColumns")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let title = cols
                .first()
                .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                .map(|r| yt_runs_text(r.get("text")))
                .unwrap_or_default();
            if title.is_empty() {
                continue;
            }
            let sub = cols
                .get(1)
                .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                .map(|r| yt_runs_text(r.get("text")))
                .unwrap_or_default();
            let parts: Vec<&str> = sub.split(" • ").map(str::trim).collect();
            let parsed_artist = parts
                .first()
                .copied()
                .filter(|s| !s.is_empty() && !s.contains("plays") && !s.contains(':'))
                .unwrap_or(artist_name);
            let dur_ms = parts
                .iter()
                .rev()
                .find(|p| p.contains(':'))
                .map(|p| parse_duration_text_ms(p))
                .unwrap_or(0);
            let thumb = row
                .get("thumbnail")
                .and_then(|t| t.get("musicThumbnailRenderer"))
                .and_then(|m| m.get("thumbnail"))
                .and_then(|t| t.get("thumbnails"))
                .and_then(Value::as_array)
                .and_then(|a| a.last())
                .and_then(|t| t.get("url"))
                .and_then(Value::as_str)
                .map(String::from)
                .or_else(|| Some(format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")));
            let url = format!("https://music.youtube.com/watch?v={vid}");
            out.push(TrackDraft {
                title: title.chars().take(200).collect(),
                artist: parsed_artist.chars().take(120).collect(),
                duration_ms: dur_ms,
                source: "ytmusic".into(),
                source_url: url.clone(),
                resolved_query: url,
                thumbnail_url: thumb,
            });
            continue;
        }
        match node {
            Value::Object(map) => {
                for v in map.values().rev() {
                    stack.push(v);
                }
            }
            Value::Array(arr) => {
                for v in arr.iter().rev() {
                    stack.push(v);
                }
            }
            _ => {}
        }
    }
    (playlist_bid, out)
}

pub fn artist_matches_exact(target: &str, candidate_artist: &str) -> bool {
    let norm = |s: &str| -> String {
        s.to_lowercase()
            .chars()
            .filter(|c| c.is_alphanumeric() || c.is_whitespace())
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    let t = norm(target);
    let c = norm(candidate_artist);
    if t.is_empty() || c.is_empty() {
        return false;
    }
    c == t
        || c.starts_with(&format!("{t} "))
        || c.ends_with(&format!(" {t}"))
        || c.contains(&format!(" {t} "))
}

/// Interleaves tracks across multiple artists in round-robin rounds, optionally shuffling
/// each artist's pool and the order within each round so listeners hear true multi-artist radio.
pub fn interleave_artist_tracks(
    mut pools: Vec<Vec<TrackDraft>>,
    total_limit: usize,
    shuffle: bool,
) -> Vec<TrackDraft> {
    if shuffle {
        for pool in &mut pools {
            for i in (1..pool.len()).rev() {
                let b = *uuid::Uuid::new_v4().as_bytes();
                let j = u64::from_le_bytes(b[0..8].try_into().unwrap()) as usize % (i + 1);
                pool.swap(i, j);
            }
        }
    }
    let mut result = Vec::new();
    let mut seen_urls = HashSet::new();
    let max_rounds = pools.iter().map(Vec::len).max().unwrap_or(0);
    for round in 0..max_rounds {
        let mut order: Vec<usize> = (0..pools.len()).collect();
        if shuffle && order.len() > 1 {
            for i in (1..order.len()).rev() {
                let b = *uuid::Uuid::new_v4().as_bytes();
                let j = u64::from_le_bytes(b[0..8].try_into().unwrap()) as usize % (i + 1);
                order.swap(i, j);
            }
        }
        for idx in order {
            if result.len() >= total_limit {
                return result;
            }
            if let Some(track) = pools[idx].get(round)
                && seen_urls.insert(track.source_url.clone())
            {
                result.push(track.clone());
            }
        }
    }
    result
}

fn format_count(n: i64) -> String {
    if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{:.1}K", n as f64 / 1_000.0)
    } else {
        n.to_string()
    }
}

pub fn parse_youtube_search_json(val: &Value, limit: usize, source_tag: &str) -> Vec<TrackDraft> {
    let mut out = Vec::new();
    let sections = val
        .get("contents")
        .and_then(|c| c.get("twoColumnSearchResultsRenderer"))
        .and_then(|r| r.get("primaryContents"))
        .and_then(|p| p.get("sectionListRenderer"))
        .and_then(|s| s.get("contents"))
        .and_then(Value::as_array);
    let Some(sections) = sections else {
        return out;
    };
    for sec in sections {
        let Some(items) = sec
            .get("itemSectionRenderer")
            .and_then(|i| i.get("contents"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for item in items {
            if out.len() >= limit {
                return out;
            }
            let Some(vr) = item.get("videoRenderer") else {
                continue;
            };
            let Some(vid) = vr.get("videoId").and_then(Value::as_str) else {
                continue;
            };
            let title = yt_runs_text(vr.get("title"));
            if title.is_empty() {
                continue;
            }
            let artist = yt_runs_text(vr.get("ownerText"))
                .if_empty_then(|| yt_runs_text(vr.get("shortBylineText")));
            let dur_txt = vr
                .get("lengthText")
                .and_then(|l| l.get("simpleText"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let thumb = vr
                .get("thumbnail")
                .and_then(|t| t.get("thumbnails"))
                .and_then(Value::as_array)
                .and_then(|a| a.last())
                .and_then(|t| t.get("url"))
                .and_then(Value::as_str)
                .map(String::from)
                .or_else(|| Some(format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")));
            let url = format!("https://www.youtube.com/watch?v={vid}");
            out.push(TrackDraft {
                title: title.chars().take(200).collect(),
                artist: artist.chars().take(120).collect(),
                duration_ms: parse_duration_text_ms(dur_txt),
                source: source_tag.to_string(),
                source_url: url.clone(),
                resolved_query: url,
                thumbnail_url: thumb,
            });
        }
    }
    out
}

pub fn parse_ytmusic_search_json(val: &Value, limit: usize) -> Vec<TrackDraft> {
    let mut out = Vec::new();
    let tabs = val
        .get("contents")
        .and_then(|c| c.get("tabbedSearchResultsRenderer"))
        .and_then(|t| t.get("tabs"))
        .and_then(Value::as_array);
    let Some(tabs) = tabs else {
        return out;
    };
    for tab in tabs {
        let Some(sections) = tab
            .get("tabRenderer")
            .and_then(|r| r.get("content"))
            .and_then(|c| c.get("sectionListRenderer"))
            .and_then(|s| s.get("contents"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for sec in sections {
            let Some(contents) = sec
                .get("musicShelfRenderer")
                .and_then(|m| m.get("contents"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            for item in contents {
                if out.len() >= limit {
                    return out;
                }
                let Some(row) = item.get("musicResponsiveListItemRenderer") else {
                    continue;
                };
                let vid = row
                    .get("playlistItemData")
                    .and_then(|p| p.get("videoId"))
                    .and_then(Value::as_str);
                let Some(vid) = vid else {
                    continue;
                };
                let cols = row
                    .get("flexColumns")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let title = cols
                    .first()
                    .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                    .map(|r| yt_runs_text(r.get("text")))
                    .unwrap_or_default();
                if title.is_empty() {
                    continue;
                }
                let subtitle = cols
                    .get(1)
                    .and_then(|c| c.get("musicResponsiveListItemFlexColumnRenderer"))
                    .map(|r| yt_runs_text(r.get("text")))
                    .unwrap_or_default();
                let parts: Vec<&str> = subtitle.split(" • ").map(str::trim).collect();
                let artist = parts.first().copied().unwrap_or_default().to_string();
                let dur_ms = parts
                    .iter()
                    .rev()
                    .find(|p| p.contains(':'))
                    .map(|p| parse_duration_text_ms(p))
                    .unwrap_or(0);
                let thumb = row
                    .get("thumbnail")
                    .and_then(|t| t.get("musicThumbnailRenderer"))
                    .and_then(|m| m.get("thumbnail"))
                    .and_then(|t| t.get("thumbnails"))
                    .and_then(Value::as_array)
                    .and_then(|a| a.last())
                    .and_then(|t| t.get("url"))
                    .and_then(Value::as_str)
                    .map(String::from)
                    .or_else(|| Some(format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")));
                let url = format!("https://music.youtube.com/watch?v={vid}");
                out.push(TrackDraft {
                    title: title.chars().take(200).collect(),
                    artist: artist.chars().take(120).collect(),
                    duration_ms: dur_ms,
                    source: "ytmusic".into(),
                    source_url: url.clone(),
                    resolved_query: url,
                    thumbnail_url: thumb,
                });
            }
        }
    }
    out
}

pub fn parse_youtube_playlist_json(val: &Value, source_tag: &str) -> Vec<TrackDraft> {
    let mut out = Vec::new();
    let mut seen_ids = HashSet::new();
    let mut stack = vec![val];
    while let Some(node) = stack.pop() {
        if out.len() >= MAX_PLAYLIST_ITEMS {
            break;
        }
        // Classic YouTube `playlistVideoRenderer`
        if let Some(pvr) = node.get("playlistVideoRenderer")
            && let Some(vid) = pvr.get("videoId").and_then(Value::as_str)
            && seen_ids.insert(vid.to_string())
        {
            let title = yt_runs_text(pvr.get("title"));
            if !title.is_empty() && title != "[Deleted video]" && title != "[Private video]" {
                let artist = yt_runs_text(pvr.get("shortBylineText"));
                let dur_ms = pvr
                    .get("lengthSeconds")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(|s| s * 1000)
                    .unwrap_or_else(|| {
                        let t = pvr
                            .get("lengthText")
                            .and_then(|l| l.get("simpleText"))
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        parse_duration_text_ms(t)
                    });
                let url = format!("https://www.youtube.com/watch?v={vid}");
                out.push(TrackDraft {
                    title: title.chars().take(200).collect(),
                    artist: artist.chars().take(120).collect(),
                    duration_ms: dur_ms,
                    source: source_tag.to_string(),
                    source_url: url.clone(),
                    resolved_query: url,
                    thumbnail_url: Some(format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")),
                });
            }
            continue;
        }
        // Modern YouTube `lockupViewModel` (2025/2026 playlist schema)
        if let Some(lvm) = node.get("lockupViewModel")
            && let Some(vid) = lvm.get("contentId").and_then(Value::as_str)
            && vid.len() == 11
            && lvm.get("contentType").and_then(Value::as_str) == Some("LOCKUP_CONTENT_TYPE_VIDEO")
            && seen_ids.insert(vid.to_string())
        {
            let meta = lvm
                .get("metadata")
                .and_then(|m| m.get("lockupMetadataViewModel"));
            let title = meta
                .and_then(|m| m.get("title"))
                .and_then(|t| t.get("content"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim();
            if !title.is_empty() && title != "[Deleted video]" && title != "[Private video]" {
                let artist = meta
                    .and_then(|m| m.get("metadata"))
                    .and_then(|m| m.get("contentMetadataViewModel"))
                    .and_then(|c| c.get("metadataRows"))
                    .and_then(Value::as_array)
                    .and_then(|rows| rows.first())
                    .and_then(|r| r.get("metadataParts"))
                    .and_then(Value::as_array)
                    .and_then(|parts| parts.first())
                    .and_then(|p| p.get("text"))
                    .and_then(|t| t.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim();
                let dur_txt = lvm
                    .get("contentImage")
                    .and_then(|c| c.get("thumbnailViewModel"))
                    .and_then(|t| t.get("overlays"))
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(|o| o.get("thumbnailBottomOverlayViewModel"))
                    .and_then(|b| b.get("badges"))
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(|b| b.get("thumbnailBadgeViewModel"))
                    .and_then(|t| t.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let thumb = lvm
                    .get("contentImage")
                    .and_then(|c| c.get("thumbnailViewModel"))
                    .and_then(|t| t.get("image"))
                    .and_then(|i| i.get("sources"))
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.last())
                    .and_then(|s| s.get("url"))
                    .and_then(Value::as_str)
                    .map(String::from)
                    .or_else(|| Some(format!("https://i.ytimg.com/vi/{vid}/hqdefault.jpg")));
                let url = format!("https://www.youtube.com/watch?v={vid}");
                out.push(TrackDraft {
                    title: title.chars().take(200).collect(),
                    artist: artist.chars().take(120).collect(),
                    duration_ms: parse_duration_text_ms(dur_txt),
                    source: source_tag.to_string(),
                    source_url: url.clone(),
                    resolved_query: url,
                    thumbnail_url: thumb,
                });
            }
            continue;
        }
        match node {
            Value::Object(map) => {
                for v in map.values().rev() {
                    stack.push(v);
                }
            }
            Value::Array(arr) => {
                for v in arr.iter().rev() {
                    stack.push(v);
                }
            }
            _ => {}
        }
    }
    out
}

fn format_api_err(e: &ApiError) -> String {
    match e {
        ApiError::BadRequest(m) => (*m).to_string(),
        ApiError::BadRequestMsg(m) | ApiError::Internal(m) => m.clone(),
        ApiError::ServiceUnavailable(m) => (*m).to_string(),
        ApiError::Forbidden(m) => (*m).to_string(),
        _ => "resolver error".to_string(),
    }
}

fn count_audio_formats(player_json: &Value) -> (usize, usize) {
    let Some(formats) = player_json
        .get("streamingData")
        .and_then(|s| s.get("adaptiveFormats"))
        .and_then(Value::as_array)
    else {
        return (0, 0);
    };
    let mut direct = 0usize;
    let mut ciphered = 0usize;
    for f in formats {
        let mime = f
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !mime.starts_with("audio/") {
            continue;
        }
        if f.get("url").and_then(Value::as_str).is_some() {
            direct += 1;
        } else if f.get("signatureCipher").is_some() || f.get("cipher").is_some() {
            ciphered += 1;
        }
    }
    (direct, ciphered)
}

/// Returns only non-sensitive diagnostic flags from a YouTube media URL (never the URL, sig, or IP).
fn safe_googlevideo_flags(raw_url: &str) -> Value {
    let Ok(u) = Url::parse(raw_url) else {
        return Value::Null;
    };
    let mut has_n = false;
    let mut has_pot = false;
    let mut client = String::new();
    let mut gcr = String::new();
    for (k, v) in u.query_pairs() {
        match k.as_ref() {
            "n" => has_n = true,
            "pot" => has_pot = true,
            "c" => client = v.into_owned(),
            "gcr" => gcr = v.into_owned(),
            _ => {}
        }
    }
    json!({
        "has_n": has_n,
        "has_pot": has_pot,
        "client": if client.is_empty() { Value::Null } else { json!(client) },
        "gcr": if gcr.is_empty() { Value::Null } else { json!(gcr) },
    })
}

pub fn pick_best_audio_format(player_json: &Value, webpage_url: &str) -> Option<ResolvedStream> {
    let formats = player_json
        .get("streamingData")
        .and_then(|s| s.get("adaptiveFormats"))
        .and_then(Value::as_array)?;

    let mut best: Option<(i64, ResolvedStream)> = None;
    for f in formats {
        let Some(url) = f.get("url").and_then(Value::as_str) else {
            // Skip ciphered URLs without signatureCipher JS solver — next profile/fallback handles them.
            continue;
        };
        let mime_full = f
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !mime_full.starts_with("audio/") {
            continue;
        }
        let bitrate = f
            .get("bitrate")
            .or_else(|| f.get("averageBitrate"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let (ext, codec_bonus) = if mime_full.contains("webm") {
            ("webm", 5_000)
        } else if mime_full.contains("mp4") {
            ("m4a", 2_000)
        } else if mime_full.contains("ogg") {
            ("ogg", 3_000)
        } else {
            ("webm", 0)
        };
        let content_length = f
            .get("contentLength")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| f.get("contentLength").and_then(Value::as_u64));
        let score = bitrate + codec_bonus;
        if best.as_ref().is_none_or(|(b, _)| score > *b) {
            best = Some((
                score,
                ResolvedStream {
                    content_length,
                    ..ResolvedStream::direct(
                        url.to_string(),
                        ext.to_string(),
                        webpage_url.to_string(),
                    )
                },
            ));
        }
    }
    best.map(|(_, s)| s)
}

fn pick_invidious_audio(val: &Value, webpage_url: &str) -> Option<ResolvedStream> {
    let arr = val.get("adaptiveFormats").and_then(Value::as_array)?;
    let mut best: Option<(i64, ResolvedStream)> = None;
    for f in arr {
        let t = f.get("type").and_then(Value::as_str).unwrap_or_default();
        let Some(url) = f.get("url").and_then(Value::as_str) else {
            continue;
        };
        if !t.starts_with("audio/") {
            continue;
        }
        let bitrate = f
            .get("bitrate")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let ext = if t.contains("webm") { "webm" } else { "m4a" };
        if best.as_ref().is_none_or(|(b, _)| bitrate > *b) {
            best = Some((
                bitrate,
                ResolvedStream::direct(url.to_string(), ext.into(), webpage_url.to_string()),
            ));
        }
    }
    best.map(|(_, s)| s)
}

fn pick_piped_audio(val: &Value, webpage_url: &str) -> Option<ResolvedStream> {
    let arr = val.get("audioStreams").and_then(Value::as_array)?;
    let mut best: Option<(i64, ResolvedStream)> = None;
    for f in arr {
        let Some(url) = f.get("url").and_then(Value::as_str) else {
            continue;
        };
        let bitrate = f.get("bitrate").and_then(Value::as_i64).unwrap_or(0);
        let mime_raw = f
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("audio/webm");
        let ext = if mime_raw.contains("webm") {
            "webm"
        } else if mime_raw.contains("mp4") || mime_raw.contains("m4a") {
            "m4a"
        } else {
            "ogg"
        };
        if best.as_ref().is_none_or(|(b, _)| bitrate > *b) {
            best = Some((
                bitrate,
                ResolvedStream::direct(url.to_string(), ext.into(), webpage_url.to_string()),
            ));
        }
    }
    best.map(|(_, s)| s)
}

pub fn extract_sc_client_id(js: &str) -> Option<String> {
    for needle in [r#"client_id:""#, r#"client_id='"#, "client_id="] {
        let mut cursor = 0usize;
        while let Some(pos) = js[cursor..].find(needle) {
            let start = cursor + pos + needle.len();
            let rest = &js[start..];
            let cand: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric())
                .collect();
            if cand.len() == 32 {
                return Some(cand);
            }
            cursor = start;
        }
    }
    None
}

pub fn draft_from_sc_track(t: &Value) -> Option<TrackDraft> {
    let title = t.get("title").and_then(Value::as_str)?.trim();
    if title.is_empty() {
        return None;
    }
    let permalink = t.get("permalink_url").and_then(Value::as_str)?;
    let artist = t
        .get("user")
        .and_then(|u| u.get("username"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    let dur_ms = t.get("duration").and_then(Value::as_i64).unwrap_or(0);
    let artwork = t
        .get("artwork_url")
        .and_then(Value::as_str)
        .map(|u| u.replace("-large", "-t500x500"))
        .or_else(|| {
            t.get("user")
                .and_then(|u| u.get("avatar_url"))
                .and_then(Value::as_str)
                .map(String::from)
        });
    Some(TrackDraft {
        title: title.chars().take(200).collect(),
        artist: artist.chars().take(120).collect(),
        duration_ms: dur_ms,
        source: "soundcloud".into(),
        source_url: permalink.to_string(),
        resolved_query: permalink.to_string(),
        thumbnail_url: artwork,
    })
}

/// Returns true if `cand_title` looks like a remix/cover/slowed/live/etc. variant when
/// `target_title` did NOT ask for that variant.
pub fn is_unwanted_variant(target_title: &str, cand_title: &str) -> bool {
    let t = target_title.to_lowercase();
    let c = cand_title.to_lowercase();
    for bad in [
        "remix",
        "mashup",
        "bootleg",
        "sped up",
        "speed up",
        "slowed",
        "reverb",
        "nightcore",
        "8d audio",
        "cover",
        "karaoke",
        "instrumental",
        "1 hour",
        "reaction",
        "tutorial",
        "acoustic",
        "live",
        "flip",
        "demo",
        "radio edit",
    ] {
        if c.contains(bad) && !t.contains(bad) {
            return true;
        }
    }
    false
}

/// Muse-style candidate scoring for matching a Spotify track to the best YouTube/YT Music audio.
pub fn score_track_match(
    target_title: &str,
    target_artist: &str,
    target_duration_ms: i64,
    cand: &TrackDraft,
) -> i64 {
    let norm = |s: &str| -> String {
        s.to_lowercase()
            .chars()
            .map(|c| if c.is_alphanumeric() { c } else { ' ' })
            .collect()
    };
    let tokens = |s: &str| -> HashSet<String> {
        norm(s)
            .split_whitespace()
            .filter(|w| w.len() >= 2)
            .map(String::from)
            .collect()
    };

    let t_title = norm(target_title);
    let t_artist = norm(target_artist);
    let c_title = norm(&cand.title);
    let c_artist = norm(&cand.artist);

    let mut score = 0i64;
    let title_tokens = tokens(target_title);
    let cand_title_tokens = tokens(&cand.title);
    let overlap_title = title_tokens.intersection(&cand_title_tokens).count() as i64;
    score += overlap_title * 30;

    let artist_tokens = tokens(target_artist);
    let cand_artist_tokens = tokens(&format!("{} {}", cand.artist, cand.title));
    let overlap_artist = artist_tokens.intersection(&cand_artist_tokens).count() as i64;
    score += overlap_artist * 20;

    if !t_title.trim().is_empty() && c_title.contains(t_title.trim()) {
        score += 40;
    }
    if !t_artist.trim().is_empty() && c_artist.contains(t_artist.trim()) {
        score += 35;
    }

    if cand.source == "ytmusic" {
        score += 25;
    }
    if c_title.contains("official audio") || c_title.contains("audio") || c_artist.contains("topic")
    {
        score += 20;
    }

    // Penalize unwanted variants (remix, cover, slowed, live, etc.) unless requested.
    if is_unwanted_variant(&t_title, &c_title) {
        score -= 85;
    }

    // Duration proximity scoring.
    if target_duration_ms > 0 && cand.duration_ms > 0 {
        let diff_secs = ((target_duration_ms - cand.duration_ms).abs()) / 1000;
        if diff_secs <= 5 {
            score += 60;
        } else if diff_secs <= 15 {
            score += 30;
        } else if diff_secs <= 30 {
            score += 10;
        } else if diff_secs > 60 {
            score -= 60;
        }
    }

    score
}

fn extract_json_after_marker(html: &str, marker: &str) -> Option<Value> {
    let start = html.find(marker)? + marker.len();
    let rest = &html[start..];
    let bytes = rest.as_bytes();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut esc = false;
    for (i, &b) in bytes.iter().enumerate() {
        if in_str {
            if esc {
                esc = false;
            } else if b == b'\\' {
                esc = true;
            } else if b == b'"' {
                in_str = false;
            }
            continue;
        }
        match b {
            b'"' => in_str = true,
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return serde_json::from_str(&rest[..=i]).ok();
                }
            }
            _ => {}
        }
    }
    None
}

fn yt_runs_text(v: Option<&Value>) -> String {
    let Some(v) = v else { return String::new() };
    if let Some(s) = v.get("simpleText").and_then(Value::as_str) {
        return s.trim().to_string();
    }
    if let Some(arr) = v.get("runs").and_then(Value::as_array) {
        return arr
            .iter()
            .filter_map(|r| r.get("text").and_then(Value::as_str))
            .collect::<String>()
            .trim()
            .to_string();
    }
    String::new()
}

trait EmptyFallback {
    fn if_empty_then<F: FnOnce() -> String>(self, f: F) -> String;
}
impl EmptyFallback for String {
    fn if_empty_then<F: FnOnce() -> String>(self, f: F) -> String {
        if self.is_empty() { f() } else { self }
    }
}

fn clean_youtube_title(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    for noise in [
        "(Official Music Video)",
        "[Official Music Video]",
        "(Official Lyric Video)",
        "[Official Lyric Video]",
        "(Official Visualizer)",
        "[Official Visualizer]",
        "(Official Video)",
        "[Official Video]",
        "(Official Audio)",
        "[Official Audio]",
        "(Music Video)",
        "[Music Video]",
        "(Lyric Video)",
        "[Lyric Video]",
        "(Lyrics)",
        "[Lyrics]",
        "(Visualizer)",
        "[Visualizer]",
        "(Full Audio)",
        "[Full Audio]",
        "(Full Video)",
        "[Full Video]",
        "(4K Remaster)",
        "(Official)",
        "[Official]",
        "(Audio)",
        "[Audio]",
        "(Video)",
        "[Video]",
        "(4K)",
        "[4K]",
        "(HD)",
        "[HD]",
        "(HQ)",
        "[HQ]",
        "(MV)",
        "[MV]",
        "Official Music Video",
        "Official Video",
        "Official Audio",
        "Music Video",
    ] {
        let lower_noise = noise.to_ascii_lowercase();
        while let Some(pos) = s.to_ascii_lowercase().find(&lower_noise) {
            // `to_ascii_lowercase` preserves byte offsets for UTF-8 strings with ASCII needles.
            if !s.is_char_boundary(pos) || !s.is_char_boundary(pos + noise.len()) {
                break;
            }
            s.replace_range(pos..pos + noise.len(), " ");
        }
    }
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn normalize_query_spacing(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Prevents SoundCloud fallback from substituting a completely different song by the same
/// artist when only generic words (e.g. `"the"`, `"me"`, `"man"`, `"من"`) overlap.
fn has_distinctive_title_match(
    expected_title: &str,
    expected_artist: &str,
    cand_title: &str,
) -> bool {
    let stopwords: HashSet<&str> = [
        "the", "and", "for", "with", "feat", "ft", "from", "you", "your", "are", "was", "not",
        "but", "his", "her", "its", "our", "all", "new", "one", "out", "now", "let", "get", "man",
        "من", "تو", "ما", "با", "به", "از", "در", "که", "را", "این", "آن", "هم", "شد", "بود",
        "ولی", "یا", "تا", "بر", "بی", "ای",
    ]
    .into_iter()
    .collect();

    let norm_tokens = |s: &str| -> HashSet<String> {
        s.to_lowercase()
            .chars()
            .map(|c| if c.is_alphanumeric() { c } else { ' ' })
            .collect::<String>()
            .split_whitespace()
            .filter(|w| w.chars().count() >= 2)
            .map(String::from)
            .collect()
    };

    let artist_toks = norm_tokens(expected_artist);
    let cand_toks = norm_tokens(cand_title);

    // Split mixed-script titles so matching ALL distinctive tokens of EITHER script suffices.
    let latin_part: String = expected_title
        .chars()
        .map(|c| if c.is_ascii() { c } else { ' ' })
        .collect();
    let non_latin_part: String = expected_title
        .chars()
        .map(|c| if !c.is_ascii() { c } else { ' ' })
        .collect();

    let check_part = |part: &str| -> Option<bool> {
        let mut distinctive: Vec<String> = norm_tokens(part)
            .into_iter()
            .filter(|t| !artist_toks.contains(t) && !stopwords.contains(t.as_str()))
            .collect();
        if distinctive.is_empty() {
            // Fall back to all non-artist tokens in this script if every word is a stopword.
            distinctive = norm_tokens(part)
                .into_iter()
                .filter(|t| !artist_toks.contains(t))
                .collect();
        }
        if distinctive.is_empty() {
            return None;
        }
        let hits = distinctive
            .iter()
            .filter(|t| cand_toks.contains(*t))
            .count();
        let required = if distinctive.len() <= 2 {
            distinctive.len()
        } else {
            (distinctive.len() * 6).div_ceil(10)
        };
        Some(hits >= required)
    };

    let l = check_part(&latin_part);
    let nl = check_part(&non_latin_part);
    matches!((l, nl), (Some(true), _) | (_, Some(true)) | (None, None))
}

/// Builds clean, deduplicated fallback search queries for SoundCloud so noisy mixed-script
/// YouTube titles like `"Artist - Track (Music Video) هنرمند - آهنگ"` still match cleanly.
fn build_soundcloud_fallback_queries(expected_title: &str, expected_artist: &str) -> Vec<String> {
    let clean = clean_youtube_title(expected_title);
    let artist = expected_artist.trim();
    let artist_lower = artist.to_lowercase();

    let push_unique = |out: &mut Vec<String>, candidate: String| {
        let norm = normalize_query_spacing(&candidate);
        if norm.chars().count() < 2 {
            return;
        }
        let key = norm.to_lowercase();
        if !out.iter().any(|x| x.to_lowercase() == key) {
            out.push(norm);
        }
    };

    let mut out = Vec::new();
    let title_has_artist = !artist_lower.is_empty() && clean.to_lowercase().contains(&artist_lower);
    let primary_combined = if !artist.is_empty() && !title_has_artist && !clean.is_empty() {
        format!("{artist} {clean}")
    } else if !clean.is_empty() {
        clean.clone()
    } else {
        artist.to_string()
    };

    // Split mixed-script titles (e.g. Latin + Persian/Arabic) so SoundCloud's index can match
    // either script cleanly instead of returning 0 hits for the concatenated string.
    let latin_only: String = clean
        .chars()
        .map(|c| if c.is_ascii() { c } else { ' ' })
        .collect();
    let non_latin_only: String = clean
        .chars()
        .map(|c| if !c.is_ascii() { c } else { ' ' })
        .collect();
    let has_latin = latin_only.chars().any(|c| c.is_ascii_alphanumeric());
    let has_non_latin = non_latin_only.chars().any(|c| c.is_alphanumeric());

    if has_latin && has_non_latin {
        let latin_clean = normalize_query_spacing(&latin_only);
        if !artist.is_empty() && !latin_clean.to_lowercase().contains(&artist_lower) {
            push_unique(&mut out, format!("{artist} {latin_clean}"));
        } else {
            push_unique(&mut out, latin_clean);
        }
        push_unique(&mut out, non_latin_only);
    }

    push_unique(&mut out, primary_combined);

    // If the title follows `"Artist - Song"`, also try just `"Artist Song"` (after splitting on `-`).
    if let Some((left, right)) = clean.split_once(" - ") {
        let right_latin = normalize_query_spacing(
            &right
                .chars()
                .map(|c| if c.is_ascii() { c } else { ' ' })
                .collect::<String>(),
        );
        if !right_latin.is_empty() {
            if !artist.is_empty() {
                push_unique(&mut out, format!("{artist} {right_latin}"));
            } else {
                push_unique(&mut out, format!("{left} {right_latin}"));
            }
        }
    }

    out.truncate(4);
    out
}

fn guess_audio_ext_from_url(url: &str) -> &'static str {
    let lower = url.to_ascii_lowercase();
    let path = lower.split('?').next().unwrap_or(&lower);
    if path.ends_with(".opus") {
        "opus"
    } else if path.ends_with(".webm") {
        "webm"
    } else if path.ends_with(".m4a") || path.ends_with(".mp4") {
        "m4a"
    } else if path.ends_with(".ogg") {
        "ogg"
    } else {
        "mp3"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn youtube_id_and_playlist_extraction() {
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PL123"),
            Some("dQw4w9WgXcQ".into())
        );
        assert_eq!(
            extract_youtube_video_id("https://music.youtube.com/watch?v=dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".into())
        );
        assert_eq!(
            extract_youtube_video_id("https://youtu.be/dQw4w9WgXcQ?t=42"),
            Some("dQw4w9WgXcQ".into())
        );
        assert_eq!(
            extract_youtube_playlist_id(
                "https://music.youtube.com/playlist?list=PLrAXtmErZgOeiKm4sgNOknGvNjby9efdf"
            ),
            Some("PLrAXtmErZgOeiKm4sgNOknGvNjby9efdf".into())
        );
    }

    #[test]
    fn duration_parser_handles_mm_ss_and_hh_mm_ss() {
        assert_eq!(parse_duration_text_ms("3:45"), 225_000);
        assert_eq!(parse_duration_text_ms("1:02:03"), 3_723_000);
        assert_eq!(parse_duration_text_ms("invalid"), 0);
    }

    #[test]
    fn pick_best_audio_prefers_opus_webm_and_skips_ciphered() {
        let player = json!({
            "streamingData": {
                "adaptiveFormats": [
                    { "mimeType": "video/mp4; codecs=\"avc1\"", "bitrate": 900000, "url": "https://example.com/v.mp4" },
                    { "mimeType": "audio/webm; codecs=\"opus\"", "bitrate": 160000, "signatureCipher": "s=abc" },
                    { "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"", "bitrate": 128000, "url": "https://example.com/a.m4a" },
                    { "mimeType": "audio/webm; codecs=\"opus\"", "bitrate": 128000, "url": "https://example.com/a.webm" }
                ]
            }
        });
        let s = pick_best_audio_format(&player, "https://youtu.be/abc").unwrap();
        assert_eq!(s.ext, "webm");
        assert_eq!(s.url, "https://example.com/a.webm");
    }

    #[test]
    fn spotify_to_youtube_scorer_picks_official_track_over_cover() {
        let cover = TrackDraft {
            title: "Midnight City (Acoustic Cover)".into(),
            artist: "Random Cover Guy".into(),
            duration_ms: 210_000,
            source: "youtube".into(),
            source_url: "https://youtu.be/cover".into(),
            resolved_query: "https://youtu.be/cover".into(),
            thumbnail_url: None,
        };
        let official = TrackDraft {
            title: "Midnight City".into(),
            artist: "M83".into(),
            duration_ms: 243_000,
            source: "ytmusic".into(),
            source_url: "https://music.youtube.com/watch?v=real".into(),
            resolved_query: "https://music.youtube.com/watch?v=real".into(),
            thumbnail_url: None,
        };
        assert!(
            score_track_match("Midnight City", "M83", 243_000, &official)
                > score_track_match("Midnight City", "M83", 243_000, &cover)
        );
    }

    #[test]
    fn soundcloud_client_id_extractor_finds_32_char_id() {
        let js = r#"foo({client_id:"aBcDeFgHiJkLmNoPqRsTuVwXyZ123456",bar:1})"#;
        assert_eq!(
            extract_sc_client_id(js),
            Some("aBcDeFgHiJkLmNoPqRsTuVwXyZ123456".into())
        );
    }

    #[test]
    fn youtube_search_parser_extracts_tracks() {
        let val = json!({
            "contents": {
                "twoColumnSearchResultsRenderer": {
                    "primaryContents": {
                        "sectionListRenderer": {
                            "contents": [{
                                "itemSectionRenderer": {
                                    "contents": [{
                                        "videoRenderer": {
                                            "videoId": "dQw4w9WgXcQ",
                                            "title": { "runs": [{ "text": "Never Gonna Give You Up" }] },
                                            "ownerText": { "runs": [{ "text": "Rick Astley" }] },
                                            "lengthText": { "simpleText": "3:33" }
                                        }
                                    }]
                                }
                            }]
                        }
                    }
                }
            }
        });
        let tracks = parse_youtube_search_json(&val, 5, "youtube");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].title, "Never Gonna Give You Up");
        assert_eq!(tracks[0].artist, "Rick Astley");
        assert_eq!(tracks[0].duration_ms, 213_000);
    }

    #[test]
    fn artist_matching_and_interleaving_work_accurately() {
        assert!(artist_matches_exact("Daft Punk", "Daft Punk"));
        assert!(artist_matches_exact(
            "Daft Punk",
            "Daft Punk & Pharrell Williams"
        ));
        assert!(!artist_matches_exact("Daft Punk", "Daft Cover Band"));
        assert!(!artist_matches_exact("Hayedeh", "Mahasti"));

        // Remix / cover / slowed tracks must be rejected unless requested.
        assert!(is_unwanted_variant(
            "Tehran Mibinamet",
            "Tehran Mibinamet (Remix)"
        ));
        assert!(is_unwanted_variant(
            "Midnight City",
            "Midnight City - Slowed + Reverb"
        ));
        assert!(!is_unwanted_variant(
            "Tehran Mibinamet Remix",
            "Tehran Mibinamet (Club Remix)"
        ));

        let mk = |artist: &str, id: &str| TrackDraft {
            title: format!("{artist} {id}"),
            artist: artist.into(),
            duration_ms: 180_000,
            source: "ytmusic".into(),
            source_url: format!("https://music.youtube.com/watch?v={id}"),
            resolved_query: format!("https://music.youtube.com/watch?v={id}"),
            thumbnail_url: None,
        };
        let mixed = interleave_artist_tracks(
            vec![
                vec![mk("A", "a1"), mk("A", "a2")],
                vec![mk("B", "b1"), mk("B", "b2")],
            ],
            4,
            false,
        );
        assert_eq!(mixed[0].artist, "A");
        assert_eq!(mixed[1].artist, "B");
        assert_eq!(mixed[2].artist, "A");
        assert_eq!(mixed[3].artist, "B");
    }

    #[test]
    fn cookie_normalizer_handles_raw_and_netscape_formats() {
        let raw = "Cookie: SID=abc; SAPISID=xyz123; __Secure-3PAPISID=p3xyz";
        let norm = normalize_cookie_input(raw);
        assert_eq!(norm, "SID=abc; SAPISID=xyz123; __Secure-3PAPISID=p3xyz");
        let stats = inspect_cookie_stats(Some(&norm));
        assert!(stats.configured);
        assert_eq!(stats.cookie_count, 3);
        assert!(stats.looks_authenticated);
        assert!(stats.auth_keys.contains(&"SAPISID".to_string()));

        let netscape = "\
# Netscape HTTP Cookie File
.youtube.com\tTRUE\t/\tTRUE\t1999999999\tSAPISID\tabcdef
#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t1999999999\t__Secure-3PSID\tsecval
.unrelated.example\tTRUE\t/\tFALSE\t1999999999\tTRACK\tnope
";
        let parsed = normalize_cookie_input(netscape);
        assert!(parsed.contains("SAPISID=abcdef"));
        assert!(parsed.contains("__Secure-3PSID=secval"));
        assert!(!parsed.contains("TRACK=nope"));
        let ns_stats = inspect_cookie_stats(Some(&parsed));
        assert_eq!(ns_stats.cookie_count, 2);
        assert!(ns_stats.looks_authenticated);
    }

    #[tokio::test]
    async fn proxy_validation_redaction_and_ssrf_guard() {
        assert_eq!(
            validate_proxy_url("socks5h://user:pass@127.0.0.1:1080").unwrap(),
            "socks5h://user:pass@127.0.0.1:1080"
        );
        assert_eq!(
            validate_proxy_url("http://proxy.example.com:8080").unwrap(),
            "http://proxy.example.com:8080"
        );
        assert!(validate_proxy_url("ftp://proxy.example.com:21").is_err());
        assert!(validate_proxy_url("127.0.0.1:1080").is_err());
        assert!(validate_proxy_url("socks5h://bad host:1080").is_err());

        let info = parse_proxy_info(Some("socks5h://myuser:supersecret@10.0.0.2:1080"));
        assert!(info.configured);
        assert_eq!(info.scheme, "socks5h");
        assert!(info.has_auth);
        assert!(info.remote_dns);
        assert_eq!(info.endpoint_redacted, "socks5h://***@10.0.0.2:1080");
        assert!(!info.endpoint_redacted.contains("supersecret"));

        let socks_local = parse_proxy_info(Some("socks5://127.0.0.1:1080"));
        assert!(socks_local.configured);
        assert!(!socks_local.remote_dns);
        assert!(!socks_local.has_auth);

        // When routing through a proxy, hostnames skip local DNS (avoiding poisoned
        // private IPs like 10.10.34.x), while literal local/private IPs remain blocked.
        assert!(
            validate_public_http_url_with_proxy("https://music.youtube.com/watch?v=abc", true)
                .await
                .is_ok()
        );
        assert!(
            validate_public_http_url_with_proxy("http://localhost:8080/secret", true)
                .await
                .is_err()
        );
        assert!(
            validate_public_http_url_with_proxy("http://127.0.0.1/admin", true)
                .await
                .is_err()
        );
        assert!(
            validate_public_http_url_with_proxy("http://10.10.34.34/", true)
                .await
                .is_err()
        );
    }

    #[test]
    fn cookie_pool_parsing_failover_classification_and_cooldown_order() {
        // Legacy single cookie
        let single = parse_cookie_pool("SAPISID=aaa; SID=bbb");
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].label, "Primary Cookie");

        // Separator-delimited multi-cookie paste
        let multi = parse_cookie_pool("SAPISID=first; SID=1\n---\nSAPISID=second; SID=2");
        assert_eq!(multi.len(), 2);
        assert!(multi[0].value.contains("first"));
        assert!(multi[1].value.contains("second"));

        // JSON pool roundtrip preserves custom labels and IDs
        let encoded = serialize_cookie_pool(&[
            CookieEntry {
                id: "ck_a".into(),
                label: "Main Account".into(),
                value: "SAPISID=111; SID=x".into(),
            },
            CookieEntry {
                id: "ck_b".into(),
                label: "Backup Account".into(),
                value: "SAPISID=222; SID=y".into(),
            },
        ]);
        let decoded = parse_cookie_pool(&encoded);
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].id, "ck_a");
        assert_eq!(decoded[0].label, "Main Account");
        assert_eq!(decoded[1].id, "ck_b");

        // Error classification
        assert!(classify_cookie_failure(Some(429), None).is_some());
        assert!(classify_cookie_failure(Some(403), None).is_some());
        assert!(
            classify_cookie_failure(None, Some("Sign in to confirm you're not a bot")).is_some()
        );
        assert!(classify_cookie_failure(None, Some("LOGIN_REQUIRED")).is_some());
        assert!(classify_cookie_failure(None, Some("Video unavailable")).is_none());

        // Cooldown ordering skips failed primary and promotes healthy backup first.
        let resolver = NativeResolver::from_env();
        resolver.apply_config(None, Some(encoded), None, vec![], vec![]);
        assert_eq!(
            resolver
                .ordered_cookie_candidates()
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>(),
            vec!["ck_a", "ck_b"]
        );
        resolver.mark_cookie_fail("ck_a", "ANDROID_VR: not a bot".into(), 300);
        assert_eq!(
            resolver
                .ordered_cookie_candidates()
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>(),
            vec!["ck_b", "ck_a"]
        );
        let views = resolver.cookie_pool_views();
        assert_eq!(views[0].health.state, "cooldown");
        assert!(views[0].health.cooldown_secs_left > 0);
        resolver.reset_cookie_health("ck_a");
        assert_eq!(
            resolver
                .ordered_cookie_candidates()
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>(),
            vec!["ck_a", "ck_b"]
        );
    }

    #[tokio::test]
    async fn probe_stream_url_rejects_403_accepts_206_and_sends_headers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 2048];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                assert!(
                    req.contains("range: bytes=0-1"),
                    "missing range header: {req}"
                );
                assert!(
                    req.contains("user-agent: test-agent/1.0"),
                    "missing ua: {req}"
                );
                assert!(
                    req.contains("origin: https://www.youtube.com"),
                    "missing origin: {req}"
                );
                assert!(
                    req.contains("referer: https://www.youtube.com/watch?v=abc"),
                    "missing referer: {req}"
                );
                if req.starts_with("get /blocked ") {
                    let _ = sock
                        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                        .await;
                } else {
                    let _ = sock
                        .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\n\r\nok")
                        .await;
                }
            }
        });

        let resolver = NativeResolver::from_env();
        resolver.apply_config(None, None, None, Vec::new(), Vec::new());
        let mk = |path: &str| ResolvedStream {
            user_agent: Some("Test-Agent/1.0".into()),
            origin: Some("https://www.youtube.com".into()),
            referer: Some("https://www.youtube.com/watch?v=abc".into()),
            ..ResolvedStream::direct(
                format!("http://{addr}{path}"),
                "webm".into(),
                "https://www.youtube.com/watch?v=abc".into(),
            )
        };

        assert_eq!(
            resolver.probe_stream_url_raw(&mk("/blocked")).await,
            Err(403)
        );
        assert_eq!(resolver.probe_stream_url_raw(&mk("/ok")).await, Ok(()));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn probe_stream_url_checks_past_youtube_256k_gate() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 2048];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
            assert!(
                req.contains("range: bytes=882923-882924"),
                "expected tail probe past YouTube cutoff, got: {req}"
            );
            let _ = sock
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .await;
        });

        let resolver = NativeResolver::from_env();
        resolver.apply_config(None, None, None, Vec::new(), Vec::new());
        let gated = ResolvedStream {
            content_length: Some(882_925),
            ..ResolvedStream::direct(
                format!("http://{addr}/gated"),
                "m4a".into(),
                "https://www.youtube.com/watch?v=testvideo11".into(),
            )
        };
        assert_eq!(resolver.probe_stream_url_raw(&gated).await, Err(403));
        server.await.unwrap();
    }

    #[test]
    fn soundcloud_fallback_queries_clean_mixed_script_youtube_titles() {
        let qs = build_soundcloud_fallback_queries(
            "SampleArtist - Song Title (Music Video) خواننده - نام آهنگ",
            "SampleArtist",
        );
        assert_eq!(qs[0], "SampleArtist Song Title");
        assert!(qs.iter().any(|q| q == "خواننده نام آهنگ"));
        assert!(
            qs.iter()
                .all(|q| !q.to_lowercase().contains("sampleartist sampleartist")),
            "must not duplicate artist: {qs:?}"
        );
        assert!(
            qs.iter().all(|q| !q.to_lowercase().contains("music video")),
            "must strip (Music Video): {qs:?}"
        );
    }

    #[test]
    fn distinctive_title_match_rejects_wrong_song_sharing_generic_word() {
        assert!(has_distinctive_title_match(
            "SampleArtist - Alpha Man خواننده - آلفا من",
            "SampleArtist",
            "Alpha Man",
        ));
        assert!(has_distinctive_title_match(
            "SampleArtist - Alpha Man آلفا من",
            "SampleArtist",
            "آلفا من",
        ));
        assert!(!has_distinctive_title_match(
            "SampleArtist - Alpha Man خواننده - آلفا من",
            "SampleArtist",
            "Beta Bara Man",
        ));
    }

    #[tokio::test]
    async fn ytdlp_sidecar_downloads_audio_with_auth_and_fails_over_cookie() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        assert_eq!(
            normalize_sidecar_url("http://127.0.0.1:4420/").unwrap(),
            "http://127.0.0.1:4420"
        );
        assert!(normalize_sidecar_url("ftp://127.0.0.1:4420").is_err());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    req.contains("Authorization: Bearer tok123")
                        || req.contains("authorization: Bearer tok123"),
                    "missing bearer auth: {req}"
                );
                if attempt == 0 {
                    assert!(
                        req.contains("CK_ONE"),
                        "expected first cookie on attempt 0: {req}"
                    );
                    let body = r#"{"error":"Sign in to confirm not a bot","cookie_error":true}"#;
                    let resp = format!(
                        "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    assert!(
                        req.contains("CK_TWO"),
                        "expected second cookie on attempt 1: {req}"
                    );
                    let audio = b"FAKE_WEBM_AUDIO";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: audio/webm\r\nX-Audio-Ext: webm\r\nContent-Length: {}\r\n\r\n",
                        audio.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.write_all(audio).await;
                }
            }
        });

        let pool = serde_json::json!([
            { "id": "ck_1", "label": "One", "value": "SAPISID=CK_ONE" },
            { "id": "ck_2", "label": "Two", "value": "SAPISID=CK_TWO" }
        ])
        .to_string();
        let resolver = NativeResolver::from_env();
        resolver.apply_config(None, Some(pool), None, Vec::new(), Vec::new());
        resolver.apply_sidecar_config(Some(format!("http://{addr}")), Some("tok123".into()));

        let temp = std::env::temp_dir().join(format!("tiscord-sc-test-{}", crate::new_id()));
        std::fs::create_dir_all(&temp).unwrap();
        let (path, _stream) = resolver
            .download_youtube_via_sidecar("testvideo11", &temp, "abc123")
            .await
            .expect("sidecar configured")
            .expect("second cookie succeeds");
        assert_eq!(path.extension().and_then(|s| s.to_str()), Some("webm"));
        assert_eq!(std::fs::read(&path).unwrap(), b"FAKE_WEBM_AUDIO");
        let views = resolver.cookie_pool_views();
        assert_eq!(views[0].health.state, "cooldown");
        assert_eq!(views[1].health.state, "healthy");

        let _ = std::fs::remove_dir_all(temp);
        server.await.unwrap();
    }
}
