//! Standalone Web Admin Console for `tiscord-music-bot`.
//! Protected by `MUSIC_BOT_ADMIN_PASSWORD` (constant-time check + in-memory session tokens).

use std::{collections::HashSet, sync::Arc};

use axum::{
    Json, Router,
    extract::{FromRequestParts, Multipart, Path, State},
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post, put},
};
use serde::Deserialize;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;

use crate::{
    bridge::BridgeHandle,
    config::BotConfig,
    engine::BotEngine,
    error::{ApiError, ApiResult},
    media_resolver::{normalize_cookie_input, normalize_sidecar_url, validate_proxy_url},
    new_id,
};

#[derive(Clone)]
pub struct AdminState {
    pub cfg: BotConfig,
    pub engine: BotEngine,
    pub bridge: BridgeHandle,
    pub sessions: Arc<RwLock<HashSet<String>>>,
}

pub struct AdminAuth;

impl FromRequestParts<AdminState> for AdminAuth {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AdminState,
    ) -> Result<Self, Self::Rejection> {
        if state.cfg.admin_password.is_none() {
            return Ok(AdminAuth);
        }
        let tok = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(ApiError::Unauthorized)?;
        if state.sessions.read().await.contains(tok) {
            Ok(AdminAuth)
        } else {
            Err(ApiError::Unauthorized)
        }
    }
}

pub fn routes() -> Router<AdminState> {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/", get(index_html))
        .route("/admin", get(index_html))
        .route("/admin/", get(index_html))
        .route("/admin/style.css", get(style_css))
        .route("/admin/app.js", get(app_js))
        .route("/api/admin/auth/info", get(auth_info))
        .route("/api/admin/login", post(login))
        .route("/api/admin/logout", post(logout))
        .route("/api/admin/overview", get(overview))
        .route("/api/admin/config", put(update_config))
        .route("/api/admin/proxy", delete(clear_proxy))
        .route("/api/admin/proxy/test", post(test_proxy))
        .route("/api/admin/cookies", post(add_cookie))
        .route("/api/admin/cookies/upload", post(upload_cookie))
        .route("/api/admin/cookies", delete(clear_cookies))
        .route("/api/admin/cookies/{id}", delete(remove_cookie))
        .route("/api/admin/cookies/{id}/move", post(move_cookie))
        .route(
            "/api/admin/cookies/{id}/reset-health",
            post(reset_cookie_health),
        )
        .route("/api/admin/sidecar", delete(clear_sidecar))
        .route("/api/admin/sidecar/test", post(test_sidecar))
        .route("/api/admin/youtube/debug", post(debug_youtube))
        .route("/api/admin/test", post(test_resolve))
        .route("/api/admin/cache/clear", post(clear_cache))
        .route("/api/admin/soundcloud/refresh", post(refresh_sc))
        .layer(axum::middleware::map_response(async |mut res: Response| {
            res.headers_mut().insert(
                header::X_CONTENT_TYPE_OPTIONS,
                header::HeaderValue::from_static("nosniff"),
            );
            res.headers_mut().insert(
                header::X_FRAME_OPTIONS,
                header::HeaderValue::from_static("DENY"),
            );
            res.headers_mut().insert(
                header::CONTENT_SECURITY_POLICY,
                header::HeaderValue::from_static(
                    "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'",
                ),
            );
            res
        }))
}

async fn healthz(State(s): State<AdminState>) -> Json<Value> {
    let br = s.bridge.status().await;
    Json(json!({
        "status": "ok",
        "service": "tiscord-music-bot",
        "version": env!("CARGO_PKG_VERSION"),
        "bridge_connected": br.connected,
    }))
}

async fn index_html() -> Html<&'static str> {
    Html(include_str!("../admin/index.html"))
}

async fn style_css() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        include_str!("../admin/style.css"),
    )
}

async fn app_js() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        include_str!("../admin/app.js"),
    )
}

async fn auth_info(State(s): State<AdminState>) -> Json<Value> {
    Json(json!({ "password_required": s.cfg.admin_password.is_some() }))
}

#[derive(Deserialize)]
struct LoginBody {
    password: String,
}

async fn login(State(s): State<AdminState>, Json(b): Json<LoginBody>) -> ApiResult<Json<Value>> {
    let Some(ref expected) = s.cfg.admin_password else {
        return Ok(Json(json!({ "token": "open", "password_required": false })));
    };
    let ok = expected.as_bytes().ct_eq(b.password.as_bytes()).unwrap_u8() == 1;
    if !ok {
        return Err(ApiError::Unauthorized);
    }
    let tok = format!(
        "mb_{}_{}",
        new_id().replace('-', ""),
        new_id().replace('-', "")
    );
    s.sessions.write().await.insert(tok.clone());
    Ok(Json(json!({ "token": tok, "password_required": true })))
}

async fn logout(State(s): State<AdminState>, headers: HeaderMap) -> StatusCode {
    if let Some(tok) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|x| x.strip_prefix("Bearer "))
        .map(str::trim)
    {
        s.sessions.write().await.remove(tok);
    }
    StatusCode::NO_CONTENT
}

async fn overview(State(s): State<AdminState>, _auth: AdminAuth) -> ApiResult<Json<Value>> {
    let bridge = s.bridge.status().await;
    let engine = s.engine.status().await;
    let cache = s.engine.cache_stats().await;
    let cookies = s.engine.cookie_pool_views();
    let healthy = cookies
        .iter()
        .filter(|c| c.health.state != "cooldown")
        .count();
    let (inv, piped) = s.engine.resolver.fallback_lists();
    let guilds = s.engine.list_guilds_summary().await;
    Ok(Json(json!({
        "bridge": bridge,
        "engine": engine,
        "cache": cache,
        "proxy": s.engine.proxy_info(),
        "cookie": s.engine.cookie_stats(),
        "cookies": cookies,
        "cookie_pool_count": cookies.len(),
        "cookie_healthy_count": healthy,
        "ytdlp_sidecar": s.engine.sidecar_info(),
        "spotify_client_id": s.engine.spotify_client_id(),
        "spotify_secret_set": s.engine.has_spotify_secret(),
        "soundcloud_override_set": s.engine.resolver.has_sc_override(),
        "invidious_instances": inv,
        "piped_instances": piped,
        "guilds": guilds,
        "password_required": s.cfg.admin_password.is_some(),
    })))
}

#[derive(Deserialize, Default)]
struct ConfigUpdate {
    proxy_url: Option<String>,
    spotify_client_id: Option<String>,
    spotify_client_secret: Option<String>,
    soundcloud_client_id: Option<String>,
    invidious_instances: Option<String>,
    piped_instances: Option<String>,
    ytdlp_sidecar_url: Option<String>,
    ytdlp_sidecar_token: Option<String>,
    cache_limit_mb: Option<u64>,
}

async fn update_config(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Json(b): Json<ConfigUpdate>,
) -> ApiResult<Json<Value>> {
    if let Some(v) = b.proxy_url
        && !v.trim().is_empty()
    {
        let norm = validate_proxy_url(&v)?;
        s.engine.set_config_value("MUSIC_PROXY", &norm).await?;
    }
    if let Some(v) = b.spotify_client_id {
        if v.trim().is_empty() {
            s.engine.delete_config_value("SPOTIFY_CLIENT_ID").await?;
        } else {
            s.engine
                .set_config_value("SPOTIFY_CLIENT_ID", v.trim())
                .await?;
        }
    }
    if let Some(v) = b.spotify_client_secret
        && !v.trim().is_empty()
    {
        s.engine
            .set_config_value("SPOTIFY_CLIENT_SECRET", v.trim())
            .await?;
    }
    if let Some(v) = b.soundcloud_client_id {
        if v.trim().is_empty() {
            s.engine.delete_config_value("SOUNDCLOUD_CLIENT_ID").await?;
        } else {
            s.engine
                .set_config_value("SOUNDCLOUD_CLIENT_ID", v.trim())
                .await?;
        }
    }
    if let Some(v) = b.invidious_instances {
        if v.trim().is_empty() {
            s.engine.delete_config_value("INVIDIOUS_INSTANCES").await?;
        } else {
            s.engine
                .set_config_value("INVIDIOUS_INSTANCES", v.trim())
                .await?;
        }
    }
    if let Some(v) = b.piped_instances {
        if v.trim().is_empty() {
            s.engine.delete_config_value("PIPED_INSTANCES").await?;
        } else {
            s.engine
                .set_config_value("PIPED_INSTANCES", v.trim())
                .await?;
        }
    }
    if let Some(v) = b.ytdlp_sidecar_url
        && !v.trim().is_empty()
    {
        let norm = normalize_sidecar_url(&v).map_err(ApiError::BadRequest)?;
        s.engine
            .set_config_value("YTDLP_SIDECAR_URL", &norm)
            .await?;
    }
    if let Some(v) = b.ytdlp_sidecar_token
        && !v.trim().is_empty()
    {
        s.engine
            .set_config_value("YTDLP_SIDECAR_TOKEN", v.trim())
            .await?;
    }
    if let Some(mb) = b.cache_limit_mb {
        s.engine
            .set_config_value(
                "MUSIC_BOT_CACHE_LIMIT_MB",
                &mb.clamp(64, 51_200).to_string(),
            )
            .await?;
    }
    overview(State(s), AdminAuth).await
}

async fn clear_proxy(State(s): State<AdminState>, _auth: AdminAuth) -> ApiResult<Json<Value>> {
    s.engine.delete_config_value("MUSIC_PROXY").await?;
    overview(State(s), AdminAuth).await
}

async fn test_proxy(State(s): State<AdminState>, _auth: AdminAuth) -> Json<Value> {
    Json(s.engine.test_proxy().await)
}

#[derive(Deserialize)]
struct AddCookieBody {
    #[serde(default)]
    label: String,
    cookie: String,
}

async fn add_cookie(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Json(b): Json<AddCookieBody>,
) -> ApiResult<Json<Value>> {
    s.engine.add_cookie(&b.label, &b.cookie).await?;
    overview(State(s), AdminAuth).await
}

async fn upload_cookie(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    mut multipart: Multipart,
) -> ApiResult<Json<Value>> {
    let mut label = String::new();
    let mut file_text: Option<String> = None;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| ApiError::BadRequest("invalid multipart upload"))?
    {
        if field.name() == Some("label") {
            if let Ok(t) = field.text().await {
                label = t.trim().chars().take(48).collect();
            }
            continue;
        }
        if field.name() == Some("file") || field.file_name().is_some() {
            if label.is_empty()
                && let Some(fname) = field.file_name()
            {
                let stem = fname
                    .rsplit(['/', '\\'])
                    .next()
                    .unwrap_or(fname)
                    .trim_end_matches(".txt")
                    .trim_end_matches(".cookies")
                    .trim();
                if !stem.is_empty() {
                    label = stem.chars().take(48).collect();
                }
            }
            let bytes = field
                .bytes()
                .await
                .map_err(|_| ApiError::BadRequest("failed to read uploaded file"))?;
            if bytes.is_empty() || bytes.len() > 128 * 1024 {
                return Err(ApiError::BadRequest(
                    "cookie file must be between 1 byte and 128 KB",
                ));
            }
            let text = String::from_utf8(bytes.to_vec())
                .map_err(|_| ApiError::BadRequest("cookie file must be UTF-8 text"))?;
            file_text = Some(text);
        }
    }
    let Some(text) = file_text else {
        return Err(ApiError::BadRequest("missing cookie file field"));
    };
    let normalized = normalize_cookie_input(&text);
    if normalized.is_empty() {
        return Err(ApiError::BadRequest(
            "no valid YouTube/Google cookies found",
        ));
    }
    s.engine.add_cookie(&label, &text).await?;
    overview(State(s), AdminAuth).await
}

async fn clear_cookies(State(s): State<AdminState>, _auth: AdminAuth) -> ApiResult<Json<Value>> {
    s.engine.delete_config_value("YOUTUBE_COOKIE").await?;
    overview(State(s), AdminAuth).await
}

async fn remove_cookie(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let mut pool = s.engine.load_cookie_pool().await;
    let before = pool.len();
    pool.retain(|c| c.id != id);
    if pool.len() == before {
        return Err(ApiError::NotFound);
    }
    s.engine.save_cookie_pool(&pool).await?;
    overview(State(s), AdminAuth).await
}

#[derive(Deserialize)]
struct MoveCookieBody {
    dir: String,
}

async fn move_cookie(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Path(id): Path<String>,
    Json(b): Json<MoveCookieBody>,
) -> ApiResult<Json<Value>> {
    let mut pool = s.engine.load_cookie_pool().await;
    let Some(idx) = pool.iter().position(|c| c.id == id) else {
        return Err(ApiError::NotFound);
    };
    match b.dir.as_str() {
        "top" if idx > 0 => {
            let item = pool.remove(idx);
            pool.insert(0, item);
        }
        "up" if idx > 0 => pool.swap(idx - 1, idx),
        "down" if idx + 1 < pool.len() => pool.swap(idx, idx + 1),
        _ => {}
    }
    s.engine.save_cookie_pool(&pool).await?;
    overview(State(s), AdminAuth).await
}

async fn reset_cookie_health(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    s.engine.reset_cookie_health(&id);
    overview(State(s), AdminAuth).await
}

async fn clear_sidecar(State(s): State<AdminState>, _auth: AdminAuth) -> ApiResult<Json<Value>> {
    s.engine.delete_config_value("YTDLP_SIDECAR_URL").await?;
    s.engine.delete_config_value("YTDLP_SIDECAR_TOKEN").await?;
    overview(State(s), AdminAuth).await
}

async fn test_sidecar(State(s): State<AdminState>, _auth: AdminAuth) -> Json<Value> {
    Json(s.engine.resolver.test_sidecar().await)
}

#[derive(Deserialize)]
struct InputBody {
    #[serde(default)]
    input: String,
    #[serde(default = "default_auto")]
    source: String,
}
fn default_auto() -> String {
    "auto".into()
}

async fn debug_youtube(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Json(b): Json<InputBody>,
) -> Json<Value> {
    Json(s.engine.resolver.debug_youtube(&b.input).await)
}

async fn test_resolve(
    State(s): State<AdminState>,
    _auth: AdminAuth,
    Json(b): Json<InputBody>,
) -> Json<Value> {
    Json(s.engine.test_resolve(&b.input, &b.source).await)
}

async fn clear_cache(State(s): State<AdminState>, _auth: AdminAuth) -> Json<Value> {
    let (removed, freed) = s.engine.clear_cache().await;
    Json(json!({ "removed_files": removed, "freed_bytes": freed }))
}

async fn refresh_sc(State(s): State<AdminState>, _auth: AdminAuth) -> ApiResult<Json<Value>> {
    s.engine.resolver.refresh_soundcloud_client_id().await?;
    Json(json!({ "ok": true })).pipe_ok()
}

trait PipeOk: Sized {
    fn pipe_ok(self) -> ApiResult<Self> {
        Ok(self)
    }
}
impl<T> PipeOk for T {}
