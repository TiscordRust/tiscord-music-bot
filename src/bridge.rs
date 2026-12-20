//! Outbound WebSocket bridge connecting `tiscord-music-bot` to a Tiscord server
//! like a Discord bot (zero open inbound ports needed on the bot host).

use std::{sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use reqwest::header;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    sync::{RwLock, mpsc},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderValue},
};

use crate::{
    config::BotConfig,
    engine::{ActorInfo, BotEngine},
    now,
};

#[derive(Clone, Debug, Serialize)]
pub struct BridgeStatus {
    pub configured: bool,
    pub connected: bool,
    pub tiscord_url: String,
    pub bot_username: Option<String>,
    pub bot_id: Option<String>,
    pub connected_since: Option<i64>,
    pub last_error: Option<String>,
    pub reconnect_attempts: u64,
    pub active_guilds: Vec<String>,
}

#[derive(Clone)]
pub struct BridgeHandle {
    status: Arc<RwLock<BridgeStatus>>,
}

impl BridgeHandle {
    pub fn new(cfg: &BotConfig) -> Self {
        Self {
            status: Arc::new(RwLock::new(BridgeStatus {
                configured: cfg.bridge_ws_url().is_some() && !cfg.bot_token.is_empty(),
                connected: false,
                tiscord_url: cfg.tiscord_url.clone(),
                bot_username: None,
                bot_id: None,
                connected_since: None,
                last_error: None,
                reconnect_attempts: 0,
                active_guilds: Vec::new(),
            })),
        }
    }

    pub async fn status(&self) -> BridgeStatus {
        self.status.read().await.clone()
    }
}

pub fn spawn_bridge(cfg: BotConfig, engine: BotEngine, handle: BridgeHandle) {
    tokio::spawn(async move {
        let Some(ws_url) = cfg.bridge_ws_url() else {
            tracing::warn!(
                "TISCORD_URL not set — running admin panel only (not connected to a Tiscord server)"
            );
            let mut st = handle.status.write().await;
            st.last_error = Some("TISCORD_URL is not configured".into());
            return;
        };
        if cfg.bot_token.is_empty() {
            tracing::warn!("TISCORD_BOT_TOKEN not set — running admin panel only");
            let mut st = handle.status.write().await;
            st.last_error = Some("TISCORD_BOT_TOKEN is not configured".into());
            return;
        }

        let stream_client = reqwest::Client::builder()
            .use_preconfigured_tls(crate::config::outbound_tls_config())
            .no_proxy()
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(10))
            .build()
            .expect("bridge stream client");

        let mut attempt = 0u64;
        loop {
            match run_once(&ws_url, &cfg, &engine, &handle, &stream_client).await {
                Ok(()) => {
                    attempt = 0;
                    tracing::info!("music bridge disconnected cleanly; reconnecting soon");
                }
                Err(e) => {
                    attempt = attempt.saturating_add(1);
                    tracing::warn!(attempt, err = %e, "music bridge connection failed");
                    let mut st = handle.status.write().await;
                    st.connected = false;
                    st.active_guilds.clear();
                    st.connected_since = None;
                    st.last_error = Some(e);
                    st.reconnect_attempts = attempt;
                }
            }
            let delay_secs = (2u64.saturating_pow(attempt.min(5) as u32)).clamp(2, 30);
            tokio::time::sleep(Duration::from_secs(delay_secs)).await;
        }
    });
}

async fn run_once(
    ws_url: &str,
    cfg: &BotConfig,
    engine: &BotEngine,
    handle: &BridgeHandle,
    stream_client: &reqwest::Client,
) -> Result<(), String> {
    let mut req = ws_url
        .into_client_request()
        .map_err(|e| format!("invalid WS URL: {e}"))?;
    let auth_val = HeaderValue::from_str(&format!("Bot {}", cfg.bot_token))
        .map_err(|_| "invalid bot token header".to_string())?;
    req.headers_mut().insert(header::AUTHORIZATION, auth_val);

    let (ws_stream, _) = connect_async(req)
        .await
        .map_err(|e| format!("connect failed: {e}"))?;
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let (push_tx, mut push_rx) = mpsc::unbounded_channel::<(String, Value)>();
    engine.set_push_sender(push_tx).await;

    let eng_status = engine.status().await;
    let hello = json!({
        "type": "music_bridge.hello",
        "app_id": "music-player",
        "name": "Music Player",
        "version": env!("CARGO_PKG_VERSION"),
        "capabilities": [
            "Live search (YouTube, YT Music, SoundCloud)",
            "Spotify playlist → YouTube auto-matching",
            "JMusicBot FairQueue & DJ Role",
            "Persistent queue & Auto-Playlist fallback",
            "Cookie Failover Pool & Proxy",
            "Optional yt-dlp + bgutil PO-Token sidecar",
        ],
        "engine": eng_status,
    });
    ws_tx
        .send(Message::Text(hello.to_string().into()))
        .await
        .map_err(|e| format!("send hello: {e}"))?;

    {
        let mut st = handle.status.write().await;
        st.connected = true;
        st.connected_since = Some(now());
        st.last_error = None;
    }
    tracing::info!(url = %ws_url, "connected to Tiscord music bridge");

    let push_out = out_tx.clone();
    let push_task = tokio::spawn(async move {
        while let Some((guild_id, state)) = push_rx.recv().await {
            let msg = json!({
                "type": "music.state",
                "guild_id": guild_id,
                "state": state,
            });
            if push_out
                .send(Message::Text(msg.to_string().into()))
                .is_err()
            {
                break;
            }
        }
    });

    let writer_task = tokio::spawn(async move {
        let mut ping = tokio::time::interval(Duration::from_secs(25));
        loop {
            tokio::select! {
                Some(m) = out_rx.recv() => {
                    if ws_tx.send(m).await.is_err() {
                        break;
                    }
                }
                _ = ping.tick() => {
                    if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    while let Some(frame) = ws_rx.next().await {
        let msg = match frame {
            Ok(m) => m,
            Err(e) => {
                push_task.abort();
                writer_task.abort();
                return Err(format!("ws read error: {e}"));
            }
        };
        match msg {
            Message::Text(txt) => {
                let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                    continue;
                };
                match v["type"].as_str() {
                    // The server also sends an updated snapshot on link and unlink.
                    Some("music_bridge.ready") => {
                        let mut st = handle.status.write().await;
                        st.bot_id = v["bot_id"].as_str().map(String::from);
                        st.bot_username = v["bot_username"].as_str().map(String::from);
                        st.active_guilds = v["guilds"]
                            .as_array()
                            .map(|a| {
                                a.iter()
                                    .filter_map(|x| x.as_str().map(String::from))
                                    .collect()
                            })
                            .unwrap_or_default();
                        tracing::info!(
                            bot = ?st.bot_username,
                            guilds = st.active_guilds.len(),
                            "music bridge ready"
                        );
                    }
                    Some("rpc.request") => {
                        let req_id = v["id"].as_str().unwrap_or("").to_string();
                        let op = v["op"].as_str().unwrap_or("").to_string();
                        let guild_id = v["guild_id"].as_str().unwrap_or("").to_string();
                        let actor: ActorInfo =
                            serde_json::from_value(v["actor"].clone()).unwrap_or_default();
                        let payload = v["payload"].clone();
                        let eng = engine.clone();
                        let tx = out_tx.clone();
                        tokio::spawn(async move {
                            let res = eng.handle_rpc(&op, &guild_id, actor, payload).await;
                            let reply = match res {
                                Ok(body) => json!({
                                    "type": "rpc.response",
                                    "id": req_id,
                                    "ok": true,
                                    "status": 200,
                                    "body": body,
                                }),
                                Err(e) => json!({
                                    "type": "rpc.response",
                                    "id": req_id,
                                    "ok": false,
                                    "status": e.status().as_u16(),
                                    "error": e.message(),
                                }),
                            };
                            let _ = tx.send(Message::Text(reply.to_string().into()));
                        });
                    }
                    Some("stream.open") => {
                        let stream_id = v["stream_id"].as_str().unwrap_or("").to_string();
                        let guild_id = v["guild_id"].as_str().unwrap_or("").to_string();
                        let track_id = v["track_id"].as_str().unwrap_or("").to_string();
                        let range = v["range"].as_str().map(String::from);
                        let eng = engine.clone();
                        let sc = stream_client.clone();
                        let base_url = cfg.tiscord_url.clone();
                        let bot_tok = cfg.bot_token.clone();
                        tokio::spawn(async move {
                            if let Err(e) = push_audio_stream(
                                &sc,
                                &base_url,
                                &bot_tok,
                                &eng,
                                &stream_id,
                                &guild_id,
                                &track_id,
                                range.as_deref(),
                            )
                            .await
                            {
                                tracing::warn!(stream_id, track_id, err = %e, "failed to push audio stream");
                            }
                        });
                    }
                    Some("ping") => {
                        let _ =
                            out_tx.send(Message::Text(json!({"type": "pong"}).to_string().into()));
                    }
                    _ => {}
                }
            }
            Message::Ping(p) => {
                let _ = out_tx.send(Message::Pong(p));
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    push_task.abort();
    writer_task.abort();
    let mut st = handle.status.write().await;
    st.connected = false;
    st.active_guilds.clear();
    st.connected_since = None;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn push_audio_stream(
    client: &reqwest::Client,
    tiscord_url: &str,
    bot_token: &str,
    engine: &BotEngine,
    stream_id: &str,
    guild_id: &str,
    track_id: &str,
    range_header: Option<&str>,
) -> Result<(), String> {
    let url = format!("{tiscord_url}/api/bots/music-bridge/streams/{stream_id}");
    let path = match engine.get_track_cache_path(guild_id, track_id).await {
        Ok(p) => p,
        Err(e) => {
            let _ = client
                .post(&url)
                .header(header::AUTHORIZATION, format!("Bot {bot_token}"))
                .header("X-Stream-Status", e.status().as_u16().to_string())
                .header("X-Stream-Error", e.message())
                .body(Vec::new())
                .send()
                .await;
            return Err(e.message());
        }
    };

    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("webm")
        .to_ascii_lowercase();
    let ctype = match ext.as_str() {
        "webm" | "opus" => "audio/webm",
        "m4a" | "mp4" => "audio/mp4",
        "mp3" => "audio/mpeg",
        "ogg" => "audio/ogg",
        _ => "application/octet-stream",
    };

    let mut file = tokio::fs::File::open(&path)
        .await
        .map_err(|e| format!("open cache file: {e}"))?;
    let file_len = file
        .metadata()
        .await
        .map_err(|e| format!("stat cache file: {e}"))?
        .len();

    let (status, start, end) = match range_header.and_then(|r| byte_range(r, file_len)) {
        Some((start, end)) => (206u16, start, end),
        None => (200u16, 0, file_len.saturating_sub(1)),
    };

    let length = if file_len == 0 { 0 } else { end - start + 1 };
    file.seek(std::io::SeekFrom::Start(start))
        .await
        .map_err(|e| format!("seek cache file: {e}"))?;
    let chunks = futures_util::stream::try_unfold(file.take(length), |mut file| async move {
        let mut buf = vec![0u8; 64 * 1024];
        let n = file.read(&mut buf).await?;
        buf.truncate(n);
        Ok::<_, std::io::Error>((n > 0).then_some((buf, file)))
    });

    let mut req = client
        .post(&url)
        .header(header::AUTHORIZATION, format!("Bot {bot_token}"))
        .header(header::CONTENT_TYPE, ctype)
        .header("X-Stream-Status", status.to_string())
        .header("X-Stream-Content-Type", ctype)
        .header("X-Stream-Total-Length", file_len.to_string());
    if status == 206 {
        req = req.header(
            "X-Stream-Content-Range",
            format!("bytes {start}-{end}/{file_len}"),
        );
    }
    let resp = req
        .body(reqwest::Body::wrap_stream(chunks))
        .send()
        .await
        .map_err(|e| format!("upload stream: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("stream upload HTTP {}", resp.status().as_u16()));
    }
    Ok(())
}

/// Ignore unsupported or malformed Range headers and serve the full representation.
fn byte_range(header: &str, len: u64) -> Option<(u64, u64)> {
    let last = len.checked_sub(1)?;
    let (a, b) = header.strip_prefix("bytes=")?.split_once('-')?;
    if a.is_empty() {
        let n = b.parse::<u64>().ok()?;
        return (n > 0).then_some((len.saturating_sub(n), last));
    }
    let start = a.parse::<u64>().ok()?;
    let end = if b.is_empty() {
        last
    } else {
        b.parse::<u64>().ok()?.min(last)
    };
    (start <= end).then_some((start, end))
}

#[test]
fn single_range_requests() {
    assert_eq!(byte_range("bytes=2-5", 10), Some((2, 5)));
    assert_eq!(byte_range("bytes=4-", 10), Some((4, 9)));
    assert_eq!(byte_range("bytes=-3", 10), Some((7, 9)));
    assert_eq!(byte_range("bytes=1-3,5-6", 10), None);
    assert_eq!(byte_range("bytes=0-", 0), None);
}
