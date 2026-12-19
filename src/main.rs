mod admin;
mod bridge;
mod config;
mod engine;
mod error;
mod media_resolver;
mod unfurl;

use std::{
    collections::HashSet,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use tokio::sync::RwLock;

pub fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "tiscord_music_bot=info,tower_http=info".into()),
        )
        .init();

    let cfg = config::BotConfig::from_env();
    tokio::fs::create_dir_all(&cfg.data_dir).await?;
    tokio::fs::create_dir_all(&cfg.cache_dir).await?;

    let opts: SqliteConnectOptions = cfg.database_url.parse()?;
    let db = SqlitePoolOptions::new()
        .max_connections(8)
        .connect_with(opts.create_if_missing(true))
        .await?;
    sqlx::migrate!("./migrations").run(&db).await?;

    let eng = engine::BotEngine::new(db, &cfg).await?;
    let bridge_handle = bridge::BridgeHandle::new(&cfg);
    bridge::spawn_bridge(cfg.clone(), eng.clone(), bridge_handle.clone());

    let state = admin::AdminState {
        cfg: cfg.clone(),
        engine: eng,
        bridge: bridge_handle,
        sessions: Arc::new(RwLock::new(HashSet::new())),
    };

    let app = admin::routes()
        .with_state(state)
        .layer(tower_http::trace::TraceLayer::new_for_http());

    let listener = tokio::net::TcpListener::bind(&cfg.bind).await?;
    tracing::info!(
        bind = %cfg.bind,
        tiscord_url = %cfg.tiscord_url,
        "tiscord-music-bot admin console listening"
    );
    axum::serve(listener, app).await?;
    Ok(())
}
