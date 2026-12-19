use std::sync::Arc;

pub(crate) fn outbound_tls_config() -> rustls::ClientConfig {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports default TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

#[derive(Clone, Debug)]
pub struct BotConfig {
    pub tiscord_url: String,
    pub bot_token: String,
    pub bind: String,
    pub admin_password: Option<String>,
    pub data_dir: String,
    pub database_url: String,
    pub cache_dir: String,
    pub cache_limit_mb: u64,
}

impl BotConfig {
    pub fn from_env() -> Self {
        let tiscord_url = std::env::var("TISCORD_URL")
            .unwrap_or_default()
            .trim()
            .trim_end_matches('/')
            .to_string();
        let bot_token = std::env::var("TISCORD_BOT_TOKEN")
            .unwrap_or_default()
            .trim()
            .to_string();
        let bind = std::env::var("MUSIC_BOT_ADMIN_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                std::env::var("MUSIC_BOT_BIND")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            })
            .unwrap_or_else(|| "127.0.0.1:8095".to_string());
        let admin_password = std::env::var("MUSIC_BOT_ADMIN_PASSWORD")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let data_dir = std::env::var("MUSIC_BOT_DATA_DIR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "./data".to_string());
        let database_url = std::env::var("DATABASE_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| {
                let p = format!("{}/music_bot.db", data_dir.trim_end_matches('/'));
                format!("sqlite://{p}?mode=rwc")
            });
        let cache_dir = std::env::var("MUSIC_BOT_CACHE_DIR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| format!("{}/cache", data_dir.trim_end_matches('/')));
        let cache_limit_mb = std::env::var("MUSIC_BOT_CACHE_MAX_MB")
            .ok()
            .or_else(|| std::env::var("MUSIC_BOT_CACHE_LIMIT_MB").ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(1024)
            .clamp(64, 51_200);

        Self {
            tiscord_url,
            bot_token,
            bind,
            admin_password,
            data_dir,
            database_url,
            cache_dir,
            cache_limit_mb,
        }
    }

    pub fn bridge_ws_url(&self) -> Option<String> {
        let base = self.tiscord_url.trim().trim_end_matches('/');
        if base.is_empty() {
            return None;
        }
        let ws = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{rest}")
        } else if base.starts_with("wss://") || base.starts_with("ws://") {
            base.to_string()
        } else {
            return None;
        };
        Some(format!("{ws}/api/bots/music-bridge"))
    }
}
