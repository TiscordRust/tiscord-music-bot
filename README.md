# tiscord-music-bot

Standalone music player bot service for [Tiscord](https://github.com/MatinDehghanian/Tiscord).

Runs completely outside the Tiscord server process (even on a different VPS or behind NAT — zero inbound ports required on the bot host). It connects outbound to Tiscord over a Bot-authenticated WebSocket bridge (`/api/bots/music-bridge`), handles search, queues, playlists, FairQueue, artist radio, prefetching, caching, YouTube/SoundCloud/Spotify resolution, and streams audio back to Tiscord over HTTP with full `Range` / `206` support.

## Features

- **Discord-style Bot Token auth** (`tbot_<id>.<secret>`) — invite to any non-encrypted Tiscord server.
- **Outbound WebSocket bridge** — works behind NAT/firewalls with automatic exponential-backoff reconnect.
- **Full Music Engine** — YouTube, YouTube Music, SoundCloud, Spotify (API + embed + oEmbed fallback), FairQueue, playlists, artist radio, prefetching (up to 6 tracks), and bounded LRU audio cache.
- **Multi-cookie YouTube failover pool** + **PO-Token probe** + **SoundCloud fallback**.
- **Optional `yt-dlp` + `bgutil` PO-Token sidecar** (`--profile youtube` in Docker Compose).
- **Outbound Proxy support** (`http://`, `https://`, `socks5://`).
- **Standalone Web Admin Console** (`:8095`) with bridge status, proxy & cookie pool manager, sidecar config, cache management, SoundCloud client ID refresh, resolve tester, and YouTube Debug Matrix.

## Quick Start (Docker Compose)

1. In Tiscord, go to **Bot Apps → Bots & Apps → My Bot Accounts**, create a bot account, copy its **Bot Token** (`tbot_...`), and invite it to your server.
2. Configure `.env`:
   ```bash
   cp .env.example .env
   # Set TISCORD_URL, TISCORD_BOT_TOKEN, MUSIC_BOT_ADMIN_PASSWORD
   ```
3. Start the bot:
   ```bash
   docker compose up -d --build
   ```
   Or with the optional `yt-dlp` + `bgutil` PO-Token sidecar:
   ```bash
   docker compose --profile youtube up -d --build
   ```
   Before starting the YouTube profile, set `TISCORD_YTDLP_SIDECAR_URL=http://ytdlp-sidecar:8096` in `.env` (or in the Admin Console at `http://localhost:8095`).

## راهنمای سریع (فارسی)

ربات موزیک مستقل برای **Tiscord** که کاملاً خارج از سرور اصلی اجرا می‌شود و بدون نیاز به باز کردن هیچ پورت ورودی (حتی پشت NAT یا روی یک سرور خارج از کشور) با **Bot Token** به سرور متصل می‌شود.

1. در Tiscord به مسیر **Bot Apps → Bots & Apps → My Bot Accounts** بروید، یک ربات بسازید، توکن (`tbot_...`) را کپی کنید و ربات را به سرور خود دعوت کنید.
2. فایل `.env.example` را به `.env` کپی کرده و مقادیر `TISCORD_URL`، `TISCORD_BOT_TOKEN` و `MUSIC_BOT_ADMIN_PASSWORD` را پر کنید.
3. سرویس را بالا بیاورید:
   ```bash
   docker compose up -d --build
   ```
   برای فعال‌سازی استک اختیاری `yt-dlp` + `bgutil` (PO-Token Provider):
   ```bash
   docker compose --profile youtube up -d --build
   ```
4. برای تنظیم پروکسی، استخر کوکی یوتوب، تست دیباگ یوتوب و مدیریت کش وارد پنل مدیریت ربات در `http://localhost:8095` شوید.

Set `TISCORD_YTDLP_SIDECAR_URL=http://ytdlp-sidecar:8096` in .env before starting the YouTube profile. The admin port is published on loopback only. For remote administration use an SSH tunnel.

## Local Development

Export the variables in your shell first. Choose a writable local data directory and use a separate SQLite database for each Tiscord installation.

```bash
cargo run
```

## License

AGPL-3.0
