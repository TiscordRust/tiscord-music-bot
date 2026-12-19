#!/usr/bin/env python3
"""Optional yt-dlp + bgutil PO-Token HTTP sidecar for Tiscord.

Listens on loopback (127.0.0.1:4420) by default. Strictly accepts 11-character
YouTube video IDs, invokes yt-dlp with shell=False, optionally passes Tiscord's
configured HTTP/SOCKS proxy and a per-request ephemeral Netscape cookies.txt,
and streams the resolved audio file back to Tiscord's pure-Rust server.
"""

from __future__ import annotations

import hmac
import json
import mimetypes
import os
import re
import shutil
import subprocess
import tempfile
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BIND_HOST = os.environ.get("BIND_HOST", "127.0.0.1").strip() or "127.0.0.1"
PORT = int(os.environ.get("PORT", "4420"))
POT_PROVIDER_URL = os.environ.get("POT_PROVIDER_URL", "http://127.0.0.1:4416").strip().rstrip("/")
SIDECAR_TOKEN = os.environ.get("YTDLP_SIDECAR_TOKEN", "").strip()
MAX_AUDIO_BYTES = 60 * 1024 * 1024
DOWNLOAD_TIMEOUT_SECS = 90
VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
ALLOWED_PROXY_PREFIXES = ("http://", "https://", "socks4://", "socks4a://", "socks5://", "socks5h://")
COOKIE_ERROR_MARKERS = (
    "sign in to confirm",
    "not a bot",
    "login_required",
    "cookies are no longer valid",
    "confirm your age",
    "http error 403",
    "http error 401",
    "http error 429",
    "too many requests",
)


def detect_ytdlp_version() -> str:
    try:
        out = subprocess.check_output(["yt-dlp", "--version"], text=True, timeout=5)
        return out.strip()
    except Exception:
        return "unknown"


def check_pot_provider(url: str) -> tuple[bool, str]:
    if not url:
        return False, "not configured"
    ping_url = f"{url.rstrip('/')}/ping"
    try:
        with urllib.request.urlopen(ping_url, timeout=4) as resp:
            return (200 <= resp.status < 300), f"HTTP {resp.status}"
    except urllib.error.HTTPError as e:
        return (200 <= e.code < 500), f"HTTP {e.code}"
    except Exception as e:
        return False, str(e)[:120]


def raw_cookie_to_netscape(raw: str) -> str:
    """Accepts either a Netscape cookies.txt or a raw `Cookie:` header string."""
    text = raw.strip()
    if not text:
        return ""
    if "# Netscape HTTP Cookie File" in text or ("\t" in text and "\n" in text):
        return text if text.startswith("# Netscape") else "# Netscape HTTP Cookie File\n" + text
    lines = ["# Netscape HTTP Cookie File"]
    for part in text.split(";"):
        part = part.strip()
        if "=" not in part:
            continue
        name, val = part.split("=", 1)
        name = name.strip()
        val = val.strip()
        if not name:
            continue
        secure = "TRUE" if name.startswith("__Secure-") or name.startswith("__Host-") else "FALSE"
        lines.append(f".youtube.com\tTRUE\t/\t{secure}\t2147483647\t{name}\t{val}")
    return "\n".join(lines) + "\n" if len(lines) > 1 else ""


def is_cookie_error(stderr: str) -> bool:
    low = stderr.lower()
    return any(m in low for m in COOKIE_ERROR_MARKERS)


class SidecarHandler(BaseHTTPRequestHandler):
    server_version = "TiscordYtdlpSidecar/1.0"

    def log_message(self, fmt: str, *args: object) -> None:
        # Keep logs clean and never log request bodies or secrets.
        print(f"[sidecar] {self.address_string()} - {fmt % args}", flush=True)

    def _send_json(self, status: int, payload: dict[str, object]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self) -> bool:
        if not SIDECAR_TOKEN:
            return True
        auth = self.headers.get("Authorization", "")
        expected = f"Bearer {SIDECAR_TOKEN}"
        return hmac.compare_digest(auth.encode("utf-8"), expected.encode("utf-8"))

    def do_GET(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] != "/healthz":
            self._send_json(404, {"error": "not found"})
            return
        pot_ok, pot_detail = check_pot_provider(POT_PROVIDER_URL)
        self._send_json(
            200,
            {
                "ok": True,
                "yt_dlp": detect_ytdlp_version(),
                "node": bool(shutil.which("node")),
                "pot_provider_url": POT_PROVIDER_URL,
                "pot_ok": pot_ok,
                "pot_detail": pot_detail,
            },
        )

    def do_POST(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] != "/download":
            self._send_json(404, {"error": "not found"})
            return
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_json(400, {"error": "invalid content-length"})
            return
        if length <= 0 or length > 256 * 1024:
            self._send_json(400, {"error": "request body out of bounds"})
            return
        try:
            req = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            self._send_json(400, {"error": "invalid json body"})
            return

        video_id = str(req.get("video_id", "")).strip()
        if not VIDEO_ID_RE.match(video_id):
            self._send_json(400, {"error": "invalid video_id"})
            return

        proxy_url = str(req.get("proxy_url") or "").strip()
        if proxy_url and not proxy_url.lower().startswith(ALLOWED_PROXY_PREFIXES):
            self._send_json(400, {"error": "unsupported proxy scheme"})
            return

        cookie_raw = str(req.get("cookie_header") or "").strip()
        pot_url = str(req.get("pot_url") or POT_PROVIDER_URL).strip().rstrip("/")
        if pot_url and not (pot_url.startswith("http://") or pot_url.startswith("https://")):
            pot_url = POT_PROVIDER_URL

        watch_url = f"https://www.youtube.com/watch?v={video_id}"
        with tempfile.TemporaryDirectory(prefix="tiscord-yt-") as tmp_dir:
            tmp_path = Path(tmp_dir)
            out_tpl = str(tmp_path / "audio.%(ext)s")
            cmd = [
                "yt-dlp",
                "--no-playlist",
                "--no-progress",
                "--no-warnings",
                "--no-part",
                "--max-filesize",
                "60M",
                "--socket-timeout",
                "20",
                "-f",
                "bestaudio[ext=webm]/bestaudio[ext=m4a]/bestaudio",
                "-o",
                out_tpl,
            ]
            if shutil.which("node"):
                cmd.extend(["--js-runtimes", "node"])
            if pot_url:
                cmd.extend(["--extractor-args", f"youtubepot-bgutilhttp:base_url={pot_url}"])
            if proxy_url:
                cmd.extend(["--proxy", proxy_url])

            if cookie_raw:
                netscape = raw_cookie_to_netscape(cookie_raw)
                if netscape:
                    cookie_file = tmp_path / "cookies.txt"
                    cookie_file.write_text(netscape, encoding="utf-8")
                    os.chmod(cookie_file, 0o600)
                    cmd.extend(["--cookies", str(cookie_file)])

            cmd.append(watch_url)

            try:
                proc = subprocess.run(
                    cmd,
                    shell=False,
                    capture_output=True,
                    text=True,
                    timeout=DOWNLOAD_TIMEOUT_SECS,
                )
            except subprocess.TimeoutExpired:
                self._send_json(504, {"error": "yt-dlp timed out", "cookie_error": False})
                return
            except FileNotFoundError:
                self._send_json(500, {"error": "yt-dlp binary not found", "cookie_error": False})
                return

            if proc.returncode != 0:
                err_txt = (proc.stderr or proc.stdout or "yt-dlp failed").strip()
                err_short = err_txt.splitlines()[-1][:280] if err_txt else "yt-dlp failed"
                ck_err = is_cookie_error(err_txt)
                status = 429 if "429" in err_txt.lower() else (403 if ck_err else 502)
                self._send_json(status, {"error": err_short, "cookie_error": ck_err})
                return

            files = [p for p in tmp_path.glob("audio.*") if p.is_file() and p.name != "cookies.txt"]
            if not files:
                self._send_json(502, {"error": "yt-dlp produced no audio file", "cookie_error": False})
                return

            audio_path = files[0]
            size = audio_path.stat().st_size
            if size == 0 or size > MAX_AUDIO_BYTES:
                self._send_json(413, {"error": "audio file size out of limits", "cookie_error": False})
                return

            ext = audio_path.suffix.lstrip(".").lower() or "webm"
            if ext not in ("webm", "m4a", "opus", "ogg", "mp3", "mp4"):
                ext = "webm"
            ctype = mimetypes.guess_type(audio_path.name)[0] or "audio/webm"

            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(size))
            self.send_header("X-Audio-Ext", ext)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            with audio_path.open("rb") as fh:
                shutil.copyfileobj(fh, self.wfile, length=64 * 1024)


def main() -> None:
    server = ThreadingHTTPServer((BIND_HOST, PORT), SidecarHandler)
    print(f"[sidecar] listening on {BIND_HOST}:{PORT} (pot={POT_PROVIDER_URL})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
