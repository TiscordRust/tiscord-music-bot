/* Standalone Tiscord Music Bot Admin Console — strict CSP safe (zero innerHTML) */
(() => {
  "use strict";

  const TOKEN_KEY = "tiscord.musicbot.token";
  let token = sessionStorage.getItem(TOKEN_KEY) || "";
  const root = document.getElementById("app");
  let noticeEl = null;

  function el(tag, text, cls) {
    const n = document.createElement(tag);
    if (text !== null && text !== undefined) n.textContent = String(text);
    if (cls) n.className = cls;
    return n;
  }

  function pill(text, kind) {
    return el("span", text, "badge" + (kind ? " " + kind : ""));
  }

  function card(title, sub) {
    const c = el("article", null, "card");
    if (title) c.append(el("h3", title));
    if (sub) c.append(el("p", sub, "muted"));
    return c;
  }

  function fmtBytes(b) {
    const n = Number(b || 0);
    if (n < 1024) return n + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KB";
    if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + " MB";
    return (n / (1024 * 1024 * 1024)).toFixed(2) + " GB";
  }

  function fmtDur(ms) {
    const s = Math.floor(Number(ms || 0) / 1000);
    const m = Math.floor(s / 60);
    const r = s % 60;
    return m + ":" + String(r).padStart(2, "0");
  }

  function notice(msg, isErr) {
    if (!noticeEl) return;
    noticeEl.textContent = msg;
    noticeEl.className = "notice " + (isErr ? "err" : "ok");
    noticeEl.style.display = "block";
    clearTimeout(noticeEl._t);
    noticeEl._t = setTimeout(() => { noticeEl.style.display = "none"; }, 6000);
  }

  async function api(path, method = "GET", body) {
    const headers = {};
    if (token) headers["Authorization"] = "Bearer " + token;
    const opts = { method, headers };
    if (body instanceof FormData) {
      opts.body = body;
    } else if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const resp = await fetch("/api/admin/" + path, opts);
    if (resp.status === 401) {
      token = "";
      sessionStorage.removeItem(TOKEN_KEY);
      renderLogin();
      throw new Error("Authentication required");
    }
    if (resp.status === 204) return null;
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.error || ("HTTP " + resp.status));
    return data;
  }

  async function run(fn) {
    try { await fn(); } catch (e) { notice(e.message || String(e), true); }
  }

  function makeTable(parent, headers, rows) {
    const wrap = el("div", null, "table-wrap");
    const t = el("table");
    const thead = el("thead");
    const hr = el("tr");
    for (const h of headers) hr.append(el("th", h));
    thead.append(hr);
    t.append(thead);
    const tb = el("tbody");
    for (const r of rows) {
      const tr = el("tr");
      for (const cell of r) {
        const td = el("td");
        if (cell instanceof Node) td.append(cell);
        else td.textContent = cell === null || cell === undefined ? "—" : String(cell);
        tr.append(td);
      }
      tb.append(tr);
    }
    t.append(tb);
    wrap.append(t);
    parent.append(wrap);
  }

  function renderLogin() {
    root.replaceChildren();
    const wrap = el("div", null, "login-wrap");
    const box = el("article", null, "card login-card");
    box.append(el("h2", "Tiscord Music Bot"));
    box.append(el("p", "Sign in with MUSIC_BOT_ADMIN_PASSWORD to manage this standalone bot node.", "muted"));
    const f = el("form", null, "stack");
    const pw = el("input");
    pw.type = "password";
    pw.placeholder = "Admin password";
    pw.autocomplete = "current-password";
    const err = el("p", "", "err-text");
    const btn = el("button", "Sign In");
    f.onsubmit = async e => {
      e.preventDefault();
      err.textContent = "";
      try {
        const res = await fetch("/api/admin/login", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ password: pw.value }),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) throw new Error(data.error || "Invalid password");
        token = data.token;
        sessionStorage.setItem(TOKEN_KEY, token);
        await renderDashboard();
      } catch (ex) {
        err.textContent = ex.message;
      }
    };
    f.append(pw, err, btn);
    box.append(f);
    wrap.append(box);
    root.append(wrap);
  }

  async function renderDashboard() {
    let data;
    try {
      data = await api("overview");
    } catch {
      return;
    }

    root.replaceChildren();
    const page = el("main", null, "main");
    page.style.maxWidth = "1280px";
    page.style.margin = "0 auto";
    page.style.padding = "24px";

    const head = el("header", null, "page-head");
    const hLeft = el("div");
    hLeft.append(el("h1", "Tiscord Music Bot Console"));
    hLeft.append(el("p", "Standalone Discord-style music backend connected to Tiscord via Bot Token bridge.", "muted"));
    const hRight = el("div", null, "controls-strip");
    const refBtn = el("button", "Refresh", "secondary");
    refBtn.onclick = () => void renderDashboard();
    hRight.append(refBtn);
    if (data.password_required) {
      const outBtn = el("button", "Log Out", "secondary");
      outBtn.onclick = () => {
        fetch("/api/admin/logout", { method: "POST", headers: token ? { Authorization: "Bearer " + token } : {} })
          .finally(() => { token = ""; sessionStorage.removeItem(TOKEN_KEY); renderLogin(); });
      };
      hRight.append(outBtn);
    }
    head.append(hLeft, hRight);
    noticeEl = el("div", "", "notice");
    noticeEl.style.display = "none";
    page.append(head, noticeEl);

    // KPI row
    const stats = el("div", null, "grid-4");
    const br = data.bridge || {};
    const k1 = el("div", null, "stat");
    k1.append(el("span", "Tiscord Bridge"), el("strong", br.connected ? "Connected" : "Offline"), pill(br.bot_username ? ("@" + br.bot_username) : (br.configured ? "Reconnecting" : "Unconfigured"), br.connected ? "ok" : "warn"));
    const k2 = el("div", null, "stat");
    k2.append(el("span", "Cookie Pool"), el("strong", (data.cookie_healthy_count || 0) + " / " + (data.cookie_pool_count || 0) + " Ready"), pill(data.cookie?.looks_authenticated ? "Auth" : "None", data.cookie?.looks_authenticated ? "ok" : ""));
    const k3 = el("div", null, "stat");
    k3.append(el("span", "Outbound Proxy"), el("strong", data.proxy?.configured ? "Active" : "Direct"), pill(data.proxy?.endpoint_redacted || "No proxy", data.proxy?.configured ? "info" : ""));
    const k4 = el("div", null, "stat");
    k4.append(el("span", "Audio Cache"), el("strong", fmtBytes(data.cache?.total_bytes)), pill((data.cache?.file_count || 0) + " files / " + fmtBytes(data.cache?.limit_bytes), ""));
    stats.append(k1, k2, k3, k4);
    page.append(stats);

    // Bridge Status Card
    const brCard = card("Tiscord Server Bridge", "Outbound WebSocket connection authenticated with your Bot Token (works behind NAT with zero open inbound ports).");
    const brStrip = el("div", null, "controls-strip");
    brStrip.append(
      pill(br.connected ? "Online" : "Disconnected", br.connected ? "ok" : "bad"),
      pill("URL: " + (br.tiscord_url || "unset"), "mono"),
      pill("Linked players: " + ((br.active_guilds || []).length), "info"),
      ...(br.reconnect_attempts ? [pill("Retries: " + br.reconnect_attempts, "warn")] : []),
    );
    brCard.append(brStrip);
    if (br.last_error) brCard.append(el("pre", "Last error: " + br.last_error));
    page.append(brCard);

    // Proxy Card
    const pxCard = card("Outbound Proxy (HTTP / HTTPS / SOCKS5)", "Route YouTube, YT Music, SoundCloud, Spotify, and audio downloads through a proxy on filtered networks.");
    const pxForm = el("form", null, "toolbar");
    const pxIn = el("input");
    pxIn.type = "password";
    pxIn.placeholder = data.proxy?.configured ? ("Current: " + (data.proxy.endpoint_redacted || "set") + " — paste new proxy to replace") : "socks5h://user:pass@127.0.0.1:1080 or http://127.0.0.1:20619";
    const pxSave = el("button", "Save Proxy");
    pxForm.append(pxIn, pxSave);
    if (data.proxy?.configured) {
      const pxClr = el("button", "Clear", "danger");
      pxClr.type = "button";
      pxClr.onclick = () => run(async () => { await api("proxy", "DELETE"); notice("Proxy cleared"); await renderDashboard(); });
      pxForm.append(pxClr);
    }
    pxForm.onsubmit = e => {
      e.preventDefault();
      if (!pxIn.value.trim()) return;
      run(async () => { await api("config", "PUT", { proxy_url: pxIn.value.trim() }); notice("Proxy saved & applied live!"); await renderDashboard(); });
    };
    const pxTestOut = el("div");
    const pxTestBtn = el("button", "Test Platform Connectivity", "secondary");
    pxTestBtn.onclick = () => run(async () => {
      const res = await api("proxy/test", "POST", {});
      pxTestOut.replaceChildren();
      makeTable(pxTestOut, ["Platform", "Status", "Latency"], (res.results || []).map(r => [
        r.platform,
        pill(r.ok ? ("HTTP " + r.status) : (r.error || ("HTTP " + r.status)), r.ok ? "ok" : "bad"),
        (r.elapsed_ms || 0) + " ms",
      ]));
    });
    pxCard.append(pxForm, pxTestBtn, pxTestOut);
    page.append(pxCard);

    // Sidecar Card
    const scMeta = data.ytdlp_sidecar || {};
    const scCard = card("Optional yt-dlp + bgutil PO-Token Sidecar", "Enables full native YouTube / YT Music downloads with PO Tokens & JS deciphering (docker compose --profile youtube up -d).");
    const scStrip = el("div", null, "controls-strip");
    scStrip.append(
      pill(scMeta.configured ? "Configured" : "Disabled", scMeta.configured ? "ok" : ""),
      ...(scMeta.url ? [pill(scMeta.url, "mono")] : []),
      pill(scMeta.token_set ? "Bearer Token Set" : "No Token", scMeta.token_set ? "info" : ""),
    );
    const scForm = el("form", null, "toolbar");
    const scUrl = el("input");
    scUrl.placeholder = "http://127.0.0.1:4420";
    scUrl.value = scMeta.url || "";
    const scTok = el("input");
    scTok.type = "password";
    scTok.placeholder = "Optional Bearer token";
    const scSave = el("button", "Save Sidecar");
    scForm.append(scUrl, scTok, scSave);
    if (scMeta.configured) {
      const scClr = el("button", "Disable", "danger");
      scClr.type = "button";
      scClr.onclick = () => run(async () => { await api("sidecar", "DELETE"); notice("Sidecar disabled"); await renderDashboard(); });
      scForm.append(scClr);
    }
    scForm.onsubmit = e => {
      e.preventDefault();
      if (!scUrl.value.trim()) return;
      run(async () => {
        const body = { ytdlp_sidecar_url: scUrl.value.trim() };
        if (scTok.value.trim()) body.ytdlp_sidecar_token = scTok.value.trim();
        await api("config", "PUT", body);
        notice("Sidecar saved!");
        await renderDashboard();
      });
    };
    const scOut = el("div");
    const scTestBtn = el("button", "Test Sidecar Health", "secondary");
    scTestBtn.onclick = () => run(async () => {
      const res = await api("sidecar/test", "POST", {});
      scOut.replaceChildren();
      const s = el("div", null, "controls-strip");
      s.append(
        pill(res.ok ? "Healthy" : "Unavailable", res.ok ? "ok" : "bad"),
        ...(res.health?.yt_dlp ? [pill("yt-dlp " + res.health.yt_dlp, "indigo")] : []),
        ...(res.health?.pot_ok !== undefined ? [pill(res.health.pot_ok ? "bgutil OK" : "bgutil Down", res.health.pot_ok ? "ok" : "warn")] : []),
      );
      scOut.append(s);
      if (res.error) scOut.append(el("pre", res.error));
    });
    scCard.append(scStrip, scForm, scTestBtn, scOut);
    page.append(scCard);

    // Cookie Pool Card
    const ckCard = card("YouTube / YT Music Cookie Failover Pool", "Up to 20 ordered cookies. Automatically fails over on bot-check, LOGIN_REQUIRED, or HTTP 401/403/429. Secrets are never returned.");
    if ((data.cookies || []).length) {
      makeTable(ckCard, ["Priority", "Label", "Health", "Auth", "Stats", "Actions"], data.cookies.map((c, idx) => {
        const h = c.health || {};
        const hPill = h.state === "cooldown"
          ? pill("Cooldown " + Math.ceil((h.cooldown_secs_left || 0) / 60) + "m", "warn")
          : pill(h.state === "healthy" ? "Healthy" : "Untested", h.state === "healthy" ? "ok" : "");
        const acts = el("div", null, "controls-strip");
        if (idx > 0) {
          const topBtn = el("button", "↑ Primary", "secondary");
          topBtn.onclick = () => run(async () => { await api("cookies/" + c.id + "/move", "POST", { dir: "top" }); await renderDashboard(); });
          acts.append(topBtn);
        }
        const rstBtn = el("button", "Reset Health", "secondary");
        rstBtn.onclick = () => run(async () => { await api("cookies/" + c.id + "/reset-health", "POST", {}); await renderDashboard(); });
        const rmBtn = el("button", "Remove", "danger");
        rmBtn.onclick = () => run(async () => { await api("cookies/" + c.id, "DELETE"); await renderDashboard(); });
        acts.append(rstBtn, rmBtn);
        return [
          idx === 0 ? "#1 Primary" : "#" + (idx + 1) + " Backup",
          c.label,
          hPill,
          pill(c.looks_authenticated ? "Auth" : "Basic", c.looks_authenticated ? "ok" : ""),
          (h.ok_count || 0) + " ok / " + (h.fail_count || 0) + " fail",
          acts,
        ];
      }));
    }
    const ckForm = el("form", null, "stack");
    const ckLbl = el("input");
    ckLbl.placeholder = "Cookie label (e.g. Account 1)";
    const ckVal = el("textarea");
    ckVal.rows = 3;
    ckVal.placeholder = "Paste raw Cookie header or Netscape cookies.txt content...";
    const ckRow = el("div", null, "controls-strip");
    ckRow.append(el("button", "Add Cookie to Pool"));
    if ((data.cookies || []).length) {
      const clrAll = el("button", "Clear All Cookies", "danger");
      clrAll.type = "button";
      clrAll.onclick = () => run(async () => { await api("cookies", "DELETE"); await renderDashboard(); });
      ckRow.append(clrAll);
    }
    ckForm.onsubmit = e => {
      e.preventDefault();
      if (!ckVal.value.trim()) return;
      run(async () => {
        await api("cookies", "POST", { label: ckLbl.value.trim(), cookie: ckVal.value });
        ckLbl.value = "";
        ckVal.value = "";
        notice("Cookie added to failover pool!");
        await renderDashboard();
      });
    };
    ckForm.append(ckLbl, ckVal, ckRow);
    const upForm = el("form", null, "toolbar");
    const upFile = el("input");
    upFile.type = "file";
    upFile.accept = ".txt,.cookies";
    upForm.append(upFile, el("button", "Upload cookies.txt", "secondary"));
    upForm.onsubmit = e => {
      e.preventDefault();
      if (!upFile.files?.[0]) return;
      const fd = new FormData();
      fd.append("file", upFile.files[0]);
      run(async () => { await api("cookies/upload", "POST", fd); notice("Cookie file uploaded!"); await renderDashboard(); });
    };
    ckCard.append(ckForm, upForm);
    page.append(ckCard);

    // Providers & Cache Card
    const provCard = card("Providers, Fallbacks & Cache", "Optional Spotify credentials, Invidious/Piped URLs, SoundCloud client_id override, and disk cache limit.");
    const pf = el("form", null, "stack");
    const inv = el("textarea"); inv.rows = 2; inv.placeholder = "Invidious instances (one URL per line)"; inv.value = (data.invidious_instances || []).join("\n");
    const pip = el("textarea"); pip.rows = 2; pip.placeholder = "Piped instances (one URL per line)"; pip.value = (data.piped_instances || []).join("\n");
    const spId = el("input"); spId.placeholder = "Spotify Client ID"; spId.value = data.spotify_client_id || "";
    const spSec = el("input"); spSec.type = "password"; spSec.placeholder = data.spotify_secret_set ? "Spotify Secret set (leave blank to keep)" : "Spotify Client Secret";
    const lim = el("input"); lim.type = "number"; lim.min = "64"; lim.max = "51200"; lim.value = String(data.engine?.cache_limit_mb || 1024);
    const pRow = el("div", null, "controls-strip");
    pRow.append(el("button", "Save Providers & Limits"));
    const purgeBtn = el("button", "Purge Cache", "danger"); purgeBtn.type = "button";
    purgeBtn.onclick = () => run(async () => { const r = await api("cache/clear", "POST", {}); notice("Cleared " + r.removed_files + " files (" + fmtBytes(r.freed_bytes) + ")"); await renderDashboard(); });
    const scRefBtn = el("button", "Refresh SoundCloud ID", "secondary"); scRefBtn.type = "button";
    scRefBtn.onclick = () => run(async () => { await api("soundcloud/refresh", "POST", {}); notice("SoundCloud client_id refreshed!"); });
    pRow.append(purgeBtn, scRefBtn);
    pf.onsubmit = e => {
      e.preventDefault();
      run(async () => {
        const body = {
          invidious_instances: inv.value,
          piped_instances: pip.value,
          spotify_client_id: spId.value,
          cache_limit_mb: Number(lim.value || 1024),
        };
        if (spSec.value.trim()) body.spotify_client_secret = spSec.value.trim();
        await api("config", "PUT", body);
        notice("Provider settings updated!");
        await renderDashboard();
      });
    };
    pf.append(inv, pip, spId, spSec, lim, pRow);
    provCard.append(pf);
    page.append(provCard);

    // YouTube Debug Matrix Card
    const dbgCard = card("YouTube Debug Matrix", "Probes every cookie (plus anonymous), every InnerTube client profile, Watch HTML, fallbacks, and SoundCloud fallback matching — including end-of-file Tail probe.");
    const df = el("form", null, "toolbar");
    const di = el("input");
    di.placeholder = "Paste YouTube URL, 11-char ID, or search query...";
    const dOut = el("div");
    df.onsubmit = e => {
      e.preventDefault();
      if (!di.value.trim()) return;
      run(async () => {
        dOut.replaceChildren(el("p", "Running YouTube Debug Matrix…"));
        const res = await api("youtube/debug", "POST", { input: di.value.trim() });
        dOut.replaceChildren();
        const top = el("div", null, "controls-strip");
        top.append(
          pill(res.ok ? "Playable Path Found" : "Blocked", res.ok ? "ok" : "bad"),
          ...(res.video_id ? [pill("id: " + res.video_id, "mono")] : []),
        );
        dOut.append(top);
        if (res.matrix?.length) {
          const fmtP = v => v && typeof v === "object" ? ("Ok" in v ? String(v.Ok) : String(v.Err)) : "—";
          makeTable(dOut, ["Cookie", "Client", "API", "Playability", "0–1B", "Tail", "Latency", "Verdict"], res.matrix.map(r => [
            r.cookie_label, r.profile, String(r.api_status ?? "—"),
            [r.playability_status, r.playability_reason].filter(Boolean).join(": ") || "—",
            fmtP(r.probe_0_1), fmtP(r.probe_300k), (r.latency_ms || 0) + " ms",
            pill(r.verdict, r.verdict === "playable" ? "ok" : (r.verdict === "bot_check" ? "warn" : "bad")),
          ]));
        }
      });
    };
    df.append(di, el("button", "Run YouTube Debug"));
    dbgCard.append(df, dOut);
    page.append(dbgCard);

    // Active Guilds
    if ((data.guilds || []).length) {
      const gCard = card("Guild Queues", "Servers currently storing queues/settings on this bot node.");
      makeTable(gCard, ["Guild ID", "Playing", "Queue", "Mode", "Now Playing"], data.guilds.map(g => [
        g.guild_id,
        pill(g.is_playing ? "Playing" : "Paused/Idle", g.is_playing ? "ok" : ""),
        String(g.queue_len),
        g.queue_mode + " / " + g.repeat_mode,
        g.current_title || "—",
      ]));
      page.append(gCard);
    }

    root.append(page);
  }

  (async () => {
    try {
      const info = await fetch("/api/admin/auth/info").then(r => r.json());
      if (!info.password_required || token) await renderDashboard();
      else renderLogin();
    } catch {
      renderLogin();
    }
  })();
})();
