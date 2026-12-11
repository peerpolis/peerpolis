"use strict";

(function () {
  const API = "/api/v1";
  const TOKEN_KEY = "peerpolis.remote.token";
  const POLL_VISIBLE_MS = 2000;
  const POLL_HIDDEN_MS = 10000;
  const FETCH_TIMEOUT_MS = 8000;

  const state = {
    token: sessionStorage.getItem(TOKEN_KEY) || "",
    view: "status",
    pollTimer: 0,
    backoff: POLL_VISIBLE_MS,
    statusEtag: "",
    transfersEtag: "",
    search: "",
    artists: [],
    album: null,
    albumTracks: [],
    queue: [],
    index: -1,
    retried: false,
    playerResults: {},
    playerBusy: {},
    commandSeq: 0,
    clientInstanceId: ""
  };

  const $ = (id) => document.getElementById(id);
  const audio = $("audio");

  function setText(id, text) {
    $(id).textContent = text;
  }

  function setVisible(id, visible) {
    $(id).hidden = !visible;
  }

  function el(tag, text, attrs) {
    const node = document.createElement(tag);
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    if (attrs) {
      Object.keys(attrs).forEach((key) => {
        const value = attrs[key];
        if (key === "class") {
          node.className = value;
        } else if (key === "onclick") {
          node.addEventListener("click", value);
        } else if (key === "onchange") {
          node.addEventListener("change", value);
        } else if (value !== undefined && value !== null && value !== false) {
          node.setAttribute(key, value === true ? "" : String(value));
        }
      });
    }
    return node;
  }

  function clear(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function fmtBytes(bytes) {
    const n = Number(bytes) || 0;
    if (n < 1024) return n + " B";
    const units = ["KiB", "MiB", "GiB", "TiB"];
    let value = n / 1024;
    let unit = 0;
    while (value >= 1024 && unit < units.length - 1) {
      value /= 1024;
      unit += 1;
    }
    return value.toFixed(1) + " " + units[unit];
  }

  function fmtDuration(seconds) {
    const s = Math.max(0, Math.floor(Number(seconds) || 0));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = s % 60;
    if (h > 0) return h + ":" + String(m).padStart(2, "0") + ":" + String(sec).padStart(2, "0");
    return m + ":" + String(sec).padStart(2, "0");
  }

  function setConn(text, offline) {
    const badge = $("conn");
    badge.textContent = text;
    badge.classList.toggle("offline", Boolean(offline));
  }

  function showBanner(text) {
    const banner = $("banner");
    banner.textContent = text;
    banner.hidden = !text;
  }

  function showPlayerError(text) {
    const node = $("player-error");
    node.textContent = text || "";
    node.hidden = !text;
  }

  function showLoginError(text) {
    const node = $("login-error");
    node.textContent = text || "";
    node.hidden = !text;
  }

  async function request(path, options) {
    const opts = options || {};
    const headers = { "Authorization": "Bearer " + state.token };
    if (opts.body !== undefined && opts.body !== null) {
      headers["Content-Type"] = "application/json";
    }
    if (opts.etag) {
      headers["If-None-Match"] = opts.etag;
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
    let response;
    try {
      response = await fetch(path, {
        method: opts.method || "GET",
        headers: headers,
        body: opts.body === undefined || opts.body === null ? undefined : JSON.stringify(opts.body),
        signal: controller.signal,
        cache: "no-store",
        credentials: "omit"
      });
    } finally {
      clearTimeout(timer);
    }
    if (response.status === 401) {
      forgetToken("This token was revoked or is no longer accepted.");
      throw new Error("unauthorized");
    }
    if (response.status === 304) {
      return { notModified: true, etag: opts.etag || "" };
    }
    let payload = null;
    try {
      payload = await response.json();
    } catch (ignored) {
      payload = null;
    }
    if (!response.ok) {
      const message = payload && payload.error && payload.error.message ? payload.error.message : "Request failed (" + response.status + ")";
      const error = new Error(message);
      error.status = response.status;
      throw error;
    }
    return { data: payload, etag: response.headers.get("ETag") || "" };
  }

  function forgetToken(message) {
    state.token = "";
    state.statusEtag = "";
    state.transfersEtag = "";
    sessionStorage.removeItem(TOKEN_KEY);
    stopPlayback();
    setVisible("app", false);
    setVisible("player", false);
    setVisible("login", true);
    $("token").value = "";
    $("logout").hidden = true;
    showLoginError(message || "");
    clearPoll();
  }

  function clearPoll() {
    if (state.pollTimer) {
      clearTimeout(state.pollTimer);
      state.pollTimer = 0;
    }
  }

  function schedulePoll(delay) {
    clearPoll();
    state.pollTimer = setTimeout(poll, delay);
  }

  async function poll() {
    if (!state.token) return;
    if (!navigator.onLine) {
      setConn("Offline", true);
      showBanner("Offline — retrying when the connection returns.");
      schedulePoll(POLL_HIDDEN_MS);
      return;
    }
    try {
      if (state.view === "status") {
        await loadStatus();
      } else if (state.view === "players") {
        await loadPlayers();
      } else if (state.view === "transfers") {
        await loadTransfers();
      }
      showBanner("");
      setConn("Online", false);
      state.backoff = POLL_VISIBLE_MS;
      schedulePoll(document.hidden ? POLL_HIDDEN_MS : POLL_VISIBLE_MS);
    } catch (error) {
      if (!state.token) return;
      setConn("Reconnecting…", true);
      showBanner("Connection problem — retrying…");
      state.backoff = Math.min(30000, Math.max(1000, state.backoff * 2));
      schedulePoll(state.backoff);
    }
  }

  async function loadStatus() {
    const result = await request(API + "/status", { etag: state.statusEtag });
    if (result.notModified) return;
    state.statusEtag = result.etag;
    const data = result.data;
    setText("st-version", data.version || "—");
    setText("st-uptime", fmtDuration(data.uptime_seconds));
    setText("st-device", (data.node && data.node.device_name) || "—");
    setText("st-groups", data.groups ? String(data.groups.total) : "—");
    setText("st-swarms", data.groups ? (data.groups.active_private_swarms + " private / " + data.groups.active_public_swarms + " public") : "—");
    setText("st-transfers", data.transfers ? (data.transfers.active + " active, " + data.transfers.seeding + " seeding, " + data.transfers.paused + " paused, " + data.transfers.total + " total") : "—");
    setText("st-remote", data.remote ? ((data.remote.lan_exposed ? "LAN" : "local") + (data.remote.tls ? " · TLS" : " · plain HTTP") + " · " + data.remote.bind) : "—");
    setText("st-library", data.library && data.library.available ? "available" : "not configured");
  }

  async function loadTransfers() {
    const result = await request(API + "/transfers?limit=200", { etag: state.transfersEtag });
    if (result.notModified) return;
    state.transfersEtag = result.etag;
    renderTransfers(result.data.items || []);
  }

  function renderTransfers(items) {
    const body = $("transfers-body");
    clear(body);
    items.forEach((transfer) => {
      const row = el("tr");
      row.appendChild(el("td", transfer.file_name || transfer.id));
      row.appendChild(el("td", transfer.kind || "—"));
      row.appendChild(el("td", (transfer.state || "—") + (transfer.paused && transfer.pause_reason ? " (" + transfer.pause_reason + ")" : "")));
      const progress = el("td");
      const bar = el("progress", null, { max: "100", value: transfer.total_bytes > 0 ? String(Math.floor((transfer.bytes_downloaded / transfer.total_bytes) * 100)) : "0" });
      progress.appendChild(bar);
      row.appendChild(progress);
      row.appendChild(el("td", fmtBytes(transfer.download_bps) + "/s"));
      row.appendChild(el("td", fmtBytes(transfer.upload_bps) + "/s"));
      row.appendChild(el("td", String(transfer.peers || 0)));
      const actions = el("td");
      actions.appendChild(el("button", "Close", {
        type: "button",
        onclick: () => closeTransfer(transfer)
      }));
      row.appendChild(actions);
      body.appendChild(row);
    });
    setVisible("transfers-empty", items.length === 0);
  }

  async function closeTransfer(transfer) {
    if (!window.confirm("Close this transfer? This cannot be undone.")) return;
    try {
      await request(API + "/transfers/" + encodeURIComponent(transfer.id) + "/close", {
        method: "POST",
        body: { drop_cache: false }
      });
      state.transfersEtag = "";
      await loadTransfers();
    } catch (error) {
      showBanner(error.status === 409 ? "This transfer belongs to a group contract and cannot be closed here." : "Could not close the transfer.");
    }
  }


  // ---- Core M38: Players view -------------------------------------------
  // The footer player above stays browser-local; this view controls players
  // attached to the daemon after they consent and while this tab holds the lease.

  function playerInstanceId() {
    if (!state.clientInstanceId) {
      const bytes = new Uint8Array(8);
      window.crypto.getRandomValues(bytes);
      state.clientInstanceId = Array.from(bytes).map((b) => b.toString(16).padStart(2, "0")).join("");
    }
    return state.clientInstanceId;
  }

  function fmtAge(ms) {
    const s = Math.max(0, Math.floor((Date.now() - Number(ms || 0)) / 1000));
    if (s < 60) return s + "s ago";
    const m = Math.floor(s / 60);
    if (m < 60) return m + "m ago";
    const h = Math.floor(m / 60);
    if (h < 48) return h + "h ago";
    return Math.floor(h / 24) + "d ago";
  }

  function fmtUntil(ms) {
    const s = Math.max(0, Math.ceil((Number(ms || 0) - Date.now()) / 1000));
    if (s < 60) return s + "s";
    return Math.ceil(s / 60) + "m";
  }

  const COMMAND_RESULTS = {
    consent_required: "This controller has not been allowed on this player.",
    scope_denied: "That control was not allowed (volume access is separate).",
    lease_held: "Another controller is using this player. Take it over first.",
    owner_cooldown: "This player is being used locally. Try again in a moment.",
    player_offline: "This player is offline; that action cannot be queued.",
    queue_full: "Too many queued commands for this player.",
    cast_active: "This player is casting. Stop casting first.",
    out_of_range: "That position is outside the track.",
    no_track: "Nothing is loaded on this player.",
    unsupported_action: "This player does not support that action.",
    rate_limited: "Slow down — too many commands."
  };

  function commandResultText(data) {
    if (!data) return "";
    if (data.status === "applied") return "Applied on this player.";
    if (data.status === "queued") return "Queued — applies if the player reconnects within 60 seconds.";
    if (data.status === "pending") return "Sent — waiting for confirmation.";
    if (data.status === "duplicate") return "Already applied.";
    if (data.status === "superseded") return "Superseded by local control on the player.";
    if (data.status === "expired") return "Not delivered: offline for more than 60 seconds. Not executed.";
    if (data.status === "timeout") return "Sent — no confirmation from the player.";
    if (data.status === "rejected") return COMMAND_RESULTS[data.error_code] || "The player refused that command.";
    return data.status || "";
  }

  async function loadPlayers() {
    const result = await request(API + "/players");
    renderPlayers(result.data.players || []);
  }

  function renderPlayers(players) {
    const content = $("players-content");
    clear(content);
    const grid = el("div", null, { class: "player-grid" });
    players.forEach((player) => grid.appendChild(playerCard(player)));
    content.appendChild(grid);
    setVisible("players-empty", players.length === 0);
  }

  function playerCard(p) {
    const card = el("article", null, { class: "player-card" });
    const head = el("div", null, { class: "player-head" });
    head.appendChild(el("h3", p.device_name || p.player_id));
    head.appendChild(el("span", p.online ? "Online" : "Offline", { class: "badge" + (p.online ? "" : " offline") }));
    card.appendChild(head);

    const meta = el("p", "PeerPolis Music " + (p.app_version || "?") + " · last seen " + fmtAge(p.last_seen_ms) +
      (p.offline_reason ? " (" + p.offline_reason + ")" : ""), { class: "muted" });
    card.appendChild(meta);

    const now = el("p", p.state && p.state.title
      ? p.state.title + (p.state.artist ? " — " + p.state.artist : "") + " · " +
        fmtDuration(p.state.position_ms / 1000) + " / " + fmtDuration(p.state.duration_ms / 1000)
      : (p.online ? "Idle" : "Not reporting"), { class: "player-now" });
    card.appendChild(now);

    const granted = Boolean(p.consent && p.consent.granted);
    const scopes = (p.consent && p.consent.scopes) || [];
    let consentText;
    if (granted) {
      consentText = "Allowed: " + scopes.join(", ");
    } else if (p.consent && p.consent.pending) {
      consentText = "Waiting for approval on the player…";
    } else if (p.consent && p.consent.denied_until_ms > Date.now()) {
      consentText = "Declined. You can ask again in " + fmtUntil(p.consent.denied_until_ms) + ".";
    } else {
      consentText = "Not allowed yet.";
    }
    card.appendChild(el("p", consentText, { class: "player-consent" }));

    let leaseText = "";
    if (p.owner_active) {
      leaseText = "In use locally on this player.";
    } else if (p.lease && p.lease.holder === "you") {
      leaseText = "You are controlling this player.";
    } else if (p.lease) {
      leaseText = (p.lease.holder_label || "Another controller") + " is controlling this player.";
    }
    if (leaseText) card.appendChild(el("p", leaseText, { class: "player-lease" }));

    const actions = el("div", null, { class: "player-actions" });
    if (!granted && p.online) {
      actions.appendChild(el("button", p.consent && p.consent.pending ? "Waiting…" : "Ask to control", {
        type: "button", disabled: Boolean(p.consent && p.consent.pending), onclick: () => askConsent(p)
      }));
    }
    if (granted) {
      actions.appendChild(el("button", "Revoke access", { type: "button", class: "ghost", onclick: () => revokeConsent(p) }));
    }
    if (p.lease && p.lease.holder !== "you") {
      actions.appendChild(el("button", "Take over", { type: "button", onclick: () => takeOver(p) }));
    }
    if (actions.childNodes.length > 0) card.appendChild(actions);

    const busy = Boolean(state.playerBusy[p.player_id]);
    const blocked = !p.online || !granted || p.owner_active || (p.lease && p.lease.holder === "other") || busy;
    const controls = el("div", null, { class: "player-controls" });
    const control = (label, name, extra) => el("button", label, {
      type: "button", disabled: blocked, "aria-label": label + " on " + (p.device_name || p.player_id),
      onclick: () => sendCommand(p, name, extra)
    });
    controls.appendChild(control("⏮", "prev"));
    controls.appendChild(control(p.state && p.state.playing ? "⏸" : "▶", p.state && p.state.playing ? "pause" : "play"));
    controls.appendChild(control("⏭", "next"));
    card.appendChild(controls);

    const duration = p.state && p.state.duration_ms > 0 ? p.state.duration_ms : 0;
    const seekWrap = el("label", null, { class: "player-slider" });
    seekWrap.appendChild(el("span", "Seek"));
    seekWrap.appendChild(el("input", null, {
      type: "range", min: "0", max: String(duration || 1), step: "1000",
      value: String(p.state ? Math.min(p.state.position_ms, duration || p.state.position_ms) : 0),
      disabled: blocked || !duration,
      onchange: (event) => sendCommand(p, "seek", { position_ms: Number(event.target.value) })
    }));
    card.appendChild(seekWrap);

    const volumeAllowed = granted && scopes.includes("volume");
    const volWrap = el("label", null, { class: "player-slider" });
    volWrap.appendChild(el("span", "Volume"));
    volWrap.appendChild(el("input", null, {
      type: "range", min: "0", max: "100", step: "1", value: String(p.state ? p.state.volume : 50),
      disabled: blocked || !volumeAllowed,
      onchange: (event) => sendCommand(p, "set_volume", { volume: Number(event.target.value) })
    }));
    if (!volumeAllowed) volWrap.appendChild(el("span", "not allowed", { class: "muted" }));
    card.appendChild(volWrap);

    if (p.queue && p.queue.depth > 0) {
      card.appendChild(el("p", p.queue.depth + " queued command" + (p.queue.depth === 1 ? "" : "s") + " waiting for a reconnect.", { class: "muted" }));
    }
    if (state.playerResults[p.player_id]) {
      card.appendChild(el("p", state.playerResults[p.player_id], { class: "player-result", role: "status" }));
    }
    return card;
  }

  async function sendCommand(p, action, extra) {
    if (state.playerBusy[p.player_id]) return;
    state.playerBusy[p.player_id] = true;
    state.commandSeq += 1;
    const body = Object.assign({
      action: action,
      ttl_ms: 10000,
      client_instance_id: playerInstanceId(),
      seq: state.commandSeq
    }, extra || {});
    try {
      const result = await request(API + "/players/" + encodeURIComponent(p.player_id) + "/commands", { method: "POST", body: body });
      state.playerResults[p.player_id] = commandResultText(result.data);
    } catch (error) {
      state.playerResults[p.player_id] = error.status === 403
        ? "This controller is not allowed to do that."
        : error.message;
    } finally {
      state.playerBusy[p.player_id] = false;
    }
    await loadPlayers().catch(() => {});
  }

  async function askConsent(p) {
    try {
      await request(API + "/players/" + encodeURIComponent(p.player_id) + "/consent-requests", {
        method: "POST",
        body: { scopes: ["transport"] }
      });
      state.playerResults[p.player_id] = "Approval requested on the player.";
    } catch (error) {
      state.playerResults[p.player_id] = error.message;
    }
    await loadPlayers().catch(() => {});
  }

  async function revokeConsent(p) {
    if (!window.confirm("Revoke this controller's access to " + (p.device_name || "this player") + "?")) return;
    try {
      await request(API + "/players/" + encodeURIComponent(p.player_id) + "/consent", { method: "DELETE" });
      state.playerResults[p.player_id] = "Access revoked.";
    } catch (error) {
      state.playerResults[p.player_id] = error.message;
    }
    await loadPlayers().catch(() => {});
  }

  async function takeOver(p) {
    if (!window.confirm("Take over " + (p.device_name || "this player") + "? Queued commands from the other controller will be discarded.")) return;
    try {
      await request(API + "/players/" + encodeURIComponent(p.player_id) + "/lease/takeover", {
        method: "POST",
        body: { confirm: true }
      });
      state.playerResults[p.player_id] = "You are controlling this player.";
    } catch (error) {
      state.playerResults[p.player_id] = error.message;
    }
    await loadPlayers().catch(() => {});
  }

  function setView(view) {
    state.view = view;
    setVisible("view-status", view === "status");
    setVisible("view-players", view === "players");
    setVisible("view-transfers", view === "transfers");
    setVisible("view-library", view === "library");
    const pairs = [["nav-status", "status"], ["nav-players", "players"], ["nav-transfers", "transfers"], ["nav-library", "library"]];
    pairs.forEach(([id, name]) => {
      $(id).setAttribute("aria-pressed", name === view ? "true" : "false");
    });
    clearPoll();
    if (!state.token) return;
    if (view === "status") {
      loadStatus().catch(() => {});
    } else if (view === "players") {
      loadPlayers().catch(() => {});
    } else if (view === "transfers") {
      loadTransfers().catch(() => {});
    } else {
      loadArtists().catch(() => {});
    }
    schedulePoll(POLL_VISIBLE_MS);
  }

  async function loadArtists() {
    const query = state.search ? "?limit=200&q=" + encodeURIComponent(state.search) : "?limit=200";
    const result = await request(API + "/library/artists" + query);
    state.artists = result.data.items || [];
    renderCrumbs([]);
    renderArtists();
  }

  function renderCrumbs(parts) {
    const crumbs = $("crumbs");
    clear(crumbs);
    const buttons = [];
    buttons.push(el("button", "Artists", {
      type: "button",
      class: "linkish",
      onclick: () => loadArtists().catch(() => {})
    }));
    parts.forEach((part) => {
      buttons.push(el("span", "›", { class: "muted" }));
      buttons.push(el("span", part.label));
    });
    buttons.forEach((node) => crumbs.appendChild(node));
  }

  function renderArtists() {
    const content = $("library-content");
    clear(content);
    const list = el("ul", null, { class: "cards" });
    state.artists.forEach((artist) => {
      const item = el("li");
      item.appendChild(el("button", artist.name + " (" + artist.album_count + " albums)", {
        type: "button",
        class: "card",
        onclick: () => openArtist(artist).catch(() => {})
      }));
      list.appendChild(item);
    });
    content.appendChild(list);
    if (state.artists.length === 0) {
      content.appendChild(el("p", "No artists match this search.", { class: "muted" }));
    }
  }

  async function openArtist(artist) {
    const result = await request(API + "/library/albums?limit=200&artist_id=" + encodeURIComponent(artist.id));
    renderCrumbs([{ label: artist.name }]);
    const content = $("library-content");
    clear(content);
    const list = el("ul", null, { class: "cards" });
    (result.data.items || []).forEach((album) => {
      const item = el("li");
      item.appendChild(el("button", album.album + (album.year ? " (" + album.year + ")" : "") + " · " + album.track_count + " tracks", {
        type: "button",
        class: "card",
        onclick: () => openAlbum(album, artist.name).catch(() => {})
      }));
      list.appendChild(item);
    });
    content.appendChild(list);
  }

  async function openAlbum(album, artistName) {
    const result = await request(API + "/library/albums/" + encodeURIComponent(album.id));
    state.album = result.data;
    state.albumTracks = result.data.tracks || [];
    renderCrumbs([{ label: artistName }, { label: result.data.album }]);
    renderTracks();
  }

  function renderTracks() {
    const content = $("library-content");
    clear(content);
    const table = el("table");
    const caption = el("caption", state.album ? state.album.album : "Album tracks", { class: "sr-only" });
    table.appendChild(caption);
    const head = el("thead");
    const headRow = el("tr");
    ["#", "Title", "Time", "Size", ""].forEach((label) => {
      headRow.appendChild(el("th", label, { scope: "col" }));
    });
    head.appendChild(headRow);
    table.appendChild(head);
    const body = el("tbody");
    state.albumTracks.forEach((track, index) => {
      const row = el("tr");
      row.appendChild(el("td", track.disc_no > 1 ? track.disc_no + "-" + track.track_no : track.track_no));
      row.appendChild(el("td", track.title));
      row.appendChild(el("td", fmtDuration((track.duration_ms || 0) / 1000)));
      row.appendChild(el("td", fmtBytes(track.size_bytes)));
      const actions = el("td");
      actions.appendChild(el("button", "Play", {
        type: "button",
        onclick: () => playIndex(index)
      }));
      row.appendChild(actions);
      body.appendChild(row);
    });
    table.appendChild(body);
    content.appendChild(table);
  }

  async function playIndex(index) {
    if (!state.albumTracks.length) return;
    const bounded = Math.max(0, Math.min(index, state.albumTracks.length - 1));
    state.index = bounded;
    state.retried = false;
    await playCurrent();
  }

  async function playCurrent() {
    const track = state.albumTracks[state.index];
    if (!track) return;
    showPlayerError("");
    setText("track-title", track.title);
    setText("track-meta", (state.album ? state.album.album_artist + " · " + state.album.album : ""));
    try {
      const result = await request(API + "/library/tracks/" + encodeURIComponent(track.id) + "/ticket", { method: "POST" });
      audio.src = result.data.url;
      audio.play().catch(() => {
        showPlayerError("Press play to start playback.");
      });
    } catch (error) {
      showPlayerError("Playback link could not be created: " + error.message);
    }
    updatePlayButton();
    setVisible("player", true);
  }

  function updatePlayButton() {
    const playing = !audio.paused && !audio.ended;
    const button = $("play");
    button.textContent = playing ? "⏸" : "▶";
    button.setAttribute("aria-label", playing ? "Pause" : "Play");
    button.setAttribute("aria-pressed", playing ? "true" : "false");
  }

  function stopPlayback() {
    audio.pause();
    audio.removeAttribute("src");
    audio.load();
    state.queue = [];
    state.index = -1;
    setText("track-title", "Nothing playing");
    setText("track-meta", "");
    updatePlayButton();
  }

  function bindPlayer() {
    $("play").addEventListener("click", () => {
      if (!audio.src) {
        playIndex(state.index >= 0 ? state.index : 0);
        return;
      }
      if (audio.paused) {
        audio.play().catch(() => {});
      } else {
        audio.pause();
      }
    });
    $("prev").addEventListener("click", () => playIndex(state.index - 1));
    $("next").addEventListener("click", () => playIndex(state.index + 1));
    $("seek").addEventListener("input", () => {
      if (Number.isFinite(audio.duration) && audio.duration > 0) {
        audio.currentTime = (Number($("seek").value) / 1000) * audio.duration;
      }
    });
    $("volume").addEventListener("input", () => {
      audio.volume = Number($("volume").value) / 100;
      audio.muted = audio.volume === 0;
      $("mute").setAttribute("aria-pressed", audio.muted ? "true" : "false");
    });
    $("mute").addEventListener("click", () => {
      audio.muted = !audio.muted;
      $("mute").setAttribute("aria-pressed", audio.muted ? "true" : "false");
      $("mute").textContent = audio.muted ? "🔇" : "🔊";
    });
    audio.addEventListener("play", updatePlayButton);
    audio.addEventListener("pause", updatePlayButton);
    audio.addEventListener("ended", () => {
      if (state.index + 1 < state.albumTracks.length) {
        playIndex(state.index + 1);
      } else {
        updatePlayButton();
      }
    });
    audio.addEventListener("timeupdate", () => {
      const duration = Number.isFinite(audio.duration) && audio.duration > 0 ? audio.duration : 0;
      $("seek").value = duration > 0 ? String(Math.floor((audio.currentTime / duration) * 1000)) : "0";
      setText("elapsed", fmtDuration(audio.currentTime));
    });
    audio.addEventListener("error", () => {
      if (!audio.src) return;
      if (!state.retried && state.albumTracks[state.index]) {
        state.retried = true;
        playCurrent();
        return;
      }
      showPlayerError("Playback link expired; press play again.");
    });
    audio.volume = Number($("volume").value) / 100;
  }

  function bindNav() {
    $("nav-status").addEventListener("click", () => setView("status"));
    $("nav-players").addEventListener("click", () => setView("players"));
    $("nav-transfers").addEventListener("click", () => setView("transfers"));
    $("nav-library").addEventListener("click", () => setView("library"));
    $("search-form").addEventListener("submit", (event) => {
      event.preventDefault();
      state.search = $("search").value.trim();
      loadArtists().catch(() => {});
    });
    $("logout").addEventListener("click", () => forgetToken(""));
  }

  function bindKeyboard() {
    document.addEventListener("keydown", (event) => {
      const target = event.target;
      if (target && (target.tagName === "INPUT" || target.tagName === "TEXTAREA" || target.tagName === "SELECT" || target.tagName === "BUTTON")) {
        return;
      }
      if (event.key === " " || event.code === "Space") {
        event.preventDefault();
        $("play").click();
      } else if (event.key === "ArrowRight") {
        if (audio.src) audio.currentTime = Math.min(audio.duration || 0, audio.currentTime + 10);
      } else if (event.key === "ArrowLeft") {
        if (audio.src) audio.currentTime = Math.max(0, audio.currentTime - 10);
      }
    });
  }

  function showApp() {
    setVisible("login", false);
    setVisible("app", true);
    setVisible("player", true);
    $("logout").hidden = false;
    showLoginError("");
  }

  async function connect(token) {
    state.token = token;
    try {
      state.statusEtag = "";
      await loadStatus();
      sessionStorage.setItem(TOKEN_KEY, token);
      showApp();
      setConn("Online", false);
      setView("status");
      return true;
    } catch (error) {
      if (error.status === 401) {
        showLoginError("That access token was not accepted.");
      } else {
        showLoginError("Could not reach the daemon: " + error.message);
      }
      return false;
    }
  }

  function bindLogin() {
    $("login-form").addEventListener("submit", (event) => {
      event.preventDefault();
      const token = $("token").value.trim();
      if (!token) {
        showLoginError("Enter the access token.");
        return;
      }
      connect(token).then((ok) => {
        if (!ok) {
          $("token").value = "";
        }
      });
    });
  }

  function bindLifecycle() {
    document.addEventListener("visibilitychange", () => {
      clearPoll();
      if (state.token) {
        schedulePoll(document.hidden ? POLL_HIDDEN_MS : 0);
      }
    });
    window.addEventListener("online", () => {
      showBanner("");
      if (state.token) schedulePoll(0);
    });
    window.addEventListener("offline", () => {
      setConn("Offline", true);
      showBanner("Offline — retrying when the connection returns.");
    });
  }

  function boot() {
    bindLogin();
    bindNav();
    bindPlayer();
    bindKeyboard();
    bindLifecycle();
    if (!state.token) {
      setVisible("login", true);
      return;
    }
    connect(state.token).then((ok) => {
      if (!ok) forgetToken("Stored token was not accepted. Enter a new one.");
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
