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
    retried: false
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

  function setView(view) {
    state.view = view;
    setVisible("view-status", view === "status");
    setVisible("view-transfers", view === "transfers");
    setVisible("view-library", view === "library");
    const pairs = [["nav-status", "status"], ["nav-transfers", "transfers"], ["nav-library", "library"]];
    pairs.forEach(([id, name]) => {
      $(id).setAttribute("aria-pressed", name === view ? "true" : "false");
    });
    clearPoll();
    if (!state.token) return;
    if (view === "status") {
      loadStatus().catch(() => {});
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
