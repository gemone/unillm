(() => {
  "use strict";

  const SESSION_ADMIN_KEY = "unillm_admin_token";
  const SESSION_DATA_KEY = "unillm_playground_key";
  const SESSION_VKEYS_KEY = "unillm_session_vkeys";
  const LOCAL_THEME_KEY = "unillm_theme";
  const WEIGHT_COLORS = ["#6366f1", "#22d3ee", "#10b981", "#f59e0b", "#ec4899", "#8b5cf6"];
  const DEFAULT_BASE_URLS = {
    openai: "https://api.openai.com/v1",
    anthropic: "https://api.anthropic.com/v1",
    openrouter: "https://openrouter.ai/api/v1",
    deepseek: "https://api.deepseek.com",
  };

  const VIEW_TITLES = {
    overview: "Overview",
    playground: "Playground",
    providers: "Providers & Key Pools",
    plugins: "Proto / gRPC Plugins",
    routes: "Routes & Models",
    "virtual-keys": "Virtual Keys",
    logs: "Logs, Usage & Cache",
  };

  const state = {
    adminToken: sessionStorage.getItem(SESSION_ADMIN_KEY) || "",
    view: "overview",
    overviewGroup: "model",
    routesSubtab: "routes",
    providers: [],
    pluginsDb: [],
    pluginsRuntime: [],
    routes: [],
    models: [],
    vkeys: [],
    modalSubmit: null,
    streamAbort: null,
  };

  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  function esc(val) {
    return String(val ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function toast(msg, kind = "ok") {
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    el.textContent = msg;
    $("#toast-container").appendChild(el);
    setTimeout(() => el.remove(), 3600);
  }

  function fmtNum(n) {
    return Number(n || 0).toLocaleString();
  }

  function fmtTime(iso) {
    if (!iso) return "—";
    try {
      return new Date(iso).toLocaleString();
    } catch {
      return String(iso);
    }
  }

  function fmtCost(v) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
    return `$${Number(v).toFixed(4)}`;
  }

  function shortUuid(u) {
    const s = String(u || "");
    if (s.length <= 14) return s;
    return `${s.slice(0, 8)}…${s.slice(-4)}`;
  }

  function maskSecretPreview(secret) {
    const s = String(secret || "");
    if (s.length > 16) return `${s.slice(0, 10)}••••${s.slice(-4)}`;
    if (s.length > 4) return `${s.slice(0, 4)}••••`;
    return "••••";
  }

  function getSessionVKeys() {
    try {
      const parsed = JSON.parse(sessionStorage.getItem(SESSION_VKEYS_KEY) || "{}");
      return parsed && typeof parsed === "object" ? parsed : {};
    } catch {
      return {};
    }
  }

  function saveSessionVKey(id, secret) {
    if (!id || !secret) return;
    const map = getSessionVKeys();
    map[id] = secret;
    sessionStorage.setItem(SESSION_VKEYS_KEY, JSON.stringify(map));
  }

  function removeSessionVKey(id) {
    if (!id) return;
    const map = getSessionVKeys();
    delete map[id];
    sessionStorage.setItem(SESSION_VKEYS_KEY, JSON.stringify(map));
  }

  async function copyText(text, label = "Copied to clipboard") {
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        toast(label);
        return;
      }
    } catch { /* fallback below */ }
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand("copy");
      toast(label);
    } catch {
      toast("Clipboard unavailable — copy manually", "err");
    } finally {
      ta.remove();
    }
  }

  async function api(path, opts = {}) {
    const headers = new Headers(opts.headers || {});
    if (state.adminToken && path.startsWith("/admin")) {
      headers.set("authorization", `Bearer ${state.adminToken}`);
    }
    if (opts.body && !headers.has("content-type")) {
      headers.set("content-type", "application/json");
    }
    const resp = await fetch(path, { ...opts, headers });
    if (resp.status === 401 && path.startsWith("/admin")) {
      openAuthOverlay("Unauthorized — check your UNILLM_ADMIN_TOKEN.");
      throw new Error("unauthorized");
    }
    if (resp.status === 204) return null;
    const text = await resp.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = null;
    }
    if (!resp.ok) {
      const msg = json?.error?.message || text || `HTTP ${resp.status}`;
      throw new Error(msg);
    }
    return json;
  }

  function initTheme() {
    const saved = localStorage.getItem(LOCAL_THEME_KEY) || "dark";
    document.documentElement.setAttribute("data-theme", saved);
  }

  function toggleTheme() {
    const cur = document.documentElement.getAttribute("data-theme") || "dark";
    const next = cur === "dark" ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    localStorage.setItem(LOCAL_THEME_KEY, next);
  }

  function openAuthOverlay(errMsg = "") {
    $("#auth-overlay").classList.remove("hidden");
    $("#auth-token-input").value = state.adminToken;
    const err = $("#auth-error");
    if (errMsg) {
      err.textContent = errMsg;
      err.classList.remove("hidden");
    } else {
      err.classList.add("hidden");
    }
    updateTokenButton();
  }

  function closeAuthOverlay() {
    $("#auth-overlay").classList.add("hidden");
    updateTokenButton();
  }

  function updateTokenButton() {
    const btn = $("#token-btn");
    if (state.adminToken) {
      btn.textContent = "Admin ● Connected";
      btn.className = "btn btn-secondary btn-sm";
    } else {
      btn.textContent = "Set Admin Token";
      btn.className = "btn btn-ghost btn-sm";
    }
  }

  function setView(view) {
    state.view = view;
    $$(".nav-item").forEach((b) => b.classList.toggle("active", b.dataset.view === view));
    $$(".view").forEach((s) => s.classList.toggle("active", s.id === `view-${view}`));
    $("#view-title").textContent = VIEW_TITLES[view] || view;
    $("#sidebar").classList.remove("open");
    $("#sidebar-backdrop").classList.add("hidden");
    refreshActiveView();
  }

  async function refreshStatus() {
    try {
      const h = await fetch("/health");
      const hp = $("#health-pill");
      hp.className = `pill ${h.ok ? "pill-ok" : "pill-err"}`;
      hp.innerHTML = `<span class="dot"></span>${h.ok ? "health ok" : "health down"}`;
    } catch {
      $("#health-pill").className = "pill pill-err";
    }
    try {
      const r = await fetch("/ready");
      const rp = $("#ready-pill");
      rp.className = `pill ${r.ok ? "pill-ok" : "pill-warn"}`;
      rp.innerHTML = `<span class="dot"></span>${r.ok ? "ready" : "no keys"}`;
    } catch {
      $("#ready-pill").className = "pill pill-err";
    }
  }

  async function refreshActiveView() {
    await refreshStatus();
    if (!state.adminToken && state.view !== "playground") return;
    try {
      switch (state.view) {
        case "overview": await loadOverview(); break;
        case "playground": await loadPlaygroundHints(); break;
        case "providers": await loadProviders(); break;
        case "plugins": await loadPlugins(); break;
        case "routes": await loadRoutesAndModels(); break;
        case "virtual-keys": await loadVirtualKeys(); break;
        case "logs": await loadLogsAndUsage(); break;
      }
    } catch (e) {
      if (e.message !== "unauthorized") toast(e.message, "err");
    }
  }

  function openModal(title, html, onSubmit, submitLabel = "Save") {
    $("#modal-title").textContent = title;
    $("#modal-body").innerHTML = html;
    $("#modal-error").classList.add("hidden");
    $("#modal-submit").textContent = submitLabel;
    state.modalSubmit = onSubmit;
    $("#modal-backdrop").classList.remove("hidden");
  }

  function closeModal() {
    $("#modal-backdrop").classList.add("hidden");
    state.modalSubmit = null;
  }

  /* 1) OVERVIEW */
  async function loadOverview() {
    const [totals, grouped, logs, providers, rtPlugins] = await Promise.all([
      api("/admin/usage"),
      api(`/admin/usage?group_by=${encodeURIComponent(state.overviewGroup)}`),
      api("/admin/logs?limit=8"),
      api("/admin/providers"),
      api("/admin/plugins/runtime"),
    ]);
    state.providers = providers || [];

    const t = totals?.[0] || { requests: 0, input_tokens: 0, output_tokens: 0, cache_read: 0, cost_usd: 0 };
    const totalTokens = (t.input_tokens || 0) + (t.output_tokens || 0) + (t.cache_read || 0);
    const hitRatio = totalTokens > 0 ? Math.round(((t.cache_read || 0) / totalTokens) * 100) : 0;
    $("#kpi-requests").textContent = fmtNum(t.requests);
    $("#kpi-tokens").textContent = fmtNum(totalTokens);
    $("#kpi-cache-read").textContent = `Cache read: ${fmtNum(t.cache_read)} (${hitRatio}%)`;
    $("#kpi-cost").textContent = fmtCost(t.cost_usd || 0);

    const activeProviders = state.providers.filter((p) => p.enabled).length;
    let totalKeys = 0;
    let healthyKeys = 0;
    for (const p of state.providers) {
      const combined = [
        ...(p.keys || []).map((k) => ({ enabled: k.enabled, cs: k.health?.circuit_state || "closed" })),
        ...(p.runtime_keys || []).map((k) => ({ enabled: k.enabled, cs: k.circuit_state || "closed" })),
      ];
      totalKeys += combined.length;
      if (p.enabled) healthyKeys += combined.filter((k) => k.enabled && k.cs !== "open").length;
    }
    const enabledPlugins = (rtPlugins || []).filter((p) => p.enabled).length;
    $("#kpi-pool").textContent = `${activeProviders} · ${healthyKeys}/${totalKeys} · ${enabledPlugins}`;
    $("#kpi-pool-meta").textContent = `Providers · Healthy keys · Plugins`;

    const chart = $("#overview-chart");
    if (!grouped || grouped.length === 0) {
      chart.innerHTML = `<div class="muted text-sm">No usage data recorded yet.</div>`;
    } else {
      const maxReq = Math.max(1, ...grouped.map((b) => b.requests || 0));
      chart.innerHTML = grouped.map((b) => {
        const pct = Math.max(3, Math.round(((b.requests || 0) / maxReq) * 100));
        return `
          <div class="bar-row">
            <span class="mono">${esc(b.key || "total")}</span>
            <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
            <span class="mono muted">${fmtNum(b.requests)} req</span>
          </div>
        `;
      }).join("");
    }

    const poolEl = $("#overview-pools");
    if (state.providers.length === 0) {
      poolEl.innerHTML = `<div class="muted text-sm">No providers configured yet.</div>`;
    } else {
      poolEl.innerHTML = state.providers.map((p) => {
        const all = [
          ...(p.keys || []).map((k) => ({ enabled: k.enabled, cs: k.health?.circuit_state || "closed" })),
          ...(p.runtime_keys || []).map((k) => ({ enabled: k.enabled, cs: k.circuit_state || "closed" })),
        ];
        const openCnt = all.filter((k) => k.cs === "open").length;
        const enCnt = all.filter((k) => k.enabled).length;
        const cls = !p.enabled ? "badge-err" : openCnt > 0 ? "badge-warn" : enCnt > 0 ? "badge-ok" : "badge-warn";
        const label = !p.enabled ? "disabled" : openCnt > 0 ? `${openCnt} cooldown` : enCnt > 0 ? "healthy" : "no keys";
        return `
          <div class="pool-summary">
            <div>
              <strong class="mono">${esc(p.name)}</strong>
              <span class="badge">${esc(p.provider_type)}</span>
              <div class="muted text-sm mono">${enCnt}/${all.length} keys · ${esc(p.base_url)}</div>
            </div>
            <span class="badge ${cls}">${label}</span>
          </div>
        `;
      }).join("");
    }

    const body = $("#overview-logs-body");
    if (!logs || logs.length === 0) {
      body.innerHTML = `<tr><td colspan="6" class="muted">No requests logged yet.</td></tr>`;
    } else {
      body.innerHTML = logs.map((l) => `
        <tr>
          <td class="text-sm muted">${esc(fmtTime(l.created_at))}</td>
          <td class="mono">${esc(l.provider)} / ${esc(l.model)}</td>
          <td class="text-sm muted">${esc(l.inbound_format)} → ${esc(l.outbound_format)}</td>
          <td><span class="badge ${l.status < 400 ? "badge-ok" : "badge-err"}">${esc(l.status)}</span></td>
          <td>${l.cached ? `<span class="badge badge-info">HIT</span>` : `<span class="muted text-sm">—</span>`}</td>
          <td class="mono text-sm">${l.latency_ms != null ? `${l.latency_ms}ms` : "—"}</td>
        </tr>
      `).join("");
    }
  }

  /* 2) PLAYGROUND */
  function renderPlaygroundSessionKeys() {
    const quickMintBtn = $("#pg-quick-mint");
    if (quickMintBtn) quickMintBtn.classList.toggle("hidden", !state.adminToken);
    const wrap = $("#pg-session-keys");
    if (!wrap) return;
    const entries = Object.entries(getSessionVKeys());
    if (entries.length === 0) {
      wrap.classList.add("hidden");
      wrap.innerHTML = "";
      return;
    }
    const curVal = $("#pg-key").value.trim();
    wrap.classList.remove("hidden");
    wrap.innerHTML = `<span class="text-sm muted">Session keys:</span>` + entries.map(([id, secret]) => {
      const active = curVal === secret ? "active" : "";
      return `<button type="button" class="session-key-chip ${active}" data-pick-pg-key="${esc(id)}" title="Click to use key ${esc(shortUuid(id))}">${esc(maskSecretPreview(secret))}</button>`;
    }).join("");
    $$("[data-pick-pg-key]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const secret = getSessionVKeys()[btn.dataset.pickPgKey];
        if (!secret) return;
        $("#pg-key").value = secret;
        sessionStorage.setItem(SESSION_DATA_KEY, secret);
        renderPlaygroundSessionKeys();
        toast("Virtual key selected for Playground");
      });
    });
  }

  async function loadPlaygroundHints() {
    const savedKey = sessionStorage.getItem(SESSION_DATA_KEY) || "";
    if (!$("#pg-key").value && savedKey) $("#pg-key").value = savedKey;
    renderPlaygroundSessionKeys();
    if (!state.adminToken) return;
    try {
      const [routes, models] = await Promise.all([api("/admin/routes"), api("/admin/models")]);
      const names = new Set([
        ...(routes || []).map((r) => r.alias),
        ...(models || []).map((m) => m.native_model),
      ]);
      $("#pg-models-datalist").innerHTML = Array.from(names)
        .map((n) => `<option value="${esc(n)}"></option>`)
        .join("");
    } catch { /* ignore */ }
  }

  async function sendPlayground() {
    const apiKey = $("#pg-key").value.trim();
    if (!apiKey) { toast("Enter a data-plane virtual key first", "err"); return; }
    sessionStorage.setItem(SESSION_DATA_KEY, apiKey);

    const endpoint = $("#pg-inbound").value;
    const outbound = $("#pg-outbound").value;
    const model = $("#pg-model").value.trim() || "gpt-4o";
    const maxTokens = Number($("#pg-max-tokens").value) || undefined;
    const temperature = $("#pg-temp").value !== "" ? Number($("#pg-temp").value) : undefined;
    const system = $("#pg-system").value.trim();
    const prompt = $("#pg-prompt").value;
    const stream = $("#pg-stream").checked;

    let payload;
    if (endpoint === "/v1/chat/completions") {
      const messages = [];
      if (system) messages.push({ role: "system", content: system });
      messages.push({ role: "user", content: prompt });
      payload = { model, messages, stream, max_tokens: maxTokens, temperature };
    } else if (endpoint === "/v1/messages") {
      payload = {
        model, system: system || undefined, messages: [{ role: "user", content: prompt }],
        max_tokens: maxTokens || 512, temperature, stream,
      };
    } else {
      payload = {
        model, instructions: system || undefined,
        input: [{ type: "message", role: "user", content: prompt }],
        max_tokens: maxTokens, temperature, stream,
      };
    }

    const headers = { authorization: `Bearer ${apiKey}`, "content-type": "application/json" };
    if (outbound) headers["x-unillm-response-format"] = outbound;
    const extra = $("#pg-header").value.trim();
    if (extra && extra.includes(":")) {
      const idx = extra.indexOf(":");
      headers[extra.slice(0, idx).trim()] = extra.slice(idx + 1).trim();
    }

    $("#pg-output").textContent = "";
    $("#pg-reasoning").textContent = "";
    $("#pg-reasoning-wrap").classList.add("hidden");
    $("#pg-wire").textContent = "";
    $("#pg-meta").innerHTML = `<span class="badge badge-info">sending…</span>`;

    const ctrl = new AbortController();
    state.streamAbort = ctrl;
    $("#pg-send-btn").disabled = true;
    $("#pg-stop-btn").classList.toggle("hidden", !stream);

    const t0 = performance.now();
    try {
      const resp = await fetch(endpoint, { method: "POST", headers, body: JSON.stringify(payload), signal: ctrl.signal });
      const elapsed = Math.round(performance.now() - t0);
      const badges = [
        `<span class="badge ${resp.ok ? "badge-ok" : "badge-err"}">HTTP ${resp.status}</span>`,
        `<span class="badge">${elapsed}ms</span>`,
      ];
      for (const h of ["x-unillm-cache", "x-unillm-request-id", "x-unillm-plugin-cache", "x-unillm-redacted", "x-unillm-ratelimit-remaining-rpm"]) {
        const v = resp.headers.get(h);
        if (v) badges.push(`<span class="badge badge-info">${esc(h)}: ${esc(v)}</span>`);
      }
      $("#pg-meta").innerHTML = badges.join("");

      if (!stream || !resp.ok || !(resp.headers.get("content-type") || "").includes("text/event-stream")) {
        const raw = await resp.text();
        $("#pg-wire").textContent = raw;
        try {
          const j = JSON.parse(raw);
          let outText = "", reasoning = "";
          if (j.choices?.[0]?.message) {
            outText = j.choices[0].message.content || "";
            reasoning = j.choices[0].message.reasoning_content || "";
          } else if (Array.isArray(j.content)) {
            for (const b of j.content) {
              if (b.type === "text") outText += b.text || "";
              if (b.type === "thinking") reasoning += b.thinking || "";
            }
          } else if (Array.isArray(j.output)) {
            for (const item of j.output) {
              if (item.type === "message" && typeof item.content === "string") outText += item.content;
              if (item.type === "reasoning") reasoning += item.summary || "";
            }
          } else {
            outText = JSON.stringify(j, null, 2);
          }
          if (reasoning) {
            $("#pg-reasoning").textContent = reasoning;
            $("#pg-reasoning-wrap").classList.remove("hidden");
          }
          $("#pg-output").textContent = outText || JSON.stringify(j, null, 2);
        } catch { $("#pg-output").textContent = raw; }
        return;
      }

      const reader = resp.body.getReader();
      const decoder = new TextDecoder();
      let buf = "", outAcc = "", reasonAcc = "";
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        const chunk = decoder.decode(value, { stream: true });
        buf += chunk;
        $("#pg-wire").textContent += chunk;
        const frames = buf.split("\n\n");
        buf = frames.pop() || "";
        for (const frame of frames) {
          for (const line of frame.split("\n")) {
            if (!line.startsWith("data:")) continue;
            const data = line.slice(5).trim();
            if (!data || data === "[DONE]") continue;
            try {
              const ev = JSON.parse(data);
              const delta = ev.choices?.[0]?.delta;
              if (delta?.content) outAcc += delta.content;
              if (delta?.reasoning_content) reasonAcc += delta.reasoning_content;
              if (ev.delta?.type === "text_delta" && ev.delta.text) outAcc += ev.delta.text;
              if (ev.delta?.type === "thinking_delta" && ev.delta.thinking) reasonAcc += ev.delta.thinking;
              if (ev.type === "text_delta" && ev.text) outAcc += ev.text;
              if (ev.type === "reasoning_delta" && ev.text) reasonAcc += ev.text;
              if (ev.type === "error" && ev.error) outAcc += `\n[error: ${ev.error.message || ev.error.kind}]`;
            } catch { /* ignore */ }
          }
        }
        $("#pg-output").textContent = outAcc;
        if (reasonAcc) {
          $("#pg-reasoning").textContent = reasonAcc;
          $("#pg-reasoning-wrap").classList.remove("hidden");
        }
      }
    } catch (e) {
      if (e.name === "AbortError") toast("Stream aborted", "ok");
      else { $("#pg-output").textContent = `Request failed: ${e.message}`; toast(e.message, "err"); }
    } finally {
      $("#pg-send-btn").disabled = false;
      $("#pg-stop-btn").classList.add("hidden");
      state.streamAbort = null;
    }
  }

  /* 3) PROVIDERS -> KEYS */
  async function loadProviders() {
    const list = await api("/admin/providers");
    state.providers = list || [];
    const container = $("#providers-container");

    if (state.providers.length === 0) {
      container.innerHTML = `<article class="card glass muted">No providers configured yet. Click <strong>+ Add Provider</strong> to create a provider and attach multiple weighted API keys under it.</article>`;
      return;
    }

    container.innerHTML = state.providers.map((p) => {
      const items = [
        ...(p.keys || []).map((k) => ({ ...k, _db: true })),
        ...(p.runtime_keys || []).map((k) => ({ ...k, _db: false, health: k })),
      ];
      const enabledPositive = items.filter((k) => k.enabled && Number(k.weight) > 0);
      const totalWeight = enabledPositive.reduce((acc, k) => acc + Number(k.weight), 0);

      const segs = enabledPositive.map((k, idx) => {
        const pct = totalWeight > 0 ? (Number(k.weight) / totalWeight) * 100 : 0;
        const color = WEIGHT_COLORS[idx % WEIGHT_COLORS.length];
        return `<div class="weight-seg" style="width:${pct.toFixed(2)}%;background:${color}" title="${esc(k.name)}: ${pct.toFixed(1)}%"></div>`;
      }).join("");

      const legend = items.map((k, idx) => {
        const isBackup = Number(k.weight) === 0;
        const pct = !k.enabled ? "disabled"
          : isBackup ? "0% backup"
          : totalWeight > 0 ? `${((Number(k.weight) / totalWeight) * 100).toFixed(1)}%`
          : "uniform";
        const color = isBackup ? "#64748b" : WEIGHT_COLORS[idx % WEIGHT_COLORS.length];
        return `<span><span class="legend-dot" style="background:${color}"></span>${esc(k.name)} (${pct})</span>`;
      }).join("");

      const keyRows = items.length === 0
        ? `<tr><td colspan="7" class="muted">No keys attached to this provider yet. Click <strong>+ Add Key</strong> above.</td></tr>`
        : items.map((k) => {
            const h = k.health || {};
            const cs = h.circuit_state || "closed";
            const csCls = cs === "open" ? "badge-err" : cs === "half_open" ? "badge-warn" : "badge-ok";
            const cd = h.cooldown_remaining_secs != null ? ` (${h.cooldown_remaining_secs}s)` : "";
            const models = Array.isArray(k.models) && k.models.length ? k.models.join(", ") : "*";
            const src = k._db ? "db" : (h.source || "env");
            const healthId = h.id || k.id;
            const overrideHint = k.base_url ? `<div class="text-sm muted mono">↳ ${esc(k.base_url)}</div>` : "";
            return `
              <tr>
                <td>
                  <strong>${esc(k.name)}</strong>
                  <div class="mono text-sm muted">${esc(k.key_masked || h.key_masked || "****")}</div>
                  ${overrideHint}
                </td>
                <td class="mono">${Number(k.weight).toFixed(2)}${Number(k.weight) === 0 ? ` <span class="badge badge-warn">backup</span>` : ""}</td>
                <td class="mono text-sm">${esc(models)}</td>
                <td><span class="badge ${csCls}">${esc(cs)}${cd}</span></td>
                <td class="mono text-sm">${fmtNum(h.total_requests)} / ${fmtNum(h.total_failures)}</td>
                <td>
                  ${k._db
                    ? `<input type="checkbox" data-toggle-pkey="${esc(k.id)}" data-prov="${esc(p.name)}" ${k.enabled ? "checked" : ""} />`
                    : `<span class="badge">${esc(src)}</span>`}
                </td>
                <td>
                  <div class="btn-row">
                    <button class="btn btn-ghost btn-sm" data-reset-key="${esc(healthId)}" data-prov="${esc(p.name)}" type="button">Reset</button>
                    ${k._db ? `<button class="btn btn-ghost btn-sm" data-edit-pkey="${esc(k.id)}" data-prov="${esc(p.name)}" type="button">Edit</button>
                    <button class="btn btn-danger btn-sm" data-del-pkey="${esc(k.id)}" data-prov="${esc(p.name)}" type="button">Delete</button>` : `<span class="muted text-sm">${esc(src)}</span>`}
                  </div>
                </td>
              </tr>
            `;
          }).join("");

      const timeoutMeta = p.timeout_secs ? `timeout ${p.timeout_secs}s` : "default timeout";
      return `
        <article class="card glass provider-card ${p.enabled ? "" : "disabled"}">
          <div class="provider-head">
            <div>
              <div class="provider-title-row">
                <h3 class="mono">${esc(p.name)}</h3>
                <span class="badge badge-primary">${esc(p.provider_type)}</span>
                <span class="badge">${esc(p.source)}</span>
                ${!p.enabled ? `<span class="badge badge-err">disabled</span>` : ""}
              </div>
              <div class="provider-meta">
                <code class="mono">${esc(p.base_url)}</code>
                <span class="muted text-sm">retries: ${p.max_retries} · ${timeoutMeta} · ${items.length} key(s)</span>
              </div>
            </div>
            <div class="btn-row">
              ${p.source === "db" ? `<label class="toggle" title="Enable/disable provider"><input type="checkbox" data-toggle-prov="${esc(p.name)}" ${p.enabled ? "checked" : ""} /><span>Enabled</span></label>` : ""}
              <button class="btn btn-primary btn-sm" data-add-key-to="${esc(p.name)}" type="button">+ Add Key</button>
              <button class="btn btn-ghost btn-sm" data-edit-prov="${esc(p.name)}" type="button">Edit</button>
              ${p.source === "db" ? `<button class="btn btn-danger btn-sm" data-del-prov="${esc(p.name)}" type="button">Delete</button>` : ""}
            </div>
          </div>
          ${items.length > 0 ? `<div class="weight-bar">${segs || `<div class="weight-seg" style="width:100%;background:rgba(148,163,184,0.2)"></div>`}</div><div class="weight-legend">${legend}</div>` : ""}
          <div class="table-wrap">
            <table class="table">
              <thead>
                <tr>
                  <th>Key Name / Upstream Secret</th>
                  <th>Weight</th>
                  <th>Models</th>
                  <th>Circuit</th>
                  <th>Req / Fail</th>
                  <th>Enabled</th>
                  <th>Actions</th>
                </tr>
              </thead>
              <tbody>${keyRows}</tbody>
            </table>
          </div>
        </article>
      `;
    }).join("");

    $$("[data-toggle-prov]").forEach((cb) => {
      cb.addEventListener("change", async () => {
        try {
          await api(`/admin/providers/${encodeURIComponent(cb.dataset.toggleProv)}`, {
            method: "PATCH", body: JSON.stringify({ enabled: cb.checked }),
          });
          toast(`Provider '${cb.dataset.toggleProv}' ${cb.checked ? "enabled" : "disabled"}`);
          loadProviders();
        } catch (e) { toast(e.message, "err"); }
      });
    });
    $$("[data-edit-prov]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const p = state.providers.find((x) => x.name === btn.dataset.editProv);
        if (p) openProviderModal(p);
      });
    });
    $$("[data-del-prov]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        if (!confirm(`Delete provider '${btn.dataset.delProv}' and ALL of its keys?`)) return;
        try {
          await api(`/admin/providers/${encodeURIComponent(btn.dataset.delProv)}`, { method: "DELETE" });
          toast("Provider deleted");
          loadProviders();
        } catch (e) { toast(e.message, "err"); }
      });
    });
    $$("[data-add-key-to]").forEach((btn) => {
      btn.addEventListener("click", () => openNestedKeyModal(btn.dataset.addKeyTo, null));
    });
    $$("[data-toggle-pkey]").forEach((cb) => {
      cb.addEventListener("change", async () => {
        try {
          await api(`/admin/providers/${encodeURIComponent(cb.dataset.prov)}/keys/${encodeURIComponent(cb.dataset.togglePkey)}`, {
            method: "PATCH", body: JSON.stringify({ enabled: cb.checked }),
          });
          toast(`Key ${cb.checked ? "enabled" : "disabled"}`);
          loadProviders();
        } catch (e) { toast(e.message, "err"); }
      });
    });
    $$("[data-reset-key]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        try {
          await api(`/admin/providers/${encodeURIComponent(btn.dataset.prov)}/keys/${encodeURIComponent(btn.dataset.resetKey)}/reset-health`, { method: "POST" });
          toast("Circuit breaker reset");
          loadProviders();
        } catch (e) { toast(e.message, "err"); }
      });
    });
    $$("[data-edit-pkey]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const p = state.providers.find((x) => x.name === btn.dataset.prov);
        const k = p?.keys?.find((x) => x.id === btn.dataset.editPkey);
        if (p && k) openNestedKeyModal(p.name, k);
      });
    });
    $$("[data-del-pkey]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        if (!confirm("Delete this API key?")) return;
        try {
          await api(`/admin/providers/${encodeURIComponent(btn.dataset.prov)}/keys/${encodeURIComponent(btn.dataset.delPkey)}`, { method: "DELETE" });
          toast("Key deleted");
          loadProviders();
        } catch (e) { toast(e.message, "err"); }
      });
    });
  }

  function openProviderModal(existing = null) {
    const isEdit = Boolean(existing);
    const html = `
      <div class="form-row">
        <label class="field">
          <span>Provider Name</span>
          <input id="m-p-name" type="text" value="${esc(existing?.name || "")}" placeholder="macmini-qwen or openai" ${isEdit ? "readonly" : ""} required />
        </label>
        <label class="field">
          <span>Protocol Type</span>
          <select id="m-p-type">
            ${["openai", "anthropic", "openrouter", "deepseek"].map((t) => `<option value="${t}" ${existing?.provider_type === t ? "selected" : ""}>${t}</option>`).join("")}
          </select>
        </label>
      </div>
      <label class="field">
        <span>Shared Base URL (inherited by all keys under this provider)</span>
        <input id="m-p-base" type="text" value="${esc(existing?.base_url || DEFAULT_BASE_URLS.openai)}" required />
      </label>
      <div class="form-row">
        <label class="field"><span>Max Retries (5xx / net)</span><input id="m-p-retries" type="number" min="0" value="${existing?.max_retries ?? 2}" /></label>
        <label class="field"><span>Timeout (seconds, optional)</span><input id="m-p-timeout" type="number" min="1" value="${existing?.timeout_secs ?? ""}" placeholder="default" /></label>
      </div>
      <label class="field">
        <span>Default Headers (JSON)</span>
        <textarea id="m-p-headers" class="mono" rows="2">${esc(JSON.stringify(existing?.default_headers || {}))}</textarea>
      </label>
      ${isEdit ? "" : `
        <div class="subsection-divider stack-sm">
          <span class="muted text-sm"><strong>Initial API Key</strong> (optional — you can also add more keys later)</span>
          <div class="form-row">
            <label class="field"><span>Key Name</span><input id="m-p-kname" type="text" placeholder="primary" /></label>
            <label class="field"><span>API Key</span><input id="m-p-ksecret" type="password" placeholder="sk-..." /></label>
            <label class="field"><span>Weight</span><input id="m-p-kweight" type="number" step="0.1" min="0" value="1.0" /></label>
          </div>
        </div>
      `}
      <label class="toggle">
        <input id="m-p-enabled" type="checkbox" ${existing ? (existing.enabled ? "checked" : "") : "checked"} />
        <span>Enabled</span>
      </label>
    `;
    openModal(isEdit ? `Edit Provider: ${existing.name}` : "Add Provider", html, async () => {
      const name = $("#m-p-name").value.trim().toLowerCase();
      const provider_type = $("#m-p-type").value;
      const base_url = $("#m-p-base").value.trim();
      const max_retries = Number($("#m-p-retries").value) || 0;
      const tVal = $("#m-p-timeout").value.trim();
      const timeout_secs = tVal === "" ? null : Number(tVal);
      const default_headers = JSON.parse($("#m-p-headers").value.trim() || "{}");
      const enabled = $("#m-p-enabled").checked;

      if (isEdit) {
        await api(`/admin/providers/${encodeURIComponent(existing.name)}`, {
          method: "PATCH",
          body: JSON.stringify({ provider_type, base_url, default_headers, timeout_secs, max_retries, enabled }),
        });
        toast("Provider updated & child clients rebuilt");
      } else {
        const keys = [];
        const kn = $("#m-p-kname").value.trim();
        const ks = $("#m-p-ksecret").value.trim();
        if (ks) {
          keys.push({
            name: kn || "primary",
            api_key: ks,
            weight: Number($("#m-p-kweight").value),
            models: [],
            enabled: true,
          });
        }
        await api("/admin/providers", {
          method: "POST",
          body: JSON.stringify({ name, provider_type, base_url, default_headers, timeout_secs, max_retries, enabled, keys }),
        });
        toast(`Provider '${name}' saved`);
      }
      await loadProviders();
    });
    if (!isEdit) {
      $("#m-p-type").addEventListener("change", (e) => {
        const cur = $("#m-p-base").value.trim();
        if (!cur || Object.values(DEFAULT_BASE_URLS).includes(cur)) {
          $("#m-p-base").value = DEFAULT_BASE_URLS[e.target.value] || "";
        }
      });
    }
  }

  function openNestedKeyModal(providerName, existing = null) {
    const isEdit = Boolean(existing);
    const parent = state.providers.find((x) => x.name === providerName);
    const html = `
      <div class="muted text-sm">Parent provider: <strong class="mono">${esc(providerName)}</strong> · inherits <code>${esc(parent?.base_url || "")}</code></div>
      <div class="form-row">
        <label class="field"><span>Key Name</span><input id="m-pk-name" type="text" value="${esc(existing?.name || "")}" placeholder="primary" required /></label>
        <label class="field"><span>Weight (>= 0; 0 = backup only)</span><input id="m-pk-weight" type="number" step="0.1" min="0" value="${existing?.weight ?? 1.0}" required /></label>
      </div>
      <label class="field">
        <span>API Key ${isEdit ? "(leave blank to keep current)" : ""}</span>
        <input id="m-pk-secret" type="password" placeholder="sk-..." ${isEdit ? "" : "required"} />
      </label>
      <label class="field">
        <span>Models (comma-separated, * for all)</span>
        <input id="m-pk-models" type="text" value="${esc((existing?.models || []).join(", "))}" placeholder="qwen4-35b-a3b, gpt-*" />
      </label>
      <label class="field">
        <span>Base URL Override (optional — usually leave blank)</span>
        <input id="m-pk-base" type="text" value="${esc(existing?.base_url || "")}" placeholder="Inherit parent provider base_url" />
      </label>
      <label class="toggle">
        <input id="m-pk-enabled" type="checkbox" ${existing ? (existing.enabled ? "checked" : "") : "checked"} />
        <span>Enabled</span>
      </label>
    `;
    openModal(isEdit ? `Edit Key (${providerName})` : `Add Key to ${providerName}`, html, async () => {
      const weight = Number($("#m-pk-weight").value);
      if (!Number.isFinite(weight) || weight < 0) throw new Error("Weight must be finite and >= 0");
      const models = $("#m-pk-models").value.split(",").map((s) => s.trim()).filter(Boolean);
      const base_url = $("#m-pk-base").value.trim() || null;
      const enabled = $("#m-pk-enabled").checked;
      const name = $("#m-pk-name").value.trim();
      const api_key = $("#m-pk-secret").value.trim();
      if (isEdit) {
        const body = { name, weight, models, enabled };
        if (base_url !== null) body.base_url = base_url;
        if (api_key) body.api_key = api_key;
        await api(`/admin/providers/${encodeURIComponent(providerName)}/keys/${encodeURIComponent(existing.id)}`, {
          method: "PATCH", body: JSON.stringify(body),
        });
        toast("Key updated");
      } else {
        await api(`/admin/providers/${encodeURIComponent(providerName)}/keys`, {
          method: "POST",
          body: JSON.stringify({ name, api_key, base_url, models, weight, enabled }),
        });
        toast(`Key added to '${providerName}'`);
      }
      await loadProviders();
    });
  }

  /* 4) PROTO PLUGINS */
  async function loadPlugins() {
    const [db, runtime] = await Promise.all([api("/admin/plugins"), api("/admin/plugins/runtime")]);
    state.pluginsDb = db || [];
    state.pluginsRuntime = runtime || [];
    const dbIds = new Set(state.pluginsDb.map((p) => p.id));

    const pipe = $("#plugin-pipeline");
    const reqNodes = state.pluginsRuntime.filter((p) => (p.hooks || []).includes("on_request"));
    const respNodes = state.pluginsRuntime.filter((p) => (p.hooks || []).includes("on_response") || (p.hooks || []).includes("on_stream_event"));
    const renderNode = (p, phase) => `
      <div class="pipe-node plugin ${p.enabled ? "" : "disabled"}">
        <div class="pipe-title">${esc(p.name)}</div>
        <div class="pipe-sub">p${p.priority} · ${esc(phase)} · ${esc(p.failure_mode)}</div>
      </div>
    `;
    const parts = [];
    reqNodes.forEach((p) => parts.push(renderNode(p, "on_request")));
    parts.push(`<div class="pipe-node core"><div class="pipe-title">Provider Pools</div><div class="pipe-sub">Weighted keys + fallback</div></div>`);
    respNodes.forEach((p) => parts.push(renderNode(p, "on_response / stream")));
    pipe.innerHTML = parts.join(`<span class="pipe-arrow">→</span>`);

    const merged = [
      ...state.pluginsDb.map((p) => ({ ...p, _source: "db" })),
      ...state.pluginsRuntime.filter((p) => !dbIds.has(p.id)).map((p) => ({ ...p, _source: "env/file" })),
    ].sort((a, b) => a.priority - b.priority || a.name.localeCompare(b.name));

    const body = $("#plugins-body");
    if (merged.length === 0) {
      body.innerHTML = `<tr><td colspan="8" class="muted">No plugins registered. Click "+ Register Plugin" or set <code>UNILLM_PLUGINS_CONFIG</code>.</td></tr>`;
      return;
    }
    body.innerHTML = merged.map((p) => `
      <tr>
        <td class="mono">${p.priority}</td>
        <td><strong>${esc(p.name)}</strong><div class="mono text-sm muted">${esc(p.endpoint)}</div></td>
        <td>${(p.hooks || []).map((h) => `<span class="badge badge-primary">${esc(h)}</span>`).join(" ")}</td>
        <td><span class="badge ${p.failure_mode === "fail_closed" ? "badge-err" : "badge-warn"}">${esc(p.failure_mode)}</span></td>
        <td class="mono text-sm">${(p.model_filter || []).length ? esc(p.model_filter.join(", ")) : "*"}</td>
        <td><span class="badge">${esc(p._source)}</span></td>
        <td>
          ${p._source === "db"
            ? `<input type="checkbox" data-toggle-plugin="${esc(p.id)}" ${p.enabled ? "checked" : ""} />`
            : `<span class="badge ${p.enabled ? "badge-ok" : "badge-err"}">${p.enabled ? "on" : "off"}</span>`}
        </td>
        <td>
          ${p._source === "db"
            ? `<div class="btn-row"><button class="btn btn-ghost btn-sm" data-edit-plugin="${esc(p.id)}" type="button">Edit</button><button class="btn btn-danger btn-sm" data-del-plugin="${esc(p.id)}" type="button">Delete</button></div>`
            : `<span class="muted text-sm">read-only</span>`}
        </td>
      </tr>
    `).join("");

    $$("[data-toggle-plugin]").forEach((cb) => {
      cb.addEventListener("change", async () => {
        try {
          await api(`/admin/plugins/${cb.dataset.togglePlugin}`, { method: "PATCH", body: JSON.stringify({ enabled: cb.checked }) });
          toast(`Plugin ${cb.checked ? "enabled" : "disabled"}`);
          loadPlugins();
        } catch (e) { toast(e.message, "err"); }
      });
    });
    $$("[data-edit-plugin]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const p = state.pluginsDb.find((x) => x.id === btn.dataset.editPlugin);
        if (p) openPluginModal(p);
      });
    });
    $$("[data-del-plugin]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        if (!confirm("Delete this plugin?")) return;
        try {
          await api(`/admin/plugins/${btn.dataset.delPlugin}`, { method: "DELETE" });
          toast("Plugin deleted");
          loadPlugins();
        } catch (e) { toast(e.message, "err"); }
      });
    });
  }

  function openPluginModal(existing = null) {
    const isEdit = Boolean(existing);
    const hooks = new Set(existing?.hooks || ["on_request"]);
    const allHooks = ["on_request", "on_response", "on_stream_event", "on_error"];
    const html = `
      <div class="form-row">
        <label class="field"><span>Plugin Name</span><input id="m-pl-name" type="text" value="${esc(existing?.name || "")}" placeholder="guardrail" ${isEdit ? "readonly" : ""} required /></label>
        <label class="field"><span>gRPC Endpoint</span><input id="m-pl-endpoint" type="text" value="${esc(existing?.endpoint || "http://127.0.0.1:50051")}" required /></label>
      </div>
      <div class="form-row">
        <label class="field"><span>Priority</span><input id="m-pl-priority" type="number" value="${existing?.priority ?? 10}" /></label>
        <label class="field"><span>Timeout (ms)</span><input id="m-pl-timeout" type="number" min="1" value="${existing?.timeout_ms ?? 3000}" /></label>
        <label class="field"><span>Failure Mode</span>
          <select id="m-pl-fm">
            <option value="fail_open" ${existing?.failure_mode !== "fail_closed" ? "selected" : ""}>fail_open</option>
            <option value="fail_closed" ${existing?.failure_mode === "fail_closed" ? "selected" : ""}>fail_closed</option>
          </select>
        </label>
      </div>
      <div class="field"><span>Subscribed Hooks</span>
        <div class="checkbox-grid">
          ${allHooks.map((h) => `<label class="check-pill"><input type="checkbox" class="m-pl-hook" value="${h}" ${hooks.has(h) ? "checked" : ""} />${h}</label>`).join("")}
        </div>
      </div>
      <label class="field"><span>Model Filter (comma-separated, * for all)</span><input id="m-pl-filter" type="text" value="${esc((existing?.model_filter || []).join(", "))}" placeholder="*" /></label>
      <label class="field"><span>Plugin Config (JSON)</span><textarea id="m-pl-config" class="mono" rows="5">${esc(JSON.stringify(existing?.config || {}, null, 2))}</textarea></label>
      <label class="toggle"><input id="m-pl-enabled" type="checkbox" ${existing ? (existing.enabled ? "checked" : "") : "checked"} /><span>Enabled</span></label>
    `;
    openModal(isEdit ? "Edit Plugin" : "Register Proto Plugin", html, async () => {
      const configObj = JSON.parse($("#m-pl-config").value.trim() || "{}");
      const selectedHooks = $$(".m-pl-hook").filter((c) => c.checked).map((c) => c.value);
      if (selectedHooks.length === 0) throw new Error("Select at least one hook");
      const body = {
        name: $("#m-pl-name").value.trim(),
        endpoint: $("#m-pl-endpoint").value.trim(),
        priority: Number($("#m-pl-priority").value) || 0,
        timeout_ms: Number($("#m-pl-timeout").value) || 3000,
        failure_mode: $("#m-pl-fm").value,
        hooks: selectedHooks,
        model_filter: $("#m-pl-filter").value.split(",").map((s) => s.trim()).filter(Boolean),
        config: configObj,
        enabled: $("#m-pl-enabled").checked,
      };
      if (isEdit) {
        await api(`/admin/plugins/${existing.id}`, { method: "PATCH", body: JSON.stringify(body) });
        toast("Plugin updated & hot-reloaded");
      } else {
        await api("/admin/plugins", { method: "POST", body: JSON.stringify(body) });
        toast("Plugin registered & hot-reloaded");
      }
      await loadPlugins();
    });
  }

  /* 5) ROUTES & MODELS */
  async function loadRoutesAndModels() {
    const [routes, models, providers] = await Promise.all([
      api("/admin/routes"),
      api("/admin/models"),
      api("/admin/providers"),
    ]);
    state.routes = routes || [];
    state.models = models || [];
    state.providers = providers || [];

    const rBody = $("#routes-body");
    if (state.routes.length === 0) {
      rBody.innerHTML = `<tr><td colspan="6" class="muted">No routes configured.</td></tr>`;
    } else {
      rBody.innerHTML = state.routes.map((r) => {
        const chain = [
          `<span class="badge badge-primary mono">${esc(r.provider)}:${esc(r.native_model)}</span>`,
          ...(r.fallback || []).map((f) => `<span class="badge mono">${esc(f.provider)}:${esc(f.native_model)}</span>`),
        ].join(`<span class="muted">→</span>`);
        return `
          <tr>
            <td class="mono"><strong>${esc(r.alias)}</strong></td>
            <td class="mono text-sm muted">${r.tenant_id ? esc(r.tenant_id) : "global"}</td>
            <td><div class="chain">${chain}</div></td>
            <td class="mono">${r.priority}</td>
            <td><span class="badge ${r.enabled ? "badge-ok" : "badge-err"}">${r.enabled ? "on" : "off"}</span></td>
            <td><button class="btn btn-danger btn-sm" data-del-route="${esc(r.alias)}" data-tenant="${esc(r.tenant_id || "")}" type="button">Delete</button></td>
          </tr>
        `;
      }).join("");
    }

    const mBody = $("#models-body");
    if (state.models.length === 0) {
      mBody.innerHTML = `<tr><td colspan="7" class="muted">No models in catalog.</td></tr>`;
    } else {
      mBody.innerHTML = state.models.map((m) => `
        <tr>
          <td class="mono">${esc(m.provider)}</td>
          <td class="mono"><strong>${esc(m.native_model)}</strong></td>
          <td>${esc(m.display_name)}</td>
          <td class="mono text-sm muted">${m.context_window ?? "—"} / ${m.max_output ?? "—"}</td>
          <td class="mono text-sm">${m.price_in ?? "—"} / ${m.price_out ?? "—"}</td>
          <td><span class="badge ${m.enabled ? "badge-ok" : "badge-err"}">${m.enabled ? "enabled" : "disabled"}</span></td>
          <td><button class="btn btn-danger btn-sm" data-del-model-p="${esc(m.provider)}" data-del-model-n="${esc(m.native_model)}" type="button">Delete</button></td>
        </tr>
      `).join("");
    }

    $$("[data-del-route]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        if (!confirm(`Delete route '${btn.dataset.delRoute}'?`)) return;
        const q = btn.dataset.tenant ? `?tenant_id=${encodeURIComponent(btn.dataset.tenant)}` : "";
        await api(`/admin/routes/${encodeURIComponent(btn.dataset.delRoute)}${q}`, { method: "DELETE" });
        toast("Route deleted");
        loadRoutesAndModels();
      });
    });
    $$("[data-del-model-p]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        if (!confirm(`Delete model '${btn.dataset.delModelN}'?`)) return;
        await api(`/admin/models/${encodeURIComponent(btn.dataset.delModelP)}/${encodeURIComponent(btn.dataset.delModelN)}`, { method: "DELETE" });
        toast("Model deleted");
        loadRoutesAndModels();
      });
    });
  }

  function providerOptions() {
    const names = new Set(["openai", "anthropic", "openrouter", "deepseek"]);
    for (const p of state.providers) names.add(p.name);
    return Array.from(names).map((n) => `<option value="${esc(n)}">${esc(n)}</option>`).join("");
  }

  function openRouteModal() {
    const html = `
      <div class="form-row">
        <label class="field"><span>Alias</span><input id="m-rt-alias" type="text" placeholder="qwen4-35b-a3b" required /></label>
        <label class="field"><span>Tenant UUID (optional)</span><input id="m-rt-tenant" type="text" placeholder="global default" /></label>
      </div>
      <div class="form-row">
        <label class="field"><span>Primary Provider</span><select id="m-rt-provider">${providerOptions()}</select></label>
        <label class="field"><span>Primary Native Model</span><input id="m-rt-model" type="text" placeholder="qwen4-35b-a3b" required /></label>
      </div>
      <label class="field">
        <span>Fallbacks (JSON array, optional)</span>
        <textarea id="m-rt-fb" class="mono" rows="3" placeholder='[{"provider":"anthropic","native_model":"claude-sonnet-4-6"}]'>[]</textarea>
      </label>
      <div class="form-row">
        <label class="field"><span>Priority</span><input id="m-rt-prio" type="number" value="0" /></label>
        <label class="toggle" style="margin-top:20px"><input id="m-rt-en" type="checkbox" checked /><span>Enabled</span></label>
      </div>
    `;
    openModal("Upsert Route", html, async () => {
      const fb = JSON.parse($("#m-rt-fb").value.trim() || "[]");
      await api("/admin/routes", {
        method: "POST",
        body: JSON.stringify({
          alias: $("#m-rt-alias").value.trim(),
          tenant_id: $("#m-rt-tenant").value.trim() || null,
          provider: $("#m-rt-provider").value,
          native_model: $("#m-rt-model").value.trim(),
          fallback: fb,
          priority: Number($("#m-rt-prio").value) || 0,
          enabled: $("#m-rt-en").checked,
        }),
      });
      toast("Route saved");
      await loadRoutesAndModels();
    });
  }

  function openModelModal() {
    const html = `
      <div class="form-row">
        <label class="field"><span>Protocol / Provider</span><select id="m-md-provider">${providerOptions()}</select></label>
        <label class="field"><span>Native Model</span><input id="m-md-native" type="text" placeholder="gpt-4o" required /></label>
      </div>
      <label class="field"><span>Display Name</span><input id="m-md-display" type="text" placeholder="GPT-4o" required /></label>
      <div class="form-row">
        <label class="field"><span>Price In ($/1M)</span><input id="m-md-pin" type="number" step="0.01" /></label>
        <label class="field"><span>Price Out ($/1M)</span><input id="m-md-pout" type="number" step="0.01" /></label>
        <label class="field"><span>Cache Read ($/1M)</span><input id="m-md-pcache" type="number" step="0.01" /></label>
      </div>
      <label class="toggle"><input id="m-md-en" type="checkbox" checked /><span>Enabled</span></label>
    `;
    openModal("Upsert Model", html, async () => {
      const optNum = (id) => ($(id).value === "" ? null : Number($(id).value));
      await api("/admin/models", {
        method: "POST",
        body: JSON.stringify({
          provider: $("#m-md-provider").value,
          native_model: $("#m-md-native").value.trim(),
          display_name: $("#m-md-display").value.trim(),
          price_in: optNum("#m-md-pin"),
          price_out: optNum("#m-md-pout"),
          price_cache_read: optNum("#m-md-pcache"),
          enabled: $("#m-md-en").checked,
        }),
      });
      toast("Model saved");
      await loadRoutesAndModels();
    });
  }

  /* 6) VIRTUAL KEYS */
  async function loadVirtualKeys() {
    const keys = await api("/admin/keys");
    state.vkeys = keys || [];
    const body = $("#vkeys-body");
    if (state.vkeys.length === 0) {
      body.innerHTML = `<tr><td colspan="6" class="muted">No virtual keys minted yet. Click <strong>+ Mint Virtual Key</strong> to create a client API key.</td></tr>`;
      return;
    }
    const sessionVKeys = getSessionVKeys();
    const revealed = new Set();

    body.innerHTML = state.vkeys.map((k) => {
      const revoked = Boolean(k.revoked_at);
      const expired = k.expires_at && new Date(k.expires_at) <= new Date();
      const statusCls = revoked || expired ? "badge-err" : "badge-ok";
      const statusLabel = revoked ? "revoked" : expired ? "expired" : "active";
      const sessionSecret = !revoked ? sessionVKeys[k.id] : null;
      const lims = [
        k.rpm != null ? `rpm:${k.rpm}` : null,
        k.tpm != null ? `tpm:${k.tpm}` : null,
        k.budget_daily_tokens != null ? `budget:${k.budget_daily_tokens}` : null,
        k.max_concurrency != null ? `conc:${k.max_concurrency}` : null,
      ].filter(Boolean).join(" · ") || "unlimited";

      const keyLine = sessionSecret
        ? `
          <div class="key-chip-row">
            <code class="key-chip" data-vk-display="${esc(k.id)}">${esc(maskSecretPreview(sessionSecret))}</code>
            <span class="badge badge-ok" title="Minted in this browser tab; cleared when the tab closes">session secret</span>
          </div>
          <div class="key-chip-row">
            <button class="btn btn-ghost btn-sm" data-toggle-vk="${esc(k.id)}" type="button">Show</button>
            <button class="btn btn-secondary btn-sm" data-copy-vk="${esc(k.id)}" type="button">Copy Key</button>
            <button class="btn btn-primary btn-sm" data-use-vk="${esc(k.id)}" type="button">Use in Playground</button>
          </div>
        `
        : `
          <div class="key-chip-row">
            <code class="key-chip">${esc(k.key_prefix)}••••••••</code>
            <span class="badge" title="Only the 8-char prefix and SHA-256 hash are stored in DB. Mint a new key if you do not have the secret.">hash-only</span>
          </div>
        `;

      const modelsHtml = Array.isArray(k.model_allowlist) && k.model_allowlist.length > 0
        ? k.model_allowlist.map((m) => `<span class="badge">${esc(m)}</span>`).join(" ")
        : `<span class="text-sm muted">Models: all</span>`;

      return `
        <tr>
          <td>
            <div class="key-cell">
              ${keyLine}
              <div class="key-chip-row">
                <span class="text-sm muted">Key ID:</span>
                <button type="button" class="uuid-chip mono" data-copy-text="${esc(k.id)}" title="${esc(k.id)} (click to copy)">${esc(shortUuid(k.id))}</button>
              </div>
            </div>
          </td>
          <td>
            <button type="button" class="uuid-chip mono" data-copy-text="${esc(k.tenant_id)}" title="${esc(k.tenant_id)} (click to copy)">${esc(shortUuid(k.tenant_id))}</button>
          </td>
          <td>
            <div class="key-chip-row">${(k.scopes || []).map((s) => `<span class="badge badge-primary">${esc(s)}</span>`).join(" ") || `<span class="muted text-sm">—</span>`}</div>
            <div class="vk-models-line">${modelsHtml}</div>
          </td>
          <td class="mono text-sm">${esc(lims)}</td>
          <td>
            <span class="badge ${statusCls}">${statusLabel}</span>
            <div class="text-sm muted" style="margin-top:4px">${esc(fmtTime(k.created_at))}</div>
          </td>
          <td>
            <div class="btn-row">
              <button class="btn btn-ghost btn-sm" data-edit-vk="${esc(k.id)}" type="button">Edit</button>
              ${revoked ? "" : `<button class="btn btn-danger btn-sm" data-revoke-vk="${esc(k.id)}" type="button">Revoke</button>`}
            </div>
          </td>
        </tr>
      `;
    }).join("");

    $$("[data-copy-text]").forEach((btn) => {
      btn.addEventListener("click", () => copyText(btn.dataset.copyText, "UUID copied to clipboard"));
    });
    $$("[data-toggle-vk]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const id = btn.dataset.toggleVk;
        const secret = getSessionVKeys()[id];
        if (!secret) return;
        const display = $(`[data-vk-display="${CSS.escape(id)}"]`);
        if (!display) return;
        if (revealed.has(id)) {
          revealed.delete(id);
          display.textContent = maskSecretPreview(secret);
          btn.textContent = "Show";
        } else {
          revealed.add(id);
          display.textContent = secret;
          btn.textContent = "Hide";
        }
      });
    });
    $$("[data-copy-vk]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const secret = getSessionVKeys()[btn.dataset.copyVk];
        if (secret) copyText(secret, "Virtual key copied to clipboard");
      });
    });
    $$("[data-use-vk]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const secret = getSessionVKeys()[btn.dataset.useVk];
        if (!secret) return;
        $("#pg-key").value = secret;
        sessionStorage.setItem(SESSION_DATA_KEY, secret);
        setView("playground");
        toast("Virtual key loaded in Playground");
      });
    });
    $$("[data-edit-vk]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const k = state.vkeys.find((x) => x.id === btn.dataset.editVk);
        if (k) openEditVirtualKeyModal(k);
      });
    });
    $$("[data-revoke-vk]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        if (!confirm("Revoke this virtual key?")) return;
        const id = btn.dataset.revokeVk;
        await api(`/admin/keys/${encodeURIComponent(id)}`, { method: "DELETE" });
        removeSessionVKey(id);
        renderPlaygroundSessionKeys();
        toast("Virtual key revoked");
        loadVirtualKeys();
      });
    });
  }

  function openEditVirtualKeyModal(k) {
    const isRevoked = Boolean(k.revoked_at);
    const html = `
      <div class="field">
        <span class="field-label">Key</span>
        <code class="key-chip">${esc(k.key_prefix)}••••••••</code>
        <span class="field-hint">Key ID: ${esc(k.id)}</span>
      </div>
      <label class="field"><span>Scopes (comma-separated)</span><input id="m-vk-scopes" type="text" value="${esc((k.scopes || []).join(", "))}" /></label>
      <label class="field"><span>Model Allowlist (comma-separated, leave unchanged to keep current)</span><input id="m-vk-allow" type="text" value="${esc((k.model_allowlist || []).join(", "))}" placeholder="e.g. qwen4-35b-a3b, gpt-4o" /></label>
      <div class="form-row">
        <label class="field"><span>RPM</span><input id="m-vk-rpm" type="number" min="1" value="${k.rpm ?? ""}" /></label>
        <label class="field"><span>TPM</span><input id="m-vk-tpm" type="number" min="1" value="${k.tpm ?? ""}" /></label>
        <label class="field"><span>Daily Token Budget</span><input id="m-vk-budget" type="number" min="1" value="${k.budget_daily_tokens ?? ""}" /></label>
        <label class="field"><span>Max Concurrency</span><input id="m-vk-conc" type="number" min="1" value="${k.max_concurrency ?? ""}" /></label>
      </div>
      <span class="field-hint">Note: leaving a numeric limit blank preserves its existing value on the server.</span>
      ${isRevoked ? `<label class="toggle"><input id="m-vk-restore" type="checkbox" /><span>Restore (un-revoke) this key</span></label>` : ""}
    `;
    openModal("Edit Virtual Key Limits", html, async () => {
      const payload = {};
      const scopes = $("#m-vk-scopes").value.split(",").map((s) => s.trim()).filter(Boolean);
      if (scopes.length > 0) payload.scopes = scopes;
      const allowRaw = $("#m-vk-allow").value.split(",").map((s) => s.trim()).filter(Boolean);
      if (allowRaw.length > 0) payload.model_allowlist = allowRaw;
      const setInt = (id, field) => {
        const val = $(id).value.trim();
        if (val !== "") payload[field] = Number(val);
      };
      setInt("#m-vk-rpm", "rpm");
      setInt("#m-vk-tpm", "tpm");
      setInt("#m-vk-budget", "budget_daily_tokens");
      setInt("#m-vk-conc", "max_concurrency");
      if (isRevoked && $("#m-vk-restore")?.checked) {
        payload.revoked = false;
      }
      await api(`/admin/keys/${encodeURIComponent(k.id)}`, {
        method: "PATCH",
        body: JSON.stringify(payload),
      });
      toast("Virtual key updated");
      await loadVirtualKeys();
    }, "Save Changes");
  }

  function openVirtualKeyModal() {
    const randTenant = crypto.randomUUID ? crypto.randomUUID() : "00000000-0000-0000-0000-000000000000";
    const html = `
      <label class="field"><span>Tenant UUID</span><input id="m-vk-tenant" type="text" value="${randTenant}" required /></label>
      <label class="field"><span>Scopes (comma-separated)</span><input id="m-vk-scopes" type="text" value="data" /></label>
      <label class="field"><span>Model Allowlist (comma-separated, blank = all)</span><input id="m-vk-allow" type="text" placeholder="qwen4-35b-a3b, gpt-4o" /></label>
      <div class="form-row">
        <label class="field"><span>RPM</span><input id="m-vk-rpm" type="number" min="1" /></label>
        <label class="field"><span>TPM</span><input id="m-vk-tpm" type="number" min="1" /></label>
        <label class="field"><span>Daily Token Budget</span><input id="m-vk-budget" type="number" min="1" /></label>
        <label class="field"><span>Max Concurrency</span><input id="m-vk-conc" type="number" min="1" /></label>
      </div>
    `;
    openModal("Mint Virtual Key", html, async () => {
      const optInt = (id) => ($(id).value === "" ? null : Number($(id).value));
      const allowRaw = $("#m-vk-allow").value.split(",").map((s) => s.trim()).filter(Boolean);
      const res = await api("/admin/keys", {
        method: "POST",
        body: JSON.stringify({
          tenant_id: $("#m-vk-tenant").value.trim(),
          scopes: $("#m-vk-scopes").value.split(",").map((s) => s.trim()).filter(Boolean),
          model_allowlist: allowRaw.length ? allowRaw : null,
          rpm: optInt("#m-vk-rpm"),
          tpm: optInt("#m-vk-tpm"),
          budget_daily_tokens: optInt("#m-vk-budget"),
          max_concurrency: optInt("#m-vk-conc"),
        }),
      });
      saveSessionVKey(res.id, res.key);
      $("#minted-key-value").textContent = res.key;
      $("#minted-key-banner").classList.remove("hidden");
      renderPlaygroundSessionKeys();
      toast("Virtual key minted");
      await loadVirtualKeys();
    }, "Mint Key");
  }

  /* 7) LOGS, USAGE & CACHE */
  async function loadLogsAndUsage() {
    const group = $("#usage-group-select").value;
    const keyFilter = $("#logs-key-filter").value.trim();
    const limit = $("#logs-limit-select").value;
    const uq = group ? `?group_by=${encodeURIComponent(group)}` : "";
    const lq = `?limit=${encodeURIComponent(limit)}${keyFilter ? `&key_id=${encodeURIComponent(keyFilter)}` : ""}`;
    const [usage, logs, mCfg, mSummary] = await Promise.all([
      api(`/admin/usage${uq}`),
      api(`/admin/logs${lq}`),
      api("/admin/metrics/config"),
      api("/admin/metrics/summary"),
    ]);

    if (mCfg) {
      $("#mc-enabled").checked = Boolean(mCfg.enabled);
      $("#mc-token-rate").checked = Boolean(mCfg.token_rate_enabled);
      $("#mc-model-usage").checked = Boolean(mCfg.model_usage_enabled);
      $("#mc-key-label").checked = Boolean(mCfg.include_key_label);
      $("#mc-prefix").value = mCfg.prefix || "unillm";
      $("#mc-window").value = mCfg.rate_window_secs ?? 60;
      $("#mc-buckets").value = (mCfg.tps_buckets || []).join(", ");
    }

    const mBody = $("#metrics-summary-body");
    const mRows = mSummary?.models || [];
    if (mRows.length === 0) {
      mBody.innerHTML = `<tr><td colspan="6" class="muted">No live metrics recorded yet.</td></tr>`;
    } else {
      const fmtF = (v, digits = 2) => (v == null || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(digits));
      mBody.innerHTML = mRows.map((m) => `
        <tr>
          <td class="mono">${esc(m.provider)} / ${esc(m.model)}</td>
          <td class="mono">${fmtNum(m.calls)} <span class="muted text-sm">(${fmtNum(m.stream_calls)} stream)</span></td>
          <td class="mono text-sm">${fmtNum(m.input_tokens)} / ${fmtNum(m.output_tokens)} / <strong>${fmtNum(m.total_tokens)}</strong></td>
          <td class="mono text-sm">${fmtF(m.total_tokens_per_second)} tok/s · ${fmtF(m.total_tokens_per_minute, 1)} TPM</td>
          <td class="mono text-sm">${fmtF(m.last_output_tps, 1)} / ${fmtF(m.avg_output_tps, 1)}</td>
          <td class="mono text-sm">${m.avg_ttft_ms != null ? `${fmtF(m.avg_ttft_ms, 0)}ms` : "—"}</td>
        </tr>
      `).join("");
    }

    const uBody = $("#usage-body");
    if (!usage || usage.length === 0) {
      uBody.innerHTML = `<tr><td colspan="7" class="muted">No usage recorded yet.</td></tr>`;
    } else {
      uBody.innerHTML = usage.map((b) => `
        <tr>
          <td class="mono">${esc(b.key || "total")}</td>
          <td class="mono">${fmtNum(b.requests)}</td>
          <td class="mono">${fmtNum(b.input_tokens)}</td>
          <td class="mono">${fmtNum(b.output_tokens)}</td>
          <td class="mono">${fmtNum(b.cache_read)}</td>
          <td class="mono">${fmtNum(b.cache_creation)}</td>
          <td class="mono">${fmtCost(b.cost_usd)}</td>
        </tr>
      `).join("");
    }

    const lBody = $("#logs-body");
    if (!logs || logs.length === 0) {
      lBody.innerHTML = `<tr><td colspan="7" class="muted">No matching request logs.</td></tr>`;
    } else {
      lBody.innerHTML = logs.map((l) => `
        <tr>
          <td class="text-sm muted">${esc(fmtTime(l.created_at))}</td>
          <td class="mono text-sm muted">${esc((l.request_id || "").slice(0, 14))}</td>
          <td class="mono">${esc(l.provider)} / ${esc(l.model)}</td>
          <td class="text-sm muted">${esc(l.inbound_format)} → ${esc(l.outbound_format)}</td>
          <td><span class="badge ${l.status < 400 ? "badge-ok" : "badge-err"}">${esc(l.status)}</span></td>
          <td>${l.cached ? `<span class="badge badge-info">HIT</span>` : `<span class="muted text-sm">—</span>`}</td>
          <td class="mono text-sm">${l.latency_ms != null ? `${l.latency_ms}ms` : "—"}</td>
        </tr>
      `).join("");
    }
  }

  function bindEvents() {
    $$(".nav-item").forEach((b) => b.addEventListener("click", () => setView(b.dataset.view)));
    $$("[data-goto]").forEach((b) => b.addEventListener("click", () => setView(b.dataset.goto)));
    $("#refresh-btn").addEventListener("click", refreshActiveView);
    $("#theme-btn").addEventListener("click", toggleTheme);
    $("#token-btn").addEventListener("click", () => openAuthOverlay());
    $("#menu-btn").addEventListener("click", () => {
      $("#sidebar").classList.add("open");
      $("#sidebar-backdrop").classList.remove("hidden");
    });
    $("#sidebar-close").addEventListener("click", () => {
      $("#sidebar").classList.remove("open");
      $("#sidebar-backdrop").classList.add("hidden");
    });
    $("#sidebar-backdrop").addEventListener("click", () => {
      $("#sidebar").classList.remove("open");
      $("#sidebar-backdrop").classList.add("hidden");
    });

    $("#auth-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const tok = $("#auth-token-input").value.trim();
      state.adminToken = tok;
      try {
        await api("/admin/models");
        sessionStorage.setItem(SESSION_ADMIN_KEY, tok);
        closeAuthOverlay();
        toast("Connected to unillm-proxy");
        refreshActiveView();
      } catch (err) {
        state.adminToken = "";
        sessionStorage.removeItem(SESSION_ADMIN_KEY);
        $("#auth-error").textContent = `Authentication failed: ${err.message}`;
        $("#auth-error").classList.remove("hidden");
      }
    });
    $("#auth-skip-btn").addEventListener("click", () => { closeAuthOverlay(); setView("playground"); });

    $$("#overview-group-tabs button").forEach((b) => {
      b.addEventListener("click", () => {
        state.overviewGroup = b.dataset.group;
        $$("#overview-group-tabs button").forEach((x) => x.classList.toggle("active", x === b));
        loadOverview().catch((e) => toast(e.message, "err"));
      });
    });

    $$("#pg-resp-tabs button").forEach((b) => {
      b.addEventListener("click", () => {
        $$("#pg-resp-tabs button").forEach((x) => x.classList.toggle("active", x === b));
        const isWire = b.dataset.tab === "wire";
        $("#pg-output-pane").classList.toggle("hidden", isWire);
        $("#pg-wire-pane").classList.toggle("hidden", !isWire);
      });
    });
    $("#pg-send-btn").addEventListener("click", sendPlayground);
    $("#pg-stop-btn").addEventListener("click", () => state.streamAbort?.abort());
    $("#pg-clear-btn").addEventListener("click", () => {
      $("#pg-output").textContent = "";
      $("#pg-wire").textContent = "";
      $("#pg-reasoning").textContent = "";
      $("#pg-reasoning-wrap").classList.add("hidden");
      $("#pg-meta").innerHTML = "";
    });

    $("#add-provider-btn").addEventListener("click", () => openProviderModal(null));
    $("#add-plugin-btn").addEventListener("click", () => openPluginModal(null));
    $("#add-route-btn").addEventListener("click", openRouteModal);
    $("#add-model-btn").addEventListener("click", openModelModal);
    $("#add-vkey-btn").addEventListener("click", openVirtualKeyModal);

    $$("#routes-subtabs button").forEach((b) => {
      b.addEventListener("click", () => {
        state.routesSubtab = b.dataset.subtab;
        $$("#routes-subtabs button").forEach((x) => x.classList.toggle("active", x === b));
        const isModels = b.dataset.subtab === "models";
        $("#routes-pane").classList.toggle("hidden", isModels);
        $("#models-pane").classList.toggle("hidden", !isModels);
        $("#add-route-btn").classList.toggle("hidden", isModels);
        $("#add-model-btn").classList.toggle("hidden", !isModels);
      });
    });

    $("#pg-key-toggle").addEventListener("click", () => {
      const input = $("#pg-key");
      const show = input.type === "password";
      input.type = show ? "text" : "password";
      $("#pg-key-toggle").textContent = show ? "Hide" : "Show";
    });
    $("#pg-key").addEventListener("input", () => renderPlaygroundSessionKeys());
    $("#pg-quick-mint").addEventListener("click", async () => {
      const randTenant = crypto.randomUUID ? crypto.randomUUID() : "00000000-0000-0000-0000-000000000000";
      try {
        const res = await api("/admin/keys", {
          method: "POST",
          body: JSON.stringify({ tenant_id: randTenant, scopes: ["data"] }),
        });
        saveSessionVKey(res.id, res.key);
        $("#pg-key").value = res.key;
        sessionStorage.setItem(SESSION_DATA_KEY, res.key);
        renderPlaygroundSessionKeys();
        toast("Minted & selected new virtual key");
      } catch (e) {
        toast(e.message, "err");
      }
    });

    $("#copy-minted-btn").addEventListener("click", () => {
      copyText($("#minted-key-value").textContent, "Secret copied to clipboard");
    });
    $("#use-in-pg-btn").addEventListener("click", () => {
      const secret = $("#minted-key-value").textContent;
      $("#pg-key").value = secret;
      sessionStorage.setItem(SESSION_DATA_KEY, secret);
      setView("playground");
    });
    $("#dismiss-minted-btn").addEventListener("click", () => $("#minted-key-banner").classList.add("hidden"));

    $("#usage-group-select").addEventListener("change", () => loadLogsAndUsage().catch((e) => toast(e.message, "err")));
    $("#logs-filter-btn").addEventListener("click", () => loadLogsAndUsage().catch((e) => toast(e.message, "err")));
    $("#mc-save-btn").addEventListener("click", async () => {
      const buckets = $("#mc-buckets").value
        .split(",")
        .map((s) => Number(s.trim()))
        .filter((n) => Number.isFinite(n) && n > 0);
      try {
        await api("/admin/metrics/config", {
          method: "PATCH",
          body: JSON.stringify({
            enabled: $("#mc-enabled").checked,
            token_rate_enabled: $("#mc-token-rate").checked,
            model_usage_enabled: $("#mc-model-usage").checked,
            include_key_label: $("#mc-key-label").checked,
            prefix: $("#mc-prefix").value.trim() || "unillm",
            rate_window_secs: Number($("#mc-window").value) || 60,
            tps_buckets: buckets.length ? buckets : undefined,
          }),
        });
        toast("Metrics configuration saved");
        await loadLogsAndUsage();
      } catch (e) {
        toast(e.message, "err");
      }
    });
    $("#cache-flush-btn").addEventListener("click", async () => {
      const body = {};
      const scope = $("#cache-scope").value.trim();
      const key_hash = $("#cache-hash").value.trim();
      if (scope) body.scope = scope;
      if (key_hash) body.key_hash = key_hash;
      try {
        const res = await api("/admin/cache/invalidate", { method: "POST", body: JSON.stringify(body) });
        toast(`Cache invalidated (${res.invalidated} removed)`);
      } catch (e) { toast(e.message, "err"); }
    });

    $("#modal-close").addEventListener("click", closeModal);
    $("#modal-cancel").addEventListener("click", closeModal);
    $("#modal-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.modalSubmit) return;
      const err = $("#modal-error");
      err.classList.add("hidden");
      try {
        await state.modalSubmit();
        closeModal();
      } catch (ex) {
        err.textContent = ex.message;
        err.classList.remove("hidden");
      }
    });
  }

  initTheme();
  bindEvents();
  updateTokenButton();
  refreshStatus();
  if (!state.adminToken) openAuthOverlay();
  else refreshActiveView();
})();
