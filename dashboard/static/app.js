/* Load Balancer Control Room - frontend */
(() => {
  "use strict";

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
  const nf = new Intl.NumberFormat("en-US");

  const state = {
    token: sessionStorage.getItem("lb_dash_token") || "",
    config: null,
    health: null,
    tls: null,
    stats: null,
    prev: null,
    history: [],
    refreshMs: 1000,
    timer: null,
    auxTimer: null,
    tab: "overview",
    jobSource: null,
    jobId: null,
    logSource: null,
    reports: [],
    currentReport: null,
    reportRaw: false,
    response: null,
    responseTab: "body",
    pgHistory: [],
    lastStatus: null,
    offlineOnce: false,
  };

  const TAB_META = {
    overview: ["نمای کلی", "وضعیت لحظه‌ای لود بالانسر، بک‌اندها و کش"],
    tests: ["تست و سنجش", "اجرای pytest، بررسی استک و بنچمارک با لاگ زنده"],
    playground: ["ارسال درخواست", "درخواست HTTP به Load Balancer بدون ترمینال"],
    reports: ["گزارش‌ها", "گزارش‌ها، شواهد و راهنماهای پروژه"],
    stack: ["سرویس‌ها", "کنترل Docker Compose و لاگ زنده"],
    settings: ["تنظیمات", "آدرس‌ها، محیط اجرا و امنیت داشبورد"],
  };

  /* ------------------------------------------------------------------ */
  /* utilities                                                          */
  /* ------------------------------------------------------------------ */

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));

  const num = (v, digits = 0) => {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
    return nf.format(Number(v));
  };

  const pct = (v) => (v === null || v === undefined ? "—" : `${Number(v).toFixed(1)}%`);

  const shortNum = (v) => {
    const n = Number(v);
    if (!Number.isFinite(n)) return "—";
    if (n >= 1e6) return (n / 1e6).toFixed(1) + "M";
    if (n >= 1e3) return (n / 1e3).toFixed(1) + "k";
    return nf.format(n);
  };

  const humanTime = (seconds) => {
    const s = Math.max(0, Math.round(Number(seconds) || 0));
    if (s < 60) return `${s} ثانیه`;
    if (s < 3600) return `${Math.floor(s / 60)} دقیقه`;
    if (s < 86400) return `${Math.floor(s / 3600)} ساعت`;
    return `${Math.floor(s / 86400)} روز`;
  };

  const clock = (ts) => {
    if (!ts) return "—";
    const d = new Date(ts * 1000);
    return d.toLocaleTimeString("fa-IR", { hour12: false });
  };

  const nowClock = () => new Date().toLocaleTimeString("fa-IR", { hour12: false });

  const tokenQuery = () => (state.token ? `?token=${encodeURIComponent(state.token)}` : "");
  const withToken = (url) => state.token
    ? url + (url.includes("?") ? "&" : "?") + "token=" + encodeURIComponent(state.token)
    : url;

  function toast(message, kind = "") {
    const el = document.createElement("div");
    el.className = "toast " + kind;
    el.textContent = message;
    $("#toastWrap").appendChild(el);
    setTimeout(() => { el.style.opacity = "0"; el.style.transition = ".3s"; }, 3600);
    setTimeout(() => el.remove(), 4000);
  }

  async function api(path, opts = {}) {
    const headers = Object.assign({}, opts.headers || {});
    if (state.token) headers["X-Dashboard-Token"] = state.token;
    if (opts.body !== undefined && !headers["Content-Type"]) {
      headers["Content-Type"] = "application/json";
    }
    let res;
    try {
      res = await fetch(path, Object.assign({}, opts, { headers }));
    } catch (err) {
      throw new Error("اتصال به سرور داشبورد برقرار نشد");
    }
    const text = await res.text();
    let data;
    try { data = text ? JSON.parse(text) : {}; }
    catch { data = { ok: false, error: text || `HTTP ${res.status}` }; }
    if (res.status === 401) {
      showTokenModal();
      throw new Error("auth");
    }
    if (!res.ok && data.ok !== false) {
      data = Object.assign({ ok: false, error: `HTTP ${res.status}` }, data);
    }
    return data;
  }

  /* ------------------------------------------------------------------ */
  /* tabs                                                               */
  /* ------------------------------------------------------------------ */

  function switchTab(name) {
    if (!TAB_META[name]) return;
    state.tab = name;
    $$("#mainNav .nav-item").forEach((b) => b.classList.toggle("active", b.dataset.tab === name));
    $$(".tab").forEach((s) => s.classList.toggle("active", s.id === `tab-${name}`));
    $("#pageTitle").textContent = TAB_META[name][0];
    $("#pageSubtitle").textContent = TAB_META[name][1];
    if (name === "tests") { refreshPreflight(); loadJobs(); }
    if (name === "reports") loadReports();
    if (name === "stack") loadStack();
    if (name === "settings") fillSettings();
    if (name === "overview") { refreshStats(); refreshAux(); }
    window.scrollTo({ top: 0, behavior: "smooth" });
  }

  /* ------------------------------------------------------------------ */
  /* stats                                                              */
  /* ------------------------------------------------------------------ */

  function setOnline(online, label) {
    const pill = $("#livePill");
    pill.classList.toggle("online", online);
    pill.classList.toggle("offline", !online);
    pill.querySelector("span:last-child").textContent = label;
    const dot = $("#sideDot");
    dot.classList.toggle("on", online);
    dot.classList.toggle("off", !online);
    $("#sideStatus").textContent = label;
  }

  async function refreshStats() {
    let payload;
    try {
      payload = await api("/api/stats");
    } catch (err) {
      if (err.message !== "auth") setOnline(false, "داشبورد قطع است");
      return;
    }
    if (!payload.ok || !payload.stats) {
      setOnline(false, "LB آفلاین");
      $("#heroCard").classList.add("offline");
      $("#heroTitle").textContent = "اتصال به Load Balancer برقرار نشد";
      $("#heroMeta") && ($("#heroMeta").textContent = "");
      $("#heroUptime").textContent = "uptime —";
      $("#heroRps").textContent = "0";
      if (payload.error && state.lastStatus !== "offline") {
        toast("LB در دسترس نیست: " + payload.error, "bad");
      }
      state.lastStatus = "offline";
      renderOffline();
      pushHistory({ rps: 0, hit: 0, err: 0, offline: true });
      drawChart();
      return;
    }

    setOnline(true, "آنلاین");
    $("#heroCard").classList.remove("offline");
    state.lastStatus = "online";
    const s = payload.stats;
    const prev = state.prev;
    const now = Date.now();
    let rps = 0;
    let errDelta = 0;
    if (prev && prev.at && s.requests_served >= prev.served) {
      const dt = Math.max(0.2, (now - prev.at) / 1000);
      rps = Math.max(0, (s.requests_served - prev.served) / dt);
      errDelta = Math.max(0, (s.upstream_errors || 0) - (prev.errors || 0));
    }
    state.prev = { at: now, served: s.requests_served || 0, errors: s.upstream_errors || 0 };
    state.stats = s;

    const workers = s.per_worker || [];
    const firstWorker = workers[0] || {};
    const algorithm = s.algorithm || firstWorker.algorithm || "—";
    const uptime = firstWorker.uptime_seconds || s.uptime_seconds || 0;
    const cache = s.cache || {};
    const backends = s.backends || [];
    const healthy = backends.filter((b) => b.available).length;

    $("#heroTitle").textContent = "Load Balancer آنلاین است";
    $("#heroUptime").textContent = "uptime " + humanTime(uptime);
    $("#heroAlgorithm").textContent = "algorithm " + algorithm;
    $("#heroWorkers").textContent = "workers " + (s.workers_live ?? workers.length ?? "—");
    $("#heroTls").textContent = "TLS " + (state.tls && state.tls.ok ? "فعال" : "—");
    $("#heroRps").textContent = num(rps, rps < 10 ? 1 : 0);
    $("#heroServed").textContent = shortNum(s.requests_served);

    $("#kpiRps").textContent = num(rps, rps < 10 ? 1 : 0);
    $("#kpiRpsFoot").textContent = `Δ ${num(s.requests_served - (prev ? prev.served : s.requests_served))} درخواست`;
    $("#kpiHit").textContent = pct(cache.hit_ratio_pct);
    $("#kpiHitFoot").textContent = `${num(cache.hits)} hit / ${num(cache.misses)} miss`;
    $("#kpiErrors").textContent = num(s.upstream_errors);
    $("#kpiErrorsFoot").textContent = errDelta ? `+${num(errDelta)} در این بازه` : "۵xx / timeout";
    $("#kpiThrottled").textContent = num(s.throttled);
    $("#kpiThrottledFoot").textContent = `invalidations ${num(s.invalidations)}`;
    $("#kpiHealthy").textContent = `${num(healthy)} / ${num(backends.length)}`;
    $("#kpiHealthyFoot").textContent = healthy === backends.length ? "همه در چرخه" : "بک‌اند خارج از چرخه";
    $("#kpiWorkers").textContent = num(s.workers_live ?? workers.length);
    $("#kpiWorkersFoot").textContent = "فرایند مستقل با event loop";

    $("#cacheBadge").textContent = cache.enabled ? "فعال" : "خاموش";
    $("#cacheBadge").className = "badge " + (cache.enabled ? "ok" : "warn");
    $("#cacheHits").textContent = num(cache.hits);
    $("#cacheMisses").textContent = num(cache.misses);
    $("#cacheCoalesced").textContent = num(cache.coalesced);
    $("#cacheErrors").textContent = num(cache.redis_errors);
    $("#poolCreated").textContent = num(s.connection_pool?.created);
    $("#poolReused").textContent = num(s.connection_pool?.reused);
    $("#backendsBadge").textContent = `${healthy}/${backends.length} سالم`;
    $("#workersBadge").textContent = `${workers.length} worker`;
    $("#sideLbUrl").textContent = state.config?.lb_url || payload.url || "—";
    $("#sideProject").textContent = state.config?.compose_project ? "project: " + state.config.compose_project : "";

    renderBackends(backends);
    renderWorkers(workers);
    pushHistory({ rps, hit: Number(cache.hit_ratio_pct) || 0, err: errDelta });
    drawChart();
  }

  function renderOffline() {
    $("#kpiRps").textContent = "—";
    $("#kpiHit").textContent = "—";
    $("#kpiErrors").textContent = "—";
    $("#kpiThrottled").textContent = "—";
    $("#kpiHealthy").textContent = "—";
    $("#kpiWorkers").textContent = "—";
    $("#backendsBadge").textContent = "—";
    $("#workersBadge").textContent = "—";
    $("#cacheBadge").textContent = "—";
    $("#cacheBadge").className = "badge";
    $("#cacheHits").textContent = "—";
    $("#cacheMisses").textContent = "—";
    $("#cacheCoalesced").textContent = "—";
    $("#cacheErrors").textContent = "—";
    $("#poolCreated").textContent = "—";
    $("#poolReused").textContent = "—";
    $("#backendsTable tbody").innerHTML = '<tr><td colspan="7" class="empty">LB آفلاین است — stack را بالا بیاور</td></tr>';
    $("#workersTable tbody").innerHTML = '<tr><td colspan="6" class="empty">داده‌ای نیست</td></tr>';
  }

  function renderBackends(backends) {
    const body = $("#backendsTable tbody");
    if (!backends.length) {
      body.innerHTML = '<tr><td colspan="7" class="empty">بک‌اندی گزارش نشده</td></tr>';
      return;
    }
    const total = backends.reduce((sum, b) => sum + (b.requests || 0), 0) || 1;
    body.innerHTML = backends.map((b) => {
      const share = Math.round((b.requests || 0) / total * 100);
      const circuit = b.circuit?.state || "—";
      const cls = b.available ? "up" : (b.healthy ? "warn" : "down");
      const label = b.available ? "در چرخه" : (b.healthy ? "circuit باز" : "ناسالم");
      return `<tr>
        <td class="ltr mono">${esc(b.address)}</td>
        <td><span class="state ${cls}">${label}</span></td>
        <td><span class="bar"><i style="width:${share}%"></i></span><span class="muted">${share}%</span></td>
        <td>${num(b.requests)}</td>
        <td>${num(b.latency_ms, 1)} <span class="muted">ms</span></td>
        <td>${num(b.active_conns)}</td>
        <td><span class="badge ${circuit === "CLOSED" ? "ok" : circuit === "OPEN" ? "bad" : "warn"}">${esc(circuit)}</span></td>
      </tr>`;
    }).join("");
  }

  function renderWorkers(workers) {
    const body = $("#workersTable tbody");
    if (!workers.length) {
      body.innerHTML = '<tr><td colspan="6" class="empty">workerی گزارش نشده</td></tr>';
      return;
    }
    body.innerHTML = workers.map((w) => `<tr>
      <td class="ltr mono">${num(w.pid)}</td>
      <td>${num(w.requests_served)}</td>
      <td>${num(w.upstream_errors)}</td>
      <td>${num(w.throttled)}</td>
      <td>${pct(w.cache?.hit_ratio_pct)}</td>
      <td>${num((w.backends || []).length)}</td>
    </tr>`).join("");
  }

  function pushHistory(point) {
    const t = Date.now();
    state.history.push({ t, ...point });
    if (state.history.length > 120) state.history.shift();
  }

  function drawChart() {
    const canvas = $("#trafficChart");
    if (!canvas) return;
    const dpr = window.devicePixelRatio || 1;
    const width = canvas.clientWidth || 800;
    const height = 220;
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const pad = { top: 12, right: 14, bottom: 24, left: 42 };
    const w = width - pad.left - pad.right;
    const h = height - pad.top - pad.bottom;
    const data = state.history;
    const maxRps = Math.max(10, ...data.map((d) => d.rps || 0));
    const maxErr = Math.max(1, ...data.map((d) => d.err || 0));

    ctx.strokeStyle = "rgba(34,50,77,.65)";
    ctx.fillStyle = "#6d83a1";
    ctx.font = "10px monospace";
    ctx.lineWidth = 1;
    for (let i = 0; i <= 4; i++) {
      const y = pad.top + (h * i) / 4;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + w, y);
      ctx.stroke();
      ctx.fillText(String(Math.round(maxRps * (4 - i) / 4)), 4, y + 3);
    }

    if (data.length < 2) {
      ctx.fillStyle = "#6d83a1";
      ctx.font = "12px Tahoma";
      ctx.textAlign = "center";
      ctx.fillText("در انتظار داده‌های کافی…", width / 2, height / 2);
      ctx.textAlign = "start";
      return;
    }

    const xAt = (i) => pad.left + (w * i) / Math.max(1, data.length - 1);
    const yRps = (v) => pad.top + h - (Math.max(0, v) / maxRps) * h;
    const yHit = (v) => pad.top + h - (Math.max(0, Math.min(100, v)) / 100) * h;

    // error bars
    const barW = Math.max(1, w / data.length * 0.55);
    ctx.fillStyle = "rgba(248,113,113,.35)";
    data.forEach((d, i) => {
      if (!d.err) return;
      const bh = Math.max(2, (d.err / maxErr) * h * 0.35);
      ctx.fillRect(xAt(i) - barW / 2, pad.top + h - bh, barW, bh);
    });

    // rps area
    const grad = ctx.createLinearGradient(0, pad.top, 0, pad.top + h);
    grad.addColorStop(0, "rgba(45,212,191,.28)");
    grad.addColorStop(1, "rgba(45,212,191,0)");
    ctx.beginPath();
    data.forEach((d, i) => {
      const x = xAt(i), y = yRps(d.rps || 0);
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    });
    ctx.lineTo(xAt(data.length - 1), pad.top + h);
    ctx.lineTo(xAt(0), pad.top + h);
    ctx.closePath();
    ctx.fillStyle = grad;
    ctx.fill();

    // rps line
    ctx.beginPath();
    data.forEach((d, i) => {
      const x = xAt(i), y = yRps(d.rps || 0);
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = "#2dd4bf";
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.stroke();

    // hit ratio line
    ctx.beginPath();
    data.forEach((d, i) => {
      const x = xAt(i), y = yHit(d.hit || 0);
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = "rgba(251,191,36,.8)";
    ctx.lineWidth = 1.5;
    ctx.stroke();

    // last rps dot
    const lastX = xAt(data.length - 1);
    const lastY = yRps(data[data.length - 1].rps || 0);
    ctx.beginPath();
    ctx.arc(lastX, lastY, 3, 0, Math.PI * 2);
    ctx.fillStyle = "#2dd4bf";
    ctx.fill();

    ctx.fillStyle = "#6d83a1";
    ctx.font = "10px monospace";
    ctx.fillText("now", pad.left + w - 16, height - 6);
  }

  /* ------------------------------------------------------------------ */
  /* aux: stack, db, tls                                                */
  /* ------------------------------------------------------------------ */

  async function refreshAux() {
    await Promise.allSettled([loadTls(), loadDb(), loadRedis(), loadStackMini()]);
    if (state.tab === "stack") loadStack();
    if (state.tab === "tests") loadJobs();
  }

  async function loadTls() {
    try {
      const r = await api("/api/tls");
      state.tls = r;
      const cert = r.cert && typeof r.cert === "object" ? r.cert : {};
      const label = !r.ok ? "یافت نشد"
        : cert.expired ? `منقضی (${Math.abs(cert.days_left || 0)} روز)`
          : `فعال (${cert.days_left} روز)`;
      $("#heroTls").textContent = "TLS " + label;
    } catch { /* ignore */ }
  }

  async function loadRedis() {
    try {
      const r = await api("/api/redis");
      const badge = $("#cacheBadge");
      if (badge && !r.ok) badge.title = "Redis موقت تست در دسترس نیست";
    } catch { /* ignore */ }
  }

  async function loadDb() {
    try {
      const r = await api("/api/db");
      const ok = r.ok && (r.primary_users !== null || r.replica_users !== null);
      $("#dbBadge").textContent = ok ? "متصل" : "—";
      $("#dbBadge").className = "badge " + (ok ? "ok" : "");
      $("#dbPrimary").textContent = r.primary_users === null || r.primary_users === undefined ? "—" : num(r.primary_users);
      $("#dbReplica").textContent = r.replica_users === null || r.replica_users === undefined ? "—" : num(r.replica_users);
      if (r.replication && r.replication.length) {
        const row = r.replication[0];
        $("#dbRepl").textContent = `${row.state} / ${row.sync_state}`;
        $("#dbLag").textContent = row.lag_bytes === null || row.lag_bytes === undefined
          ? "—" : `${num(row.lag_bytes)} B`;
      } else {
        $("#dbRepl").textContent = "—";
        $("#dbLag").textContent = "—";
      }
    } catch { /* ignore */ }
  }

  async function loadStackMini() {
    try {
      const r = await api("/api/stack");
      const el = $("#stackMini");
      if (!r.ok || !r.containers || !r.containers.length) {
        el.innerHTML = '<span class="muted">استک بالا نیست یا Docker در دسترس نیست.</span>';
        return;
      }
      el.innerHTML = r.containers.slice(0, 6).map((c) => {
        const cls = c.state === "running" ? "up" : (c.state === "restarting" ? "warn" : "down");
        const health = c.health ? ` · ${c.health}` : "";
        return `<div class="stack-mini-row">
          <span class="name">${esc(c.service || c.name)}</span>
          <span class="state ${cls}">${esc(c.state || "—")}${esc(health)}</span>
        </div>`;
      }).join("");
    } catch { /* ignore */ }
  }

  /* ------------------------------------------------------------------ */
  /* preflight                                                          */
  /* ------------------------------------------------------------------ */

  async function refreshPreflight() {
    const grid = $("#preflightGrid");
    if (!grid) return;
    grid.innerHTML = '<div class="empty">در حال بررسی…</div>';
    try {
      const r = await api("/api/preflight");
      grid.innerHTML = r.checks.map((c) => `<div class="check-item">
        <div class="top">
          <strong>${esc(c.label)}</strong>
          <span class="check-dot ${c.ok ? "ok" : ""}"></span>
        </div>
        <div class="detail">${esc(c.detail || "")}</div>
      </div>`).join("");
    } catch {
      grid.innerHTML = '<div class="empty">بررسی ممکن نشد</div>';
    }
  }

  /* ------------------------------------------------------------------ */
  /* jobs                                                               */
  /* ------------------------------------------------------------------ */

  async function loadJobs() {
    try {
      const r = await api("/api/jobs");
      renderJobHistory(r.jobs || []);
    } catch { /* ignore */ }
  }

  function jobStatusBadge(job) {
    const map = {
      queued: ["در صف", ""],
      running: ["در حال اجرا", "warn"],
      succeeded: ["موفق", "ok"],
      failed: ["ناموفق", "bad"],
      cancelled: ["لغو شد", "warn"],
    };
    const [label, cls] = map[job.status] || [job.status, ""];
    return `<span class="badge ${cls}">${label}</span>`;
  }

  function renderJobHistory(jobs) {
    const body = $("#jobHistoryTable tbody");
    $("#jobHistoryBadge").textContent = `${jobs.length} اجرا`;
    if (!jobs.length) {
      body.innerHTML = '<tr><td colspan="5" class="empty">هنوز کاری اجرا نشده</td></tr>';
      return;
    }
    body.innerHTML = jobs.slice(0, 12).map((j) => `<tr>
      <td class="mono">${clock(j.created)}</td>
      <td>${esc(j.label)}</td>
      <td>${jobStatusBadge(j)}</td>
      <td class="muted">${esc(j.summary || "—")}</td>
      <td><button class="btn ghost small" data-view-job="${j.id}">لاگ</button></td>
    </tr>`).join("");
    $$("[data-view-job]", body).forEach((b) => {
      b.addEventListener("click", () => openJob(b.dataset.viewJob));
    });
  }

  async function runJob(kind, params = {}, confirmText = "") {
    if (confirmText && !window.confirm(confirmText)) return;
    try {
      const r = await api("/api/jobs", {
        method: "POST",
        body: JSON.stringify({ kind, params }),
      });
      if (!r.ok) { toast(r.error || "اجرا نشد", "bad"); return; }
      toast("اجرا شروع شد: " + r.job.label, "ok");
      openJob(r.job.id);
      loadJobs();
    } catch (e) {
      if (e.message !== "auth") toast("خطا در شروع اجرا", "bad");
    }
  }

  function openJob(jobId) {
    state.jobId = jobId;
    const drawer = $("#jobDrawer");
    const con = $("#drawerConsole");
    drawer.classList.add("open");
    drawer.setAttribute("aria-hidden", "false");
    con.textContent = "";
    $("#drawerTitle").textContent = "در حال بارگذاری…";
    $("#drawerStatus").textContent = "…";
    $("#drawerStatus").className = "badge";
    $("#drawerCancel").disabled = false;
    if (state.jobSource) { state.jobSource.close(); state.jobSource = null; }
    let buffer = [];
    let autoScroll = true;
    con.addEventListener("scroll", () => {
      autoScroll = con.scrollTop + con.clientHeight >= con.scrollHeight - 30;
    }, { passive: true });

    const append = (line) => {
      buffer.push(line);
      if (buffer.length > 5000) buffer = buffer.slice(-4000);
      con.textContent = buffer.join("\n");
      if (autoScroll) con.scrollTop = con.scrollHeight;
    };

    const startStream = (after) => {
      const qs = `?after=${after}${state.token ? "&token=" + encodeURIComponent(state.token) : ""}`;
      const source = new EventSource(`/api/jobs/${jobId}/stream${qs}`);
      state.jobSource = source;
      source.onmessage = (ev) => {
        let msg;
        try { msg = JSON.parse(ev.data); } catch { return; }
        if (msg.type === "line") append(msg.line);
        if (msg.type === "status") {
          $("#drawerStatus").textContent = msg.status;
          $("#drawerStatus").className = "badge " + (msg.status === "succeeded" ? "ok" : msg.status === "failed" ? "bad" : "warn");
        }
        if (msg.type === "meta") {
          $("#drawerTitle").textContent = msg.label || "اجرای فرمان";
        }
      };
      source.addEventListener("done", (ev) => {
        let msg = {};
        try { msg = JSON.parse(ev.data); } catch { /* ignore */ }
        const status = msg.status || "finished";
        $("#drawerStatus").textContent = status;
        $("#drawerStatus").className = "badge " + (status === "succeeded" ? "ok" : status === "failed" ? "bad" : "warn");
        $("#drawerCancel").disabled = true;
        source.close();
        state.jobSource = null;
        loadJobs();
        refreshStats();
        refreshAux();
      });
      source.onerror = () => {
        source.close();
        state.jobSource = null;
        $("#drawerCancel").disabled = true;
        loadJobs();
      };
    };

    // Prefill from the current buffer and only stream lines that arrive after it.
    api(`/api/jobs/${jobId}`).then((r) => {
      if (r.ok && r.job) {
        $("#drawerTitle").textContent = r.job.label;
        $("#drawerStatus").textContent = r.job.status;
        $("#drawerStatus").className = "badge " + (r.job.status === "succeeded" ? "ok" : r.job.status === "failed" ? "bad" : "warn");
        buffer = Array.isArray(r.job.lines) ? r.job.lines.slice() : [];
        con.textContent = buffer.join("\n");
        con.scrollTop = con.scrollHeight;
        startStream(Number(r.job.lines_count) || buffer.length);
      } else {
        startStream(0);
      }
    }).catch(() => startStream(0));
  }

  function closeJobDrawer() {
    $("#jobDrawer").classList.remove("open");
    $("#jobDrawer").setAttribute("aria-hidden", "true");
    if (state.jobSource) { state.jobSource.close(); state.jobSource = null; }
  }

  /* ------------------------------------------------------------------ */
  /* stack                                                              */
  /* ------------------------------------------------------------------ */

  async function loadStack() {
    try {
      const r = await api("/api/stack");
      $("#stackProject").textContent = r.project || state.config?.compose_project || "—";
      const containers = r.containers || [];
      const grid = $("#containerGrid");
      const body = $("#containersTable tbody");
      if (!r.ok) {
        grid.innerHTML = `<div class="empty">Docker در دسترس نیست: ${esc(r.error || "")}</div>`;
        body.innerHTML = '<tr><td colspan="6" class="empty">—</td></tr>';
        return;
      }
      if (!containers.length) {
        grid.innerHTML = '<div class="empty">هیچ کانتینری برای این پروژه اجرا نمی‌شود. «بالا آوردن» را بزن.</div>';
        body.innerHTML = '<tr><td colspan="6" class="empty">—</td></tr>';
        return;
      }
      grid.innerHTML = containers.map((c) => {
        const cls = c.state === "running" ? "up" : (c.state === "restarting" ? "warn" : "down");
        return `<div class="container-card">
          <div class="name">${esc(c.service || c.name)}</div>
          <div class="svc">${esc(c.name)}</div>
          <div class="status"><span class="state ${cls}">${esc(c.state || "—")}</span>${c.health ? `<span class="badge">${esc(c.health)}</span>` : ""}</div>
        </div>`;
      }).join("");
      body.innerHTML = containers.map((c) => {
        const cls = c.state === "running" ? "up" : (c.state === "restarting" ? "warn" : "down");
        return `<tr>
          <td class="ltr mono">${esc(c.name)}</td>
          <td class="ltr mono">${esc(c.service)}</td>
          <td><span class="state ${cls}">${esc(c.state || "—")}</span></td>
          <td>${c.health ? `<span class="badge ${c.health === "healthy" ? "ok" : "warn"}">${esc(c.health)}</span>` : "—"}</td>
          <td class="ltr mono">${esc(c.ports || "—")}</td>
          <td><button class="btn ghost small" data-stack="restart_service" data-service="${esc(c.service)}">ری‌استارت</button></td>
        </tr>`;
      }).join("");
      $$("[data-stack='restart_service']", body).forEach((b) => {
        b.addEventListener("click", () => runStackAction("restart_service", b.dataset.service));
      });
      loadStackMini();
    } catch { /* ignore */ }
  }

  async function runStackAction(action, service = "") {
    if (action === "down" && !window.confirm("کل استک پایین بیاید؟ حجم‌های دیتابیس حذف نمی‌شوند.")) return;
    const label = action === "restart_service" ? `ری‌استارت ${service}` : action;
    try {
      const r = await api(`/api/stack/${action}`, {
        method: "POST",
        body: JSON.stringify({ service }),
      });
      if (!r.ok) { toast(r.error || "اجرا نشد", "bad"); return; }
      toast("در حال اجرا: " + label, "ok");
      openJob(r.job.id);
      setTimeout(loadStack, 1200);
    } catch (e) {
      if (e.message !== "auth") toast("خطا در اجرای دستور", "bad");
    }
  }

  async function connectLogs() {
    disconnectLogs();
    const service = $("#logService").value;
    const con = $("#logConsole");
    con.textContent = "اتصال به لاگ " + service + " …";
    $("#logConnect").disabled = true;
    $("#logDisconnect").disabled = false;
    const source = new EventSource(`/api/logs/stream?service=${encodeURIComponent(service)}&tail=200${state.token ? "&token=" + encodeURIComponent(state.token) : ""}`);
    state.logSource = source;
    let buffer = [];
    let autoScroll = true;
    con.addEventListener("scroll", () => {
      autoScroll = con.scrollTop + con.clientHeight >= con.scrollHeight - 30;
    }, { passive: true });
    source.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      if (msg.type === "line") {
        buffer.push(msg.line);
        if (buffer.length > 4000) buffer = buffer.slice(-3000);
        con.textContent = buffer.join("\n");
        if (autoScroll) con.scrollTop = con.scrollHeight;
      }
    };
    source.addEventListener("done", () => {
      disconnectLogs();
      toast("جریان لاگ تمام شد", "");
    });
    source.onerror = () => {
      disconnectLogs();
    };
  }

  function disconnectLogs() {
    if (state.logSource) { state.logSource.close(); state.logSource = null; }
    $("#logConnect").disabled = false;
    $("#logDisconnect").disabled = true;
  }

  /* ------------------------------------------------------------------ */
  /* playground                                                         */
  /* ------------------------------------------------------------------ */

  const PRESETS = {
    echo: { method: "GET", path: "/api/echo", headers: "", body: "" },
    whoami: { method: "GET", path: "/api/whoami", headers: "Authorization: Bearer alice", body: "" },
    users: { method: "GET", path: "/api/users", headers: "", body: "" },
    create: { method: "POST", path: "/api/users", headers: "Content-Type: application/json", body: '{"name":"demo"}' },
    slow: { method: "GET", path: "/api/slow?ms=200", headers: "", body: "" },
    report: { method: "GET", path: "/api/reports/summary", headers: "Authorization: Bearer reader", body: "" },
    meta: { method: "GET", path: "/api/meta", headers: "", body: "" },
    stats: { method: "GET", path: "/_lb/stats", headers: "", body: "" },
  };

  function parseHeaders(text) {
    const out = {};
    const trimmed = (text || "").trim();
    if (!trimmed) return out;
    if (trimmed.startsWith("{")) {
      try {
        const obj = JSON.parse(trimmed);
        Object.entries(obj).forEach(([k, v]) => { out[k] = String(v); });
        return out;
      } catch { /* fall through */ }
    }
    trimmed.split(/\r?\n/).forEach((line) => {
      const idx = line.indexOf(":");
      if (idx > 0) out[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
    });
    return out;
  }

  async function sendPlayground() {
    const method = $("#pgMethod").value;
    const path = $("#pgPath").value.trim() || "/";
    const headers = parseHeaders($("#pgHeaders").value);
    const body = $("#pgBody").value;
    const btn = $("#pgSend");
    btn.disabled = true;
    btn.textContent = "در حال ارسال…";
    try {
      const r = await api("/api/request", {
        method: "POST",
        body: JSON.stringify({ method, path, headers, body }),
      });
      state.response = r;
      state.responseTab = "body";
      $$(".rtab").forEach((b) => b.classList.toggle("active", b.dataset.rtab === "body"));
      renderResponse();
      addPgHistory({ method, path, status: r.status, elapsed: r.elapsed_ms, ok: r.ok });
    } catch (e) {
      if (e.message !== "auth") toast("ارسال درخواست ممکن نشد", "bad");
    } finally {
      btn.disabled = false;
      btn.textContent = "ارسال درخواست";
    }
  }

  function renderResponse() {
    const r = state.response;
    if (!r) return;
    const meta = $("#pgMeta");
    if (r.ok) {
      const statusCls = r.status >= 500 ? "bad" : r.status >= 400 ? "warn" : "ok";
      meta.innerHTML = `<span class="badge ${statusCls}">${r.status} ${esc(r.reason || "")}</span>
        <span class="muted">${num(r.elapsed_ms, 1)} ms · ${num(r.size)} B</span>`;
    } else {
      meta.innerHTML = `<span class="badge bad">خطا</span><span class="muted">${esc(r.error || "")}</span>`;
    }
    const body = $("#pgResponse");
    if (!r.ok) {
      body.textContent = r.error || "خطا";
      return;
    }
    if (state.responseTab === "headers") {
      body.textContent = (r.headers || []).map(([k, v]) => `${k}: ${v}`).join("\n");
    } else if (state.responseTab === "raw") {
      body.textContent = r.body || "";
    } else {
      if (r.json !== null && r.json !== undefined) body.textContent = JSON.stringify(r.json, null, 2);
      else body.textContent = r.body || "(empty)";
    }
  }

  function addPgHistory(item) {
    state.pgHistory.unshift({ ...item, at: Date.now() });
    state.pgHistory = state.pgHistory.slice(0, 12);
    try { localStorage.setItem("lb_pg_history", JSON.stringify(state.pgHistory)); } catch { /* ignore */ }
    renderPgHistory();
  }

  function renderPgHistory() {
    const body = $("#pgHistoryTable tbody");
    if (!state.pgHistory.length) {
      body.innerHTML = '<tr><td colspan="6" class="empty">—</td></tr>';
      return;
    }
    body.innerHTML = state.pgHistory.map((h, idx) => {
      const cls = h.status >= 500 ? "bad" : h.status >= 400 ? "warn" : "ok";
      return `<tr>
        <td class="mono">${clock(h.at / 1000)}</td>
        <td class="mono">${esc(h.method)}</td>
        <td class="mono">${esc(h.path)}</td>
        <td>${h.status ? `<span class="badge ${cls}">${h.status}</span>` : '<span class="badge bad">—</span>'}</td>
        <td>${h.elapsed !== undefined ? num(h.elapsed, 1) + " ms" : "—"}</td>
        <td><button class="btn ghost small" data-pg-reuse="${idx}">استفاده</button></td>
      </tr>`;
    }).join("");
    $$("[data-pg-reuse]", body).forEach((b) => {
      b.addEventListener("click", () => {
        const h = state.pgHistory[Number(b.dataset.pgReuse)];
        if (!h) return;
        $("#pgMethod").value = h.method;
        $("#pgPath").value = h.path;
        $("#pgHeaders").value = "";
        $("#pgBody").value = "";
      });
    });
  }

  /* ------------------------------------------------------------------ */
  /* settings                                                           */
  /* ------------------------------------------------------------------ */

  function fillSettings() {
    if (!state.config) return;
    const form = $("#settingsForm");
    const c = state.config;
    form.lb_url.value = c.lb_url || "";
    form.lb_insecure.checked = !!c.lb_insecure;
    form.compose_project.value = c.compose_project || "";
    form.test_redis_url.value = c.test_redis_url || "";
    form.venv_python.value = c.venv_python || "";
    form.refresh_ms.value = c.refresh_ms || 1000;
    form.auth_token.value = state.token || "";
    $("#stackProject").textContent = c.compose_project || "—";
    $("#pgTarget").textContent = c.lb_url || "—";
    $("#sideLbUrl").textContent = c.lb_url || "—";
    $("#sideProject").textContent = "project: " + (c.compose_project || "—");
    const proj = $(".proj");
    if (proj) proj.textContent = c.compose_project || "lb_review";
  }

  async function saveSettings(ev) {
    ev.preventDefault();
    const form = $("#settingsForm");
    const payload = {
      lb_url: form.lb_url.value.trim(),
      lb_insecure: form.lb_insecure.checked,
      compose_project: form.compose_project.value.trim(),
      test_redis_url: form.test_redis_url.value.trim(),
      venv_python: form.venv_python.value.trim(),
      refresh_ms: Number(form.refresh_ms.value) || 1000,
      auth_token: form.auth_token.value,
    };
    try {
      const r = await api("/api/config", { method: "POST", body: JSON.stringify(payload) });
      if (!r.ok) { toast(r.error || "ذخیره نشد", "bad"); return; }
      state.config = r.config;
      state.refreshMs = Number(r.config.refresh_ms) || 1000;
      if (payload.auth_token) {
        state.token = payload.auth_token;
        sessionStorage.setItem("lb_dash_token", state.token);
      } else {
        state.token = "";
        sessionStorage.removeItem("lb_dash_token");
      }
      fillSettings();
      $("#refreshLabel").textContent = Math.round(state.refreshMs / 1000);
      toast("تنظیمات ذخیره شد", "ok");
      refreshStats();
    } catch (e) {
      if (e.message !== "auth") toast("ذخیره نشد", "bad");
    }
  }

  /* ------------------------------------------------------------------ */
  /* reports                                                            */
  /* ------------------------------------------------------------------ */

  const GROUP_LABEL = {
    private: "اسناد اصلی",
    reports: "گزارش‌ها و ارائه",
    verification: "شواهد و لاگ‌ها",
    clean: "مخزن کد",
    dashboard: "داشبورد",
  };

  async function loadReports() {
    if (state.reports.length) { renderReportList(); return; }
    const el = $("#reportsList");
    el.innerHTML = '<span class="muted">در حال خواندن…</span>';
    try {
      const r = await api("/api/reports");
      state.reports = r.reports || [];
      $("#reportsCount").textContent = `${state.reports.length} سند`;
      renderReportList();
    } catch {
      el.innerHTML = '<span class="muted">خواندن فهرست ممکن نشد</span>';
    }
  }

  function renderReportList() {
    const q = ($("#reportsSearch").value || "").trim().toLowerCase();
    const list = $("#reportsList");
    const filtered = state.reports.filter((r) =>
      !q || (r.title + " " + r.path + " " + r.name).toLowerCase().includes(q));
    if (!filtered.length) {
      list.innerHTML = '<span class="muted">موردی پیدا نشد.</span>';
      return;
    }
    let html = "";
    let lastGroup = "";
    filtered.forEach((r) => {
      if (r.group !== lastGroup) {
        html += `<div class="report-group">${esc(GROUP_LABEL[r.group] || r.group)}</div>`;
        lastGroup = r.group;
      }
      const active = state.currentReport &&
        state.currentReport.source === r.source && state.currentReport.path === r.path;
      html += `<button class="report-item ${active ? "active" : ""}" data-source="${esc(r.source)}" data-path="${esc(r.path)}">
        <strong>${esc(r.title)}</strong>
        <span>${esc(r.path)} · ${esc(r.kind)}</span>
      </button>`;
    });
    list.innerHTML = html;
    $$(".report-item", list).forEach((b) => {
      b.addEventListener("click", () => openReport(b.dataset.source, b.dataset.path));
    });
  }

  async function openReport(source, path) {
    const meta = state.reports.find((r) => r.source === source && r.path === path);
    if (!meta) return;
    state.currentReport = meta;
    state.reportRaw = false;
    $("#reportRawBtn").textContent = "متن خام";
    renderReportList();
    $("#reportTitle").textContent = meta.title;
    $("#reportPath").textContent = `${source}:${path}`;
    $("#reportRawBtn").disabled = meta.kind !== "md";
    const fileUrl = withToken(`/api/reports/file?source=${encodeURIComponent(source)}&path=${encodeURIComponent(path)}`);
    $("#reportFileBtn").href = fileUrl;
    const content = $("#reportContent");
    content.innerHTML = '<div class="empty">در حال خواندن…</div>';

    if (meta.kind === "pdf") {
      content.innerHTML = `<iframe src="${esc(fileUrl)}" style="width:100%;height:70vh;border:1px solid var(--border);border-radius:10px"></iframe>`;
      return;
    }
    if (meta.kind !== "md") {
      content.innerHTML = `<div class="empty">این فایل (${esc(meta.kind)}) در مرورگر رندر نمی‌شود. از «فایل اصلی» بازش کن.</div>`;
      return;
    }
    try {
      const r = await api(`/api/reports/content?source=${encodeURIComponent(source)}&path=${encodeURIComponent(path)}`);
      if (!r.ok) { content.innerHTML = `<div class="empty">${esc(r.error || "خطا")}</div>`; return; }
      state.currentReport.content = r.content;
      renderReportContent();
      if (window.innerWidth < 1180) {
        setTimeout(() => {
          const view = $("#tab-reports .report-view");
          if (view) view.scrollIntoView({ behavior: "smooth", block: "start" });
        }, 80);
      }
    } catch {
      content.innerHTML = '<div class="empty">خواندن سند ممکن نشد</div>';
    }
  }

  function renderReportContent() {
    const content = $("#reportContent");
    const rep = state.currentReport;
    if (!rep || rep.content === undefined) return;
    if (state.reportRaw) {
      content.innerHTML = `<pre>${esc(rep.content)}</pre>`;
    } else {
      content.innerHTML = renderMarkdown(rep.content);
      $$("[data-doc]", content).forEach((a) => {
        a.addEventListener("click", (ev) => {
          ev.preventDefault();
          const file = a.dataset.doc.split("/").pop();
          const found = state.reports.find((r) => r.name === file);
          if (found) openReport(found.source, found.path);
          else toast("سند مرتبط پیدا نشد: " + file, "bad");
        });
      });
      $$("a[href^='http']", content).forEach((a) => {
        a.target = "_blank";
        a.rel = "noreferrer";
      });
    }
  }

  /* ------------------------------------------------------------------ */
  /* tiny markdown renderer                                             */
  /* ------------------------------------------------------------------ */

  function inlineMd(text) {
    let s = esc(text);
    s = s.replace(/`([^`]+)`/g, "<code>$1</code>");
    s = s.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    s = s.replace(/(^|[^*])\*([^*]+)\*/g, "$1<em>$2</em>");
    s = s.replace(/\[([^\]]+)\]\(([^)]+)\)/g, (m, label, href) => {
      const h = href.trim();
      if (/^https?:\/\//i.test(h) || /^mailto:/i.test(h) || h.startsWith("#")) {
        return `<a href="${esc(h)}" target="_blank" rel="noreferrer">${label}</a>`;
      }
      if (/\.md$/i.test(h)) {
        return `<a href="#" data-doc="${esc(h)}">${label}</a>`;
      }
      return label;
    });
    return s;
  }

  function splitRow(line) {
    let s = line.trim();
    if (s.startsWith("|")) s = s.slice(1);
    if (s.endsWith("|")) s = s.slice(0, -1);
    return s.split("|").map((c) => c.trim());
  }

  function isTableSep(line) {
    const s = (line || "").trim();
    return s.includes("|") && /^\|?[\s:|-]+\|?$/.test(s) && s.includes("-");
  }

  function renderMarkdown(src) {
    const lines = String(src || "").replace(/\r\n/g, "\n").split("\n");
    let out = [];
    let i = 0;
    let headingId = 0;

    while (i < lines.length) {
      let line = lines[i];

      if (/^\s*$/.test(line)) { i++; continue; }
      if (/^\s*<div\b/i.test(line) || /^\s*<\/div>/i.test(line)) { i++; continue; }
      if (/^\s*<!--/.test(line)) { i++; continue; }

      const fence = line.match(/^\s*```(.*)$/);
      if (fence) {
        const lang = fence[1].trim();
        const buf = [];
        i++;
        while (i < lines.length && !/^\s*```/.test(lines[i])) { buf.push(lines[i]); i++; }
        i++;
        out.push(`<pre><code class="language-${esc(lang)}">${esc(buf.join("\n"))}</code></pre>`);
        continue;
      }

      const h = line.match(/^(#{1,6})\s+(.*)$/);
      if (h) {
        const level = h[1].length;
        const text = h[2].replace(/\s+#+\s*$/, "");
        headingId++;
        out.push(`<h${level} id="md-h-${headingId}">${inlineMd(text)}</h${level}>`);
        i++;
        continue;
      }

      if (/^\s*(-{3,}|\*{3,}|_{3,})\s*$/.test(line)) {
        out.push("<hr>");
        i++;
        continue;
      }

      if (line.includes("|") && i + 1 < lines.length && isTableSep(lines[i + 1])) {
        const head = splitRow(line);
        i += 2;
        const rows = [];
        while (i < lines.length && lines[i].includes("|") && !isTableSep(lines[i])) {
          rows.push(splitRow(lines[i]));
          i++;
        }
        out.push("<table><thead><tr>" + head.map((c) => `<th>${inlineMd(c)}</th>`).join("") +
          "</tr></thead><tbody>" +
          rows.map((r) => "<tr>" + r.map((c) => `<td>${inlineMd(c)}</td>`).join("") + "</tr>").join("") +
          "</tbody></table>");
        continue;
      }

      if (/^\s*>\s?/.test(line)) {
        const buf = [];
        while (i < lines.length && /^\s*>\s?/.test(lines[i])) {
          buf.push(lines[i].replace(/^\s*>\s?/, ""));
          i++;
        }
        out.push(`<blockquote>${inlineMd(buf.join(" "))}</blockquote>`);
        continue;
      }

      if (/^\s*([-*+])\s+/.test(line) || /^\s*\d+\.\s+/.test(line)) {
        const ordered = /^\s*\d+\.\s+/.test(line);
        const items = [];
        while (i < lines.length &&
               (ordered ? /^\s*\d+\.\s+/.test(lines[i]) : /^\s*([-*+])\s+/.test(lines[i]))) {
          items.push(lines[i].replace(ordered ? /^\s*\d+\.\s+/ : /^\s*[-*+]\s+/, ""));
          i++;
        }
        const tag = ordered ? "ol" : "ul";
        out.push(`<${tag}>` + items.map((it) => `<li>${inlineMd(it)}</li>`).join("") + `</${tag}>`);
        continue;
      }

      const buf = [line];
      i++;
      while (i < lines.length) {
        const nxt = lines[i];
        if (/^\s*$/.test(nxt) || /^#{1,6}\s/.test(nxt) || /^\s*```/.test(nxt) ||
            /^\s*>\s?/.test(nxt) || /^\s*([-*+])\s+/.test(nxt) || /^\s*\d+\.\s+/.test(nxt) ||
            /^\s*(-{3,}|\*{3,}|_{3,})\s*$/.test(nxt) ||
            (nxt.includes("|") && i + 1 < lines.length && isTableSep(lines[i + 1]))) {
          break;
        }
        buf.push(nxt);
        i++;
      }
      out.push(`<p>${inlineMd(buf.join(" "))}</p>`);
    }
    return out.join("\n");
  }

  /* ------------------------------------------------------------------ */
  /* token modal                                                        */
  /* ------------------------------------------------------------------ */

  function showTokenModal() {
    $("#tokenModal").hidden = false;
    setTimeout(() => $("#tokenInput").focus(), 30);
  }

  function saveToken() {
    const value = $("#tokenInput").value.trim();
    if (!value) { toast("توکن را وارد کن", "bad"); return; }
    state.token = value;
    sessionStorage.setItem("lb_dash_token", value);
    $("#tokenModal").hidden = true;
    init();
  }

  /* ------------------------------------------------------------------ */
  /* init                                                               */
  /* ------------------------------------------------------------------ */

  async function init() {
    try {
      const h = await api("/api/health");
      state.health = h;
      state.config = h.config;
      state.refreshMs = Number(h.config.refresh_ms) || 1000;
      $("#infoVersion").textContent = h.version;
      $("#infoPython").textContent = h.python;
      $("#infoRoot").textContent = h.root;
      $("#infoPrivate").textContent = h.private_root;
      $("#infoPid").textContent = h.pid;
      $("#infoTime").textContent = h.time;
      $("#refreshLabel").textContent = Math.round(state.refreshMs / 1000);
      fillSettings();
      refreshStats();
      refreshAux();
      loadJobs();
    } catch (e) {
      if (e.message === "auth") {
        if (state.token) toast("توکن دسترسی نامعتبر است", "bad");
      } else {
        toast("سرور داشبورد پاسخ نداد", "bad");
        setOnline(false, "داشبورد قطع است");
      }
      return;
    }
    clearTimeout(state.timer);
    const loop = async () => {
      if (state.token || !state.health?.auth_required) await refreshStats();
      state.timer = setTimeout(loop, state.refreshMs);
    };
    state.timer = setTimeout(loop, state.refreshMs);
    clearInterval(state.auxTimer);
    state.auxTimer = setInterval(refreshAux, 10000);
  }

  function wire() {
    $$("#mainNav .nav-item").forEach((b) => {
      b.addEventListener("click", () => switchTab(b.dataset.tab));
    });
    $$("[data-goto]").forEach((a) => {
      a.addEventListener("click", (ev) => { ev.preventDefault(); switchTab(a.dataset.goto); });
    });
    $("#refreshBtn").addEventListener("click", () => { refreshStats(); refreshAux(); });
    $("#openSettingsBtn").addEventListener("click", () => switchTab("settings"));
    $("#preflightRefresh").addEventListener("click", refreshPreflight);
    $("#stackRefresh").addEventListener("click", loadStack);
    $(".proj") && ($(".proj").textContent = "lb_review");

    // jobs
    $$(".run-job").forEach((b) => {
      b.addEventListener("click", () => runJob(b.dataset.kind));
    });
    $$("[data-job]").forEach((b) => {
      b.addEventListener("click", () => runJob(b.dataset.job));
    });
    $("#drawerClose").addEventListener("click", closeJobDrawer);
    $("#drawerCancel").addEventListener("click", async () => {
      if (!state.jobId) return;
      try {
        await api(`/api/jobs/${state.jobId}/cancel`, { method: "POST", body: "{}" });
        toast("درخواست توقف ارسال شد", "");
      } catch { /* ignore */ }
    });

    // stack
    $$("[data-stack]").forEach((b) => {
      if (b.dataset.stack === "restart_service") return; // dynamic rows
      b.addEventListener("click", () => runStackAction(b.dataset.stack));
    });
    $("#logConnect").addEventListener("click", connectLogs);
    $("#logDisconnect").addEventListener("click", disconnectLogs);
    $("#logClear").addEventListener("click", () => { $("#logConsole").textContent = ""; });

    // setup extras
    $("#regenTlsBtn").addEventListener("click", () => {
      if (window.confirm("گواهی فعلی deploy/tls بازنویسی می‌شود. ادامه می‌دهی؟")) {
        runJob("gen_tls", { confirm: "REGENERATE" });
      }
    });
    $("#flushCacheBtn").addEventListener("click", () => {
      if (window.confirm("همهٔ کلیدهای Redis استک پاک شوند؟ (FLUSHDB)")) {
        runJob("cache_flush");
      }
    });

    // settings
    $("#settingsForm").addEventListener("submit", saveSettings);
    $("#settingsTest").addEventListener("click", async () => {
      const r = await api("/api/stats");
      if (r.ok) toast("اتصال به LB برقرار است", "ok");
      else toast("اتصال برقرار نشد: " + (r.error || "offline"), "bad");
    });

    // playground
    $("#pgSend").addEventListener("click", sendPlayground);
    $("#pgClear").addEventListener("click", () => {
      $("#pgHeaders").value = "";
      $("#pgBody").value = "";
      $("#pgResponse").textContent = "هنوز درخواستی ارسال نشده است.";
      $("#pgMeta").textContent = "—";
    });
    $$("#presetRow .chip").forEach((b) => {
      b.addEventListener("click", () => {
        const p = PRESETS[b.dataset.preset];
        if (!p) return;
        $("#pgMethod").value = p.method;
        $("#pgPath").value = p.path;
        $("#pgHeaders").value = p.headers;
        $("#pgBody").value = p.body;
      });
    });
    $$(".rtab").forEach((b) => {
      b.addEventListener("click", () => {
        state.responseTab = b.dataset.rtab;
        $$(".rtab").forEach((x) => x.classList.toggle("active", x === b));
        renderResponse();
      });
    });
    $("#pgClearHistory").addEventListener("click", () => {
      state.pgHistory = [];
      localStorage.removeItem("lb_pg_history");
      renderPgHistory();
    });

    // reports
    $("#reportsSearch").addEventListener("input", renderReportList);
    $("#reportRawBtn").addEventListener("click", () => {
      state.reportRaw = !state.reportRaw;
      $("#reportRawBtn").textContent = state.reportRaw ? "نمایش رندرشده" : "متن خام";
      renderReportContent();
    });

    // token modal
    $("#tokenSave").addEventListener("click", saveToken);
    $("#tokenInput").addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") saveToken();
    });

    // keyboard shortcuts
    document.addEventListener("keydown", (ev) => {
      if (ev.key === "Escape") {
        closeJobDrawer();
        $("#tokenModal").hidden = true;
      }
    });
  }

  function restorePlaygroundHistory() {
    try {
      const raw = localStorage.getItem("lb_pg_history");
      if (raw) state.pgHistory = JSON.parse(raw) || [];
    } catch { state.pgHistory = []; }
    renderPgHistory();
  }

  document.addEventListener("DOMContentLoaded", () => {
    restorePlaygroundHistory();
    wire();
    init();
  });
})();
