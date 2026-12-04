/* Virtual disk + incremental backup console. */
(() => {
  "use strict";

  const BLOCK_SIZE = 4096;
  const $ = (id) => document.getElementById(id);

  const ui = {
    blockId: $("block-id"),
    blockState: $("block-state"),
    blockRev: $("block-rev"),
    blockNonzero: $("block-nonzero"),
    blockUpdated: $("block-updated"),
    blockBody: $("block-body"),
    writeMode: $("write-mode"),
    preview: $("block-preview"),
    btnRead: $("btn-read"),
    btnWrite: $("btn-write"),
    btnFillZero: $("btn-fill-zero"),
    bulkCount: $("bulk-count"),
    btnBulk: $("btn-bulk"),
    btnRefresh: $("btn-refresh"),
    blockMap: $("block-map"),

    phaseBadge: $("phase-badge"),
    delay: $("delay-ms"),
    btnStart: $("btn-start"),
    btnDelay: $("btn-delay"),
    btnPause: $("btn-pause"),
    btnResume: $("btn-resume"),
    btnAbort: $("btn-abort"),
    btnRetry: $("btn-retry"),
    barFill: $("bar-fill"),
    progressText: $("progress-text"),
    progressSub: $("progress-sub"),
    freezeTime: $("freeze-time"),
    mExport: $("m-export"),
    mDiskwrite: $("m-diskwrite"),
    mPaused: $("m-paused"),
    mRetained: $("m-retained"),
    mRetainedSub: $("m-retained-sub"),
    mRss: $("m-rss"),
    mRssSub: $("m-rss-sub"),
    mBlocks: $("m-blocks"),
    statusLine: $("status-line"),
    downloadInfo: $("download-info"),
    btnDownload: $("btn-download"),
    historyBody: $("history-body"),
  };

  const state = {
    selected: 0,
    disk: [],
    lastStatus: null,
    pollTimer: null,
  };

  // ---------------------------------------------------------------- helpers
  async function api(path, opts = {}) {
    const res = await fetch(path, {
      headers: { "Content-Type": "application/json" },
      ...opts,
    });
    let body = null;
    try { body = await res.json(); } catch (_) { /* non-JSON */ }
    if (!res.ok || (body && body.ok === false)) {
      const msg = (body && body.error) || `HTTP ${res.status}`;
      throw new Error(msg);
    }
    return body;
  }

  const fmtMs = (v) => (v == null ? "—" : `${Number(v).toFixed(1)} ms`);
  const fmtBytes = (n) => {
    if (n == null) return "—";
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
    return `${(n / 1024 / 1024).toFixed(2)} MiB`;
  };
  const fmtTime = (t) => (t ? new Date(t * 1000).toLocaleTimeString() : "—");

  function statusMsg(text, kind = "info") {
    ui.statusLine.textContent = text;
    ui.statusLine.style.color =
      kind === "error" ? "var(--bad)" : kind === "ok" ? "var(--ok)" : "var(--muted)";
  }

  function toBlockBytes(text, mode) {
    // Returns a hex string of exactly BLOCK_SIZE bytes, or throws.
    if (mode === "text") {
      const t = text.trim();
      if (t === "" || t.toLowerCase() === "zero") {
        return "0".repeat(BLOCK_SIZE * 2);
      }
      // Interpret the textarea as a byte buffer: first line may be a header
      // like "ascii" or "hex"; simplest robust rule:
      //  - 8192 hex chars -> hex
      //  - 512 base64 chars -> base64
      //  - otherwise: encode UTF-8 text and zero-pad to 4096
      const compact = t.replace(/[ \t\r\n:_-]+/g, "");
      if (compact.length === BLOCK_SIZE * 2 && /^[0-9a-f]+$/i.test(compact)) return compact;
      const bytes = new TextEncoder().encode(text);
      const out = new Uint8Array(BLOCK_SIZE);
      out.set(bytes.subarray(0, BLOCK_SIZE));
      return Array.from(out, (b) => b.toString(16).padStart(2, "0")).join("");
    }
    if (mode === "hex") {
      const compact = text.replace(/[^0-9a-f]/gi, "");
      if (compact.length !== BLOCK_SIZE * 2) {
        throw new Error(`hex 需要 ${BLOCK_SIZE * 2} 个字符，当前 ${compact.length}`);
      }
      return compact;
    }
    if (mode === "base64") {
      const compact = text.replace(/\s+/g, "");
      if (compact.length !== BLOCK_SIZE / 2) {
        throw new Error(`base64 需要 ${BLOCK_SIZE / 2} 个字符，当前 ${compact.length}`);
      }
      // Validate via atob round-trip.
      const bin = atob(compact);
      let hex = "";
      for (let i = 0; i < bin.length; i++) {
        hex += bin.charCodeAt(i).toString(16).padStart(2, "0");
      }
      if (hex.length !== BLOCK_SIZE * 2) throw new Error("base64 解码后不是 4096 字节");
      return hex;
    }
    // "raw": generate from current text, pad with zeros
    const bytes = new TextEncoder().encode(text);
    const out = new Uint8Array(BLOCK_SIZE);
    out.set(bytes.subarray(0, BLOCK_SIZE));
    return Array.from(out, (b) => b.toString(16).padStart(2, "0")).join("");
  }

  // -------------------------------------------------------------- disk view
  async function refreshDisk() {
    const data = await api("/api/disk");
    state.disk = data.blocks;
    renderMap();
  }

  function renderMap() {
    const current = Number(ui.blockId.value) || 0;
    const cells = [];
    for (const b of state.disk) {
      let cls = "block-cell";
      if (b.rev === 0) cls += "";
      else if (b.dirty) cls += " dirty";
      else cls += " written";
      if (b.rev >= 2) cls += " hot";
      if (b.id === current) cls += " current";
      cells.push(`<div class="${cls}" data-id="${b.id}" title="块 ${b.id} · rev ${b.rev}${b.dirty ? " · 脏" : ""}">${b.id}</div>`);
    }
    ui.blockMap.innerHTML = cells.join("");
  }

  async function readBlock() {
    const id = Number(ui.blockId.value);
    if (!Number.isInteger(id) || id < 0 || id >= 128) {
      statusMsg("块号必须是 0–127 的整数", "error");
      return;
    }
    state.selected = id;
    const b = await api(`/api/block/${id}`);
    ui.blockState.textContent = b.rev === 0 ? "全零（未写入）" : b.dirty ? "已写 · 脏" : "已写 · 已备份";
    ui.blockRev.textContent = b.rev;
    ui.blockNonzero.textContent = `${b.non_zero_bytes} / ${BLOCK_SIZE}`;
    ui.blockUpdated.textContent = fmtTime(b.updated_at);
    ui.preview.textContent =
      `${b.preview}\nhex ${b.hex.slice(0, 96)}${b.hex.length > 96 ? "…" : ""}`;
    ui.blockBody.value = b.non_zero_bytes === 0 ? "zero" : printableHexToText(b.hex);
    renderMap();
  }

  function printableHexToText(hex) {
    let out = "";
    for (let i = 0; i < hex.length; i += 2) {
      const v = parseInt(hex.slice(i, i + 2), 16);
      if (v === 0 && i > 0) continue; // omit padding zeros
      out += v >= 32 && v < 127 || v === 10 || v === 13 || v === 9
        ? String.fromCharCode(v)
        : "·";
    }
    // Strip trailing padding markers.
    return out.replace(/·+$/g, "");
  }

  async function writeBlock(id, hex) {
    const res = await api(`/api/block/${id}`, {
      method: "PUT",
      body: JSON.stringify({ data: hex }),
    });
    return res;
  }

  async function writeSelected() {
    const id = Number(ui.blockId.value);
    const mode = ui.writeMode.value;
    let hex;
    try {
      hex = toBlockBytes(ui.blockBody.value, mode);
    } catch (err) {
      statusMsg(`写入失败：${err.message}`, "error");
      return;
    }
    const t0 = performance.now();
    await writeBlock(id, hex);
    const dt = performance.now() - t0;
    statusMsg(`块 ${id} 写入成功（客户端往返 ${dt.toFixed(1)} ms）`, "ok");
    await refreshDisk();
    await readBlock();
  }

  async function bulkWrite() {
    const n = Math.max(1, Math.min(128, Number(ui.bulkCount.value) || 1));
    const ids = [];
    while (ids.length < n) {
      const id = Math.floor(Math.random() * 128);
      if (!ids.includes(id)) ids.push(id);
    }
    for (const id of ids) {
      const tag = `bulk-${id}-${Date.now()}`;
      const bytes = new TextEncoder().encode(tag);
      const out = new Uint8Array(BLOCK_SIZE);
      out.set(bytes);
      const hex = Array.from(out, (b) => b.toString(16).padStart(2, "0")).join("");
      await writeBlock(id, hex);
    }
    statusMsg(`随机写入 ${ids.length} 块：${ids.join(", ")}`, "ok");
    await refreshDisk();
    await readBlock();
  }

  // ------------------------------------------------------------ backup view
  const PHASE_LABELS = {
    idle: ["空闲", "badge-idle"],
    starting: ["准备中", "badge-starting"],
    running: ["导出中", "badge-running"],
    paused: ["已暂停", "badge-paused"],
    aborting: ["中止中", "badge-running"],
    success: ["成功", "badge-success"],
    aborted: ["已中止", "badge-aborted"],
    failed: ["失败", "badge-failed"],
  };

  const PHASE_TEXT = {
    starting: "正在准备导出线程：冻结增量、启动线程；期间可继续写块、下载旧包",
    running: "导出进行中；导出期间的写入留给下一轮",
    paused: "已暂停；可继续或中止",
    aborting: "正在中止，冻结块将重新置脏，旧包保留",
    success: "备份成功，增量包已生成并发布；冻结时刻之后的写入留给下一轮",
    aborted: "已中止：旧包仍可下载；可重跑并沿用原基准",
    failed: "本轮已结束（原因见错误信息）；旧包保留，可直接再开一轮，基准仍是上一份成功备份",
  };

  async function refreshStatus() {
    const data = await api("/api/status");
    state.lastStatus = data;
    renderStatus(data);
  }

  function renderStatus(data) {
    const s = data.state;
    const [label, cls] = PHASE_LABELS[s.phase] || [s.phase, "badge-idle"];
    ui.phaseBadge.textContent = label;
    ui.phaseBadge.className = `badge ${cls}`;

    const total = s.total_blocks || 0;
    const done = s.exported_blocks || 0;
    const pct = total > 0 ? Math.min(100, (done / total) * 100) : 0;
    ui.barFill.style.width = `${pct}%`;
    ui.progressText.textContent = `${done} / ${total} 块`;
    const freeze = s.frozen_at || s.started_at;
    ui.freezeTime.textContent = freeze
      ? `实际冻结时刻 ${fmtTime(freeze)}`
      : "冻结时刻 —";
    if (s.phase === "starting") {
      ui.progressSub.textContent = PHASE_TEXT.starting;
    } else if (s.current_block == null) {
      ui.progressSub.textContent = s.message || "";
    } else {
      ui.progressSub.textContent = `当前块 ${s.current_block} · ${s.message}`;
    }

    ui.mExport.textContent = fmtMs(s.export_ms);
    ui.mDiskwrite.textContent = fmtMs(s.disk_write_ms);
    ui.mPaused.textContent = fmtMs(s.paused_ms);
    ui.mRetained.textContent = s.peak_retained == null
      ? "—"
      : `${s.peak_retained} 块 · ${fmtBytes(s.peak_retained_bytes)}`;
    ui.mRetainedSub.textContent = `当前留存 ${s.retained_now || 0} 块（快照 + 内存批量）`;
    const rss = s.peak_rss_bytes;
    ui.mRss.textContent = fmtBytes(rss);
    ui.mRssSub.textContent = `起始 ${fmtBytes(s.rss_start_bytes)} · 含内存占用`;
    ui.mBlocks.textContent = `${s.exported_blocks ?? 0} / ${s.total_blocks ?? 0}`;

    // "starting" is preparation: single-flight is occupied (start disabled,
    // duplicate clicks get a busy 409), but the export controls only make
    // sense once the worker is actually running.
    const busy = s.busy || s.phase === "starting";
    const preparing = s.phase === "starting";
    ui.btnStart.disabled = busy;
    ui.btnPause.disabled = !busy || preparing || s.paused || s.phase === "aborting";
    ui.btnDelay.disabled = !busy || preparing || s.phase === "aborting";
    ui.btnResume.disabled = !busy || preparing || !s.paused;
    ui.btnAbort.disabled = !busy || preparing || s.phase === "aborting";
    ui.btnRetry.disabled = busy || !canRetry(data);
    ui.delay.disabled = false;

    if (s.error) statusMsg(`错误：${s.error}`, "error");
    else if (s.phase === "success") statusMsg(PHASE_TEXT.success, "ok");
    else if (s.phase === "failed") statusMsg(PHASE_TEXT.failed, "error");
    else if (s.phase === "aborted") statusMsg(PHASE_TEXT.aborted, "info");
    else if (PHASE_TEXT[s.phase]) statusMsg(PHASE_TEXT[s.phase], "info");
    else statusMsg(`状态：${s.phase} · ${s.message || ""}`, "info");

    renderDownload(data.download, s);
    renderHistory(data.history || []);

    // Keep polling while a round is being prepared or a worker is live.
    const shouldPoll = busy || s.phase === "aborting";
    if (shouldPoll) {
      ensurePolling();
    } else if (state.pollTimer) {
      clearInterval(state.pollTimer);
      state.pollTimer = null;
      refreshDisk().catch(() => {});
    }
  }

  function ensurePolling() {
    if (!state.pollTimer) {
      state.pollTimer = setInterval(() => refreshStatus().catch(() => {}), 400);
    }
  }

  function canRetry(data) {
    const h = data.history || [];
    if (!h.length) return false;
    return h[0].status === "aborted" || h[0].status === "failed";
  }

  function renderDownload(pkg, s) {
    if (pkg) {
      ui.downloadInfo.innerHTML =
        `备份 #${pkg.id} · 基准 ${pkg.base_id === 0 ? "全零盘" : "#" + pkg.base_id} · ` +
        `${pkg.exported_blocks} 块 · ${fmtBytes(pkg.package_bytes)} · 完成于 ${fmtTime(pkg.finished_at)}`;
      ui.btnDownload.href = `/download?id=${pkg.id}`;
      ui.btnDownload.classList.remove("disabled");
      ui.btnDownload.setAttribute("aria-disabled", "false");
    } else {
      ui.downloadInfo.textContent = "暂无成功备份";
      ui.btnDownload.href = "#";
      ui.btnDownload.classList.add("disabled");
      ui.btnDownload.setAttribute("aria-disabled", "true");
    }
  }

  function renderHistory(rows) {
    if (!rows.length) {
      ui.historyBody.innerHTML = `<tr><td colspan="10" class="muted">暂无记录</td></tr>`;
      return;
    }
    ui.historyBody.innerHTML = rows.map((h) => {
      const base = h.base_id === 0 ? "全零盘" : `#${h.base_id}`;
      const note = h.error || (h.status === "success" ? "已发布增量包" : "—");
      return `<tr class="status-${h.status}">
        <td class="mono">#${h.id}</td>
        <td class="mono">${base}</td>
        <td>${h.status}</td>
        <td class="mono" title="本轮冻结增量的实际时刻（started_at）">${fmtTime(h.started_at)}</td>
        <td class="num">${h.exported_blocks}</td>
        <td class="mono">${fmtMs(h.export_ms)}</td>
        <td class="mono">${fmtMs(h.disk_write_ms)}</td>
        <td class="mono">${h.peak_retained} 块 / ${fmtBytes(h.peak_retained_bytes)}</td>
        <td class="mono">${fmtBytes(h.peak_rss_bytes)}</td>
        <td>${escapeHtml(String(note))}</td>
      </tr>`;
    }).join("");
  }

  function escapeHtml(s) {
    return s.replace(/[&<>"']/g, (c) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
    }[c]));
  }

  async function doStart(retry) {
    let delay = Number(ui.delay.value) || 0;
    // Immediate local busy feedback; renderStatus() reconciles the real state
    // from /api/status (including the new "starting" preparation phase).
    ui.btnStart.disabled = true;
    ui.btnRetry.disabled = true;
    ensurePolling();
    try {
      const body = await api("/api/backup/start", {
        method: "POST",
        body: JSON.stringify({ delay_ms: delay, retry }),
      });
      if (body && body.state && body.state.phase === "failed") {
        statusMsg(`启动失败，本轮已结束：${body.state.error || "未知原因"}`, "error");
      } else {
        statusMsg(retry ? "已重跑上次失败的备份（沿用原基准），正在准备…" : "备份已启动，正在准备导出线程…", "ok");
      }
    } catch (err) {
      // 409 covers "already starting or running" (double click) and a
      // thread-launch failure that the server already finalised as failed.
      statusMsg(`无法启动：${err.message}`, "error");
    }
    await refreshStatus();
  }

  async function doAction(path, label, payload = null) {
    try {
      await api(path, {
        method: "POST",
        body: payload ? JSON.stringify(payload) : undefined,
      });
      statusMsg(label, "ok");
    } catch (err) {
      statusMsg(`${label} 失败：${err.message}`, "error");
    }
    await refreshStatus();
  }

  // ----------------------------------------------------------------- wiring
  function bind() {
    ui.btnRead.addEventListener("click", () => readBlock().catch((e) => statusMsg(e.message, "error")));
    ui.btnWrite.addEventListener("click", () => writeSelected().catch((e) => statusMsg(e.message, "error")));
    ui.btnFillZero.addEventListener("click", () => { ui.blockBody.value = "zero"; });
    ui.btnBulk.addEventListener("click", () => bulkWrite().catch((e) => statusMsg(e.message, "error")));
    ui.btnRefresh.addEventListener("click", () => refreshDisk().catch((e) => statusMsg(e.message, "error")));

    ui.blockId.addEventListener("change", () => readBlock().catch((e) => statusMsg(e.message, "error")));
    ui.blockMap.addEventListener("click", (ev) => {
      const cell = ev.target.closest(".block-cell");
      if (!cell) return;
      ui.blockId.value = cell.dataset.id;
      readBlock().catch((e) => statusMsg(e.message, "error"));
    });

    ui.btnStart.addEventListener("click", () => doStart(false));
    ui.btnRetry.addEventListener("click", () => doStart(true));
    ui.btnDelay.addEventListener("click", () => doAction(
      "/api/backup/delay",
      "已应用放慢值",
      { delay_ms: Number(ui.delay.value) || 0 },
    ));
    ui.btnPause.addEventListener("click", () => doAction("/api/backup/pause", "已暂停导出"));
    ui.btnResume.addEventListener("click", () => doAction("/api/backup/resume", "已继续导出"));
    ui.btnAbort.addEventListener("click", () => doAction("/api/backup/abort", "已请求中止"));

    ui.btnDownload.addEventListener("click", (ev) => {
      if (ui.btnDownload.classList.contains("disabled")) ev.preventDefault();
    });
  }

  async function boot() {
    bind();
    try {
      await refreshDisk();
      await readBlock();
    } catch (e) { statusMsg(e.message, "error"); }
    try {
      await refreshStatus();
    } catch (e) { statusMsg(e.message, "error"); }
    // Idle refresh of disk map so external writes are visible.
    setInterval(() => { if (!state.lastStatus?.state?.busy) refreshDisk().catch(() => {}); }, 5000);
  }

  boot();
})();
