"use strict";

const POLL_MS = 900;

const PHASE_LABEL = {
  producing: "主容器运行中",
  awaiting_main: "已上传 · 等主容器退出",
  produced: "主容器成功 · 待上传",
  uploading: "上传中",
  retrying: "上传失败 · 可重传",
  published: "成功 · 可下载",
  main_failed: "主容器失败 · 可重跑",
};

const EVENT_KIND_LABEL = {
  submitted: "提交",
  "producer-dispatched": "主容器启动",
  "producer-takeover": "主容器接管",
  "producer-lease-expired": "主容器租约过期",
  produced: "生成文件",
  "main-exit": "主容器退出",
  "exit-ignored": "忽略迟到退出",
  "upload-start": "上传开始",
  "upload-done": "上传完成",
  "upload-failed": "上传失败",
  "upload-ignored": "忽略迟到结果",
  "upload-retry-requested": "请求重传",
  "upload-lease-expired": "上传租约过期",
  quarantine: "隔离失败文件",
  "staging-discarded": "丢弃暂存",
  state: "状态",
  publish: "发布",
  published: "已发布",
  "publish-failed": "发布失败",
  rerun: "重跑",
};

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

const state = { runs: [], toastTimer: null, pending: new Set() };

function fmtBytes(n) {
  if (!n && n !== 0) return "—";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / 1024 / 1024).toFixed(2)} MiB`;
}

function fmtSha(s) {
  return s ? s.slice(0, 12) + "…" : "—";
}

function toast(message, kind = "info") {
  let el = $(".toast");
  if (!el) {
    el = document.createElement("div");
    el.className = "toast";
    document.body.appendChild(el);
  }
  el.textContent = message;
  el.className = `toast show ${kind}`;
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => el.classList.remove("show"), 3600);
}

async function api(method, path, body) {
  const opts = { method, headers: { Accept: "application/json" } };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const resp = await fetch(path, opts);
  let data = null;
  try {
    data = await resp.json();
  } catch (_) {
    /* non-JSON error page */
  }
  if (!resp.ok) {
    const msg = (data && (data.error || data.reason)) || `HTTP ${resp.status}`;
    throw new Error(msg);
  }
  return data;
}

function setConnection(ok) {
  const el = $("#conn");
  el.textContent = ok ? "控制面在线" : "控制面离线";
  el.className = `status-pill ${ok ? "online" : "offline"}`;
}

function mainExitAction(run) {
  // Only offer the manual exit once the file is already delivered and the run
  // is just waiting on the main container. Clicking earlier would mean "exited
  // without a complete file", which is correctly treated as a failure.
  if (run.phase === "awaiting_main") {
    return { action: "exit", label: "让主容器现在退出" };
  }
  return null;
}

function renderActions(run, box) {
  box.innerHTML = "";
  const add = (label, handler, extra = "") => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `small ${extra}`;
    btn.textContent = label;
    btn.addEventListener("click", async () => {
      btn.disabled = true;
      try {
        await handler(btn);
      } catch (err) {
        toast(err.message || String(err), "error");
      } finally {
        btn.disabled = false;
      }
    });
    box.appendChild(btn);
  };

  if (run.downloadable && run.download_url) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "small primary";
    btn.textContent = `下载 ${run.download_name || "文件"}`;
    btn.addEventListener("click", () => window.location.assign(run.download_url));
    box.appendChild(btn);
  }

  if (run.can_retry_upload) {
    add("重传原文件", async () => {
      await api("POST", `/api/runs/${run.run_id}/retry-upload`);
      toast("已安排重传原始文件", "ok");
      await refresh();
    });
  }

  if (run.can_rerun) {
    add("重跑", async () => {
      await api("POST", `/api/runs/${run.run_id}/rerun`);
      toast("已启动新一轮尝试", "ok");
      await refresh();
    }, "primary");
  }

  const manual = mainExitAction(run);
  if (manual) {
    add(manual.label, async () => {
      const code = Number(run.plan && run.plan.main_exit_code) || 0;
      await api("POST", `/api/runs/${run.run_id}/main-exit`, { exit_code: code });
      toast("已安排主容器退出", "ok");
      await refresh();
    });
  }
}

function renderRun(run) {
  const tpl = $("#run-template").content.firstElementChild.cloneNode(true);
  tpl.dataset.phase = run.phase;
  $(".run-id", tpl).textContent = run.run_id;
  $(".run-file", tpl).textContent = run.filename;

  const badge = $(".badge", tpl);
  badge.textContent = PHASE_LABEL[run.phase] || run.phase;
  badge.classList.add(run.phase);

  const meta = $(".run-meta", tpl);
  const bits = [];
  bits.push(`<span>第 <b>${run.attempt}</b> 轮</span>`);
  bits.push(`<span>主容器退出码 <b>${run.main_exit_code ?? "—"}</b></span>`);
  bits.push(`<span>上传次数 <b>${run.upload_attempts}</b></span>`);
  if (run.producer_takeovers) {
    bits.push(`<span>主容器接管 <b>${run.producer_takeovers}</b> 次</span>`);
  }
  if (run.produced_bytes) {
    bits.push(`<span>文件 <b>${fmtBytes(run.produced_bytes)}</b></span>`);
    bits.push(`<span>sha256 <b>${fmtSha(run.produced_sha256)}</b></span>`);
  }
  if (run.published_at) bits.push(`<span>发布于 <b>${run.published_at}</b></span>`);
  meta.innerHTML = bits.join("");
  if (run.last_upload_error) {
    const err = document.createElement("div");
    err.className = "error-line";
    err.textContent = `最近错误：${run.last_upload_error}`;
    meta.appendChild(err);
  }

  const actions = $(".run-actions", tpl);
  renderActions(run, actions);

  const log = $(".run-log ol", tpl);
  for (const ev of run.events.slice().reverse()) {
    const li = document.createElement("li");
    li.dataset.kind = ev.kind;
    const at = document.createElement("span");
    at.className = "at";
    at.textContent = ev.at.slice(11, 19);
    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = `[${EVENT_KIND_LABEL[ev.kind] || ev.kind}]`;
    li.append(at, kind, document.createTextNode(" " + ev.detail));
    log.appendChild(li);
  }

  return tpl;
}

function renderRuns() {
  const box = $("#runs");
  if (!state.runs.length) {
    box.innerHTML = '<p class="empty">还没有运行记录。</p>';
    return;
  }
  const frag = document.createDocumentFragment();
  for (const run of state.runs) frag.appendChild(renderRun(run));
  box.replaceChildren(frag);
}

async function refresh() {
  try {
    const data = await api("GET", "/api/runs");
    state.runs = data.runs || [];
    setConnection(true);
    renderRuns();
  } catch (err) {
    setConnection(false);
    console.error(err);
  }
}

$("#create-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.currentTarget;
  const fd = new FormData(form);
  const body = {
    filename: fd.get("filename") || "reconciliation.csv",
    lines: Number(fd.get("lines") || 400),
    order: fd.get("order"),
    main_delay: Number(fd.get("main_delay") || 0),
    upload_delay: Number(fd.get("upload_delay") || 0),
    main_exit_code: Number(fd.get("main_exit_code") || 0),
    upload_fail_once: fd.get("upload_fail_once") === "on",
    main_crash_after_produce: fd.get("main_crash_after_produce") === "on",
  };
  const btn = $("button[type=submit]", form);
  btn.disabled = true;
  try {
    await api("POST", "/api/runs", body);
    toast("Job 已启动", "ok");
    await refresh();
  } catch (err) {
    toast(err.message || String(err), "error");
  } finally {
    btn.disabled = false;
  }
});

$("#refresh").addEventListener("click", refresh);

refresh();
setInterval(refresh, POLL_MS);
