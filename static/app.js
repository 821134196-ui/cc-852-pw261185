"use strict";

/* Replication simulator dashboard.
 * Polls /api/state, renders node cards, meters, lag chart, decision log and the
 * failover+storm scenario. All text from the API is inserted with textContent
 * (labels are treated as untrusted). */

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];

const UI = {
  state: null,
  logFilter: "all",
  lastDecisionId: 0,
  lagFocus: -1,
  lagPoints: [],
  pending: false,
  autoMarker: true,
};

const SERIES = { r1: "#3987e5", r2: "#d95926" };

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

/* ------------------------------------------------------------------ api */
async function api(path, body) {
  const opts = body === undefined
    ? { method: "GET" }
    : { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) };
  const res = await fetch(path, opts);
  let payload = null;
  try { payload = await res.json(); } catch (_) { /* keep null */ }
  if (!res.ok) {
    const msg = payload && payload.error ? payload.error : `${res.status} ${res.statusText}`;
    throw new Error(msg);
  }
  return payload;
}

async function act(fn) {
  if (UI.pending) return;
  UI.pending = true;
  try {
    await fn();
  } catch (err) {
    toast(err.message || String(err));
  } finally {
    UI.pending = false;
    await refresh();
  }
}

let toastTimer = null;
function toast(message) {
  const box = $("#toast");
  box.textContent = message;
  box.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => box.classList.remove("show"), 4200);
}

/* --------------------------------------------------------------- format */
const fmt = (n) => Number(n).toLocaleString("en-US");
const compact = (n) => {
  n = Number(n);
  if (Math.abs(n) >= 1e6) return `${(n / 1e6).toFixed(1).replace(/\.0$/, "")}M`;
  if (Math.abs(n) >= 1e3) return `${(n / 1e3).toFixed(1).replace(/\.0$/, "")}K`;
  return String(Math.round(n * 10) / 10);
};

/* ------------------------------------------------------------- render */
function render(state) {
  UI.state = state;
  renderPills(state);
  renderKpis(state);
  renderOutcomes(state);
  renderNodes(state);
  renderMeters(state);
  renderLagChart(state);
  renderLog(state);
  if (UI.autoMarker || !$("#in-marker").value.trim()) {
    const last = state.last_writes[0];
    if (last) {
      $("#in-marker").value = last.marker;
      UI.autoMarker = true;
    }
  }
  const staleInput = $("#in-stale-marker");
  if (!staleInput.value.trim() && state.scenario && state.scenario.seed_marker) {
    staleInput.value = state.scenario.seed_marker;
  }
}

function renderPills(state) {
  $("#pill-epoch").textContent = `e${state.epoch}`;
  $("#pill-primary").textContent = state.primary;
  $("#pill-now").textContent = `${fmt(Math.round(state.now_ms))}ms`;
}

function renderKpis(state) {
  const c = state.counters;
  $("#kpi-served").textContent = fmt(c.outcome_served);
  $("#kpi-served-meta").textContent =
    `fresh ${fmt(c.REPLICA_FRESH)} · waited ${fmt(c.REPLICA_WAIT)} · no-marker ${fmt(c.REPLICA_NO_MARKER)}`;
  $("#kpi-fallback").textContent = fmt(c.outcome_fallback);
  $("#kpi-fallback-meta").textContent =
    `quota ${state.quota.used}/${state.quota.limit} · backpressure ${fmt(c.PRIMARY_BACKPRESSURE)}`;
  $("#kpi-rejected").textContent = fmt(c.outcome_rejected);
  $("#kpi-rejected-meta").textContent =
    `stale-term ${fmt(c.STALE_EPOCH)} · wait cap ${fmt(c.WAIT_BUDGET_EXHAUSTED)}`;
  const w = state.wait_stats;
  $("#kpi-wait").innerHTML = "";
  $("#kpi-wait").append(String(w.avg_ms));
  const unit = el("small", null, "ms");
  unit.style.fontSize = "15px";
  unit.style.color = "var(--muted)";
  $("#kpi-wait").append(unit);
  $("#kpi-wait-meta").textContent =
    `avg · max ${w.max_ms}ms · budget ${w.budget_ms}ms · ${fmt(w.reads)} reads`;
}

function renderOutcomes(state) {
  const c = state.counters;
  const parts = [
    { key: "served", label: "从库命中", n: c.outcome_served, cls: "good" },
    { key: "fallback", label: "主库回退", n: c.outcome_fallback, cls: "warning" },
    { key: "rejected", label: "明确失败", n: c.outcome_rejected, cls: "critical" },
  ];
  const total = parts.reduce((s, p) => s + p.n, 0);
  const bar = $("#outcome-bar");
  bar.replaceChildren();
  if (!total) {
    bar.setAttribute("aria-label", "尚无读请求");
    $("#outcome-note").textContent = "还没有读决策；先写一条，再按标记读。";
    return;
  }
  const aria = parts.map((p) => `${p.label} ${p.n}`).join("，");
  bar.setAttribute("aria-label", `读结果共 ${total} 次：${aria}`);
  for (const p of parts) {
    if (p.n === 0) continue;
    const share = p.n / total;
    const seg = el("div", `seg ${p.cls}`);
    seg.style.flex = `${share} 1 0`;
    if (share >= 0.12) seg.textContent = `${Math.round(share * 100)}%`;
    seg.title = `${p.label} ${p.n} 次（${(share * 100).toFixed(1)}%）`;
    bar.append(seg);
  }
  const leg = $(".outcome-legend");
  $$(".item", leg).forEach((item, i) => {
    let n = item.querySelector(".n");
    let pct = item.querySelector(".pct");
    if (!n) { n = el("span", "n"); pct = el("span", "pct"); item.append(n, pct); }
    n.textContent = fmt(parts[i].n);
    pct.textContent = ` ${Math.round((parts[i].n / total) * 100)}%`;
  });
  $("#outcome-note").textContent =
    `共 ${fmt(total)} 次读决策 · 从库命中 ${Math.round(parts[0].n / total * 100)}% · ` +
    `回退 ${Math.round(parts[1].n / total * 100)}% · 明确失败 ${Math.round(parts[2].n / total * 100)}%`;
}

const ROLE_TEXT = { primary: "主库", replica: "从库", retired: "退位" };

function nodeState(node) {
  if (node.role === "retired") return { cls: "bad", text: "已退位" };
  if (node.down) return { cls: "bad", text: "不可达" };
  if (node.role === "primary") return { cls: "ok", text: "在读写在位" };
  if (node.paused) return { cls: "warn", text: "复制暂停" };
  return { cls: "ok", text: "复制中" };
}

function renderNodes(state) {
  const host = $("#nodes");
  host.replaceChildren();
  for (const node of state.nodes) {
    const card = el("div", `node ${node.role}`);
    const head = el("div", "node-head");
    head.append(el("span", "id", node.id), el("span", "role", ROLE_TEXT[node.role] || node.role));
    const st = nodeState(node);
    const chip = el("span", `state-chip ${st.cls}`, st.text);
    st.chip = chip;
    const stateWrap = el("span", "state");
    stateWrap.append(chip);
    head.append(stateWrap);
    card.append(head);

    card.append(el("div", "note",
      node.note || (node.role === "primary" ? "写在此提交；读仅在回退额度内到达这里" :
        node.role === "retired" ? "旧任期节点不参与复制，标记不可复用" : "按标记从库读")));

    const metrics = el("div", "metrics");
    const kv = (k, v, zero) => {
      metrics.append(el("div", "k", k));
      metrics.append(el("div", `v${zero ? " zero" : ""}`, v));
    };
    kv("任期", `e${node.epoch}`);
    if (node.role === "primary") kv("已提交 LSN", node.lsn);
    else kv("已应用位点", compact(node.applied));
    kv("滞后 LSN", node.role === "replica" ? compact(node.lag_lsn) : "—", node.lag_lsn === 0);
    kv("滞后时间", node.lag_ms === null || node.lag_ms === undefined ? "—" : `${compact(node.lag_ms)}ms`,
      (node.lag_ms || 0) === 0);
    kv("读延迟", `${compact(node.latency_ms)}ms`);
    if (node.role === "replica") kv("复制速率", `${node.rate}/ms`);
    else kv("角色", node.role === "primary" ? "写 + 回退读" : "不服务");
    card.append(metrics);

    const actions = el("div", "actions");
    if (node.role === "retired") {
      const rejoin = el("button", "small", "重新入列（全量同步）");
      rejoin.addEventListener("click", () => act(async () => {
        await api("/api/rejoin", { id: node.id });
        toast(`${node.id} 已作为从库重新入列，旧任期位点已丢弃`);
      }));
      actions.append(rejoin);
    } else if (node.role === "primary") {
      const fo = el("button", "small", "切主（换一个从库）");
      fo.addEventListener("click", () => doFailover(null));
      actions.append(fo);
    } else {
      const pauseBtn = el("button", "small", node.paused ? "恢复复制" : "暂停复制");
      pauseBtn.addEventListener("click", () => act(() => api("/api/fault",
        { id: node.id, fault: node.paused ? "resume" : "pause" })));
      const downBtn = el("button", "small", node.down ? "恢复可达" : "模拟宕机");
      downBtn.addEventListener("click", () => act(() => api("/api/fault",
        { id: node.id, fault: node.down ? "up" : "down" })));
      const lagBtn = el("button", "small", "注入滞后");
      lagBtn.addEventListener("click", () => act(() => api("/api/fault",
        { id: node.id, fault: "lag", amount: 60 })));
      actions.append(pauseBtn, downBtn, lagBtn);

      const tune = el("div", "tune");
      const lat = el("input");
      lat.type = "number"; lat.min = "0"; lat.max = "250"; lat.step = "1";
      lat.value = String(node.latency_ms);
      lat.setAttribute("aria-label", `${node.id} 读延迟 ms`);
      lat.title = "读延迟 ms";
      const rate = el("input");
      rate.type = "number"; rate.min = "0"; rate.max = "5"; rate.step = "0.05";
      rate.value = String(node.rate);
      rate.setAttribute("aria-label", `${node.id} 复制速率 LSN/ms`);
      rate.title = "复制速率 LSN/ms";
      const apply = el("button", "small", "应用");
      apply.addEventListener("click", () => act(() => api("/api/node",
        { id: node.id, latency_ms: Number(lat.value), rate: Number(rate.value) })));
      tune.append(lat, rate, apply);
      card.append(tune);
    }
    card.append(actions);
    host.append(card);
  }
}

function meterFill(fillEl, ratio, cls) {
  const pct = Math.max(0, Math.min(1, ratio)) * 100;
  fillEl.style.width = `${pct}%`;
  fillEl.classList.toggle("warning", cls === "warning");
  fillEl.classList.toggle("critical", cls === "critical");
}

function renderMeters(state) {
  const q = state.quota;
  $("#quota-used").textContent = q.used;
  $("#quota-limit").textContent = q.limit;
  $("#quota-window").textContent = q.window;
  const qratio = q.limit ? q.used / q.limit : (q.used ? 1 : 0);
  meterFill($("#quota-fill"), qratio, qratio >= 0.95 ? "critical" : qratio >= 0.6 ? "warning" : null);
  $("#quota-meter").setAttribute("aria-valuemax", String(Math.max(q.limit, 1)));
  $("#quota-meter").setAttribute("aria-valuenow", String(q.used));
  $("#quota-meter").setAttribute("aria-valuetext", `已用 ${q.used} / ${q.limit} 次`);
  $("#quota-foot").textContent = q.limit
    ? `额度 ${q.pct}%（最近 ${q.window} 次读决策最多 ${q.limit} 次可由主库承接）；剩 ${Math.max(0, q.limit - q.used)} 次。`
    : `当前额度为 0：任何需要回退的读都会明确失败，而不是排队等主库。`;

  const w = state.wait_stats;
  $("#wait-avg").textContent = w.avg_ms;
  $("#wait-max").textContent = w.max_ms;
  $("#wait-cap").textContent = w.budget_ms;
  const wratio = w.budget_ms ? w.max_ms / w.budget_ms : 0;
  meterFill($("#wait-fill"), wratio, wratio >= 0.95 ? "warning" : null);
  $("#wait-meter").setAttribute("aria-valuemax", String(w.budget_ms || 0));
  $("#wait-meter").setAttribute("aria-valuenow", String(w.max_ms));
  $("#wait-foot").textContent =
    `无标记读不等待；带标记读最多等 ${w.budget_ms}ms，每步 8ms 检查从库位点。本轮最大等待 ${w.max_ms}ms。`;

  const pq = state.primary_queue;
  $("#lane-count").textContent = pq.lanes;
  $("#service-ms").textContent = state.config.primary_service_ms;
  $("#queue-cap").textContent = pq.cap_ms;
  const lanes = $("#lanes");
  lanes.replaceChildren();
  for (const busy of pq.busy_ms) {
    const lane = el("div", "lane");
    lane.title = busy > 0 ? `占用中，预计 ${busy}ms 后空闲` : "空闲";
    const fill = el("i");
    const pct = busiesPct(busy, pq.cap_ms);
    fill.style.height = `${pct}%`;
    fill.style.background = busy > pq.cap_ms ? "var(--critical)" : "var(--series-1)";
    lane.append(fill);
    lanes.append(lane);
  }
}

function busiesPct(busy, cap) {
  if (busy <= 0) return 0;
  const scale = Math.max(cap, 1);
  return Math.min(100, Math.max(6, (busy / scale) * 100));
}

/* ------------------------------------------------------------ lag chart */
function niceMax(v) {
  if (v <= 10) return 10;
  const pow = Math.pow(10, Math.floor(Math.log10(v)));
  const m = v / pow;
  const step = m <= 1 ? 1 : m <= 2 ? 2 : m <= 5 ? 5 : 10;
  return step * pow;
}

function renderLagChart(state) {
  const svg = $("#lag-svg");
  const host = $("#lag-host");
  const history = state.lag_history;
  const seriesNodes = ["r1", "r2"];
  const width = Math.max(320, host.clientWidth || 640);
  const height = 208;
  const pad = { l: 44, r: 14, t: 10, b: 26 };
  const innerW = width - pad.l - pad.r;
  const innerH = height - pad.t - pad.b;

  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("width", width);
  svg.setAttribute("height", height);
  svg.replaceChildren();

  const values = [];
  for (const s of history) for (const id of seriesNodes) {
    const v = s[id];
    if (typeof v === "number") values.push(v);
  }
  if (history.length < 2 || values.length === 0) {
    const msg = el("div", "chart-empty", "等待时钟推进后采样：暂停/宕机/切换后滞后曲线会出现断口，而不是画成 0。");
    host.querySelector(".chart-empty")?.remove();
    host.insertBefore(msg, svg);
  } else {
    host.querySelector(".chart-empty")?.remove();
  }

  const tMin = history.length ? history[0].t_ms : 0;
  const tMax = history.length ? Math.max(history[history.length - 1].t_ms, tMin + 1) : 1;
  const yMax = niceMax(Math.max(10, ...values));
  const x = (t) => pad.l + ((t - tMin) / (tMax - tMin || 1)) * innerW;
  const y = (v) => pad.t + innerH - (v / yMax) * innerH;

  const ns = "http://www.w3.org/2000/svg";
  const mk = (tag, attrs, text) => {
    const n = document.createElementNS(ns, tag);
    for (const [k, v] of Object.entries(attrs || {})) n.setAttribute(k, v);
    if (text !== undefined) n.textContent = text;
    return n;
  };

  // gridlines + y ticks
  const ticks = 4;
  for (let i = 0; i <= ticks; i++) {
    const val = (yMax / ticks) * i;
    const yy = y(val);
    svg.append(mk("line", { x1: pad.l, x2: width - pad.r, y1: yy, y2: yy,
      stroke: i === 0 ? "var(--axis)" : "var(--grid)", "stroke-width": 1 }));
    svg.append(mk("text", { x: pad.l - 8, y: yy + 4, "text-anchor": "end", fill: "var(--muted)",
      "font-size": 10, "font-family": "var(--mono)" }, compact(val)));
  }
  // x labels: first / mid / last, when there is room
  const xTicks = [tMin, tMin + (tMax - tMin) / 2, tMax];
  for (const t of xTicks) {
    svg.append(mk("text", { x: x(t), y: height - 8, "text-anchor": t === xTicks[0] ? "start" :
      t === xTicks[2] ? "end" : "middle", fill: "var(--muted)", "font-size": 10,
      "font-family": "var(--mono)" }, `${Math.round(t)}ms`));
  }

  // lines: break the path at nulls so failures read as gaps
  UI.lagPoints = [];
  for (const id of seriesNodes) {
    let d = "";
    let penDown = false;
    for (const s of history) {
      const v = s[id];
      if (typeof v !== "number") { penDown = false; continue; }
      d += `${penDown ? "L" : "M"}${x(s.t_ms).toFixed(1)},${y(v).toFixed(1)} `;
      penDown = true;
    }
    svg.append(mk("path", { d: d.trim(), fill: "none", stroke: SERIES[id],
      "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
    UI.lagPoints.push({ id, color: SERIES[id], pts: history.filter((s) => typeof s[id] === "number") });
    // end dot with surface ring
    const last = [...history].reverse().find((s) => typeof s[id] === "number");
    if (last) {
      svg.append(mk("circle", { cx: x(last.t_ms), cy: y(last[id]), r: 5, fill: SERIES[id],
        stroke: "var(--surface)", "stroke-width": 2 }));
      svg.append(mk("text", { x: x(last.t_ms) - 10, y: y(last[id]) - 9, "text-anchor": "end",
        fill: "var(--ink-2)", "font-size": 11, "font-family": "var(--mono)" },
        `${id} ${compact(last[id])}`));
    }
  }

  // crosshair layer (pointer + keyboard)
  const cross = mk("line", { x1: 0, x2: 0, y1: pad.t, y2: pad.t + innerH, stroke: "var(--muted)",
    "stroke-width": 1, opacity: 0 });
  svg.append(cross);
  const hit = mk("rect", { x: pad.l, y: pad.t, width: innerW, height: innerH,
    fill: "transparent", "pointer-events": "all" });
  svg.append(hit);
  UI.chartGeom = { x, tMin, tMax, history, pad, innerW, innerH, y, cross };

  const move = (evt) => {
    const rect = svg.getBoundingClientRect();
    const px = evt.clientX - rect.left;
    const t = tMin + ((px - pad.l) / innerW) * (tMax - tMin);
    showLagTip(t);
  };
  hit.addEventListener("pointermove", move);
  hit.addEventListener("pointerleave", hideLagTip);
  host.tabIndex = 0;
  host.onkeydown = (evt) => {
    if (evt.key === "ArrowLeft" || evt.key === "ArrowRight") {
      evt.preventDefault();
      stepLagFocus(evt.key === "ArrowLeft" ? -1 : 1);
    } else if (evt.key === "Escape") { hideLagTip(); }
  };
  host.onfocus = () => { if (history.length) stepLagFocus(0); };
  host.onblur = hideLagTip;

  renderLagTable(history, seriesNodes);
}

function stepLagFocus(delta) {
  const geom = UI.chartGeom;
  if (!geom || !geom.history.length) return;
  const n = geom.history.length;
  UI.lagFocus = (UI.lagFocus + delta + n) % n;
  showLagTip(geom.history[UI.lagFocus].t_ms);
}

function nearestSample(t) {
  const geom = UI.chartGeom;
  if (!geom) return null;
  let best = null, bestD = Infinity;
  for (const s of geom.history) {
    const d = Math.abs(s.t_ms - t);
    if (d < bestD) { bestD = d; best = s; }
  }
  return best;
}

function showLagTip(t) {
  const geom = UI.chartGeom;
  const tip = $("#lag-tip");
  const sample = nearestSample(t);
  if (!geom || !sample) return;
  geom.cross.setAttribute("x1", geom.x(sample.t_ms));
  geom.cross.setAttribute("x2", geom.x(sample.t_ms));
  geom.cross.setAttribute("opacity", 0.55);
  tip.replaceChildren();
  tip.append(el("div", "tt-head", `${sample.t_ms}ms · e${UI.state.epoch}`));
  for (const id of ["r1", "r2"]) {
    const row = el("div", "tt-row");
    const key = el("span", "tt-key");
    key.style.background = SERIES[id];
    const name = el("span", "name", id);
    const val = el("span", "val");
    const v = sample[id];
    val.textContent = typeof v === "number" ? `${compact(v)} LSN` : "不可用";
    if (typeof v !== "number") val.style.color = "var(--muted)";
    row.append(key, name, val);
    tip.append(row);
  }
  const nodeStates = (UI.state.nodes || []).filter((n) => n.role === "replica");
  if (nodeStates.length) {
    tip.append(el("div", "tt-head", nodeStates.map((n) =>
      `${n.id} ${n.paused ? "暂停" : n.down ? "不可达" : "复制中"}`).join(" · ")));
  }
  const rect = $("#lag-host").getBoundingClientRect();
  const px = geom.x(sample.t_ms);
  tip.style.left = `${Math.min(Math.max(px + 12, 8), rect.width - 150)}px`;
  tip.style.top = "18px";
  tip.style.opacity = "1";
}

function hideLagTip() {
  const tip = $("#lag-tip");
  tip.style.opacity = "0";
  if (UI.chartGeom) UI.chartGeom.cross.setAttribute("opacity", 0);
}

function renderLagTable(history, ids) {
  const host = $("#lag-table");
  host.replaceChildren();
  if (!history.length) return;
  const table = el("table");
  const head = el("thead");
  const hrow = el("tr");
  hrow.append(el("th", null, "t (ms)"), el("th", null, "r1 lag"), el("th", null, "r2 lag"));
  head.append(hrow);
  table.append(head);
  const body = el("tbody");
  for (const s of [...history].reverse()) {
    const row = el("tr");
    row.append(el("td", null, s.t_ms));
    for (const id of ids) {
      const v = s[id];
      row.append(el("td", null, typeof v === "number" ? compact(v) : "—"));
    }
    body.append(row);
  }
  table.append(body);
  host.append(table);
}

/* -------------------------------------------------------------- the log */
const FILTERS = {
  all: () => true,
  served: (d) => d.outcome === "served",
  fallback: (d) => d.outcome === "fallback",
  rejected: (d) => d.outcome === "rejected" || d.reason === "INVALID_MARKER",
  write: (d) => d.kind === "write",
  event: (d) => d.kind === "event",
};

function renderLog(state) {
  const host = $("#log");
  const rows = state.decisions.filter(FILTERS[UI.logFilter]);
  const shown = rows.slice(-60).reverse();
  host.replaceChildren();
  if (!shown.length) {
    host.append(el("div", "log-empty", "暂无符合筛选的决策。"));
    $("#log-count").textContent = "";
    return;
  }
  $("#log-count").textContent = `${rows.length} 条 · 显示最近 ${shown.length}`;

  for (const d of shown) {
    const row = el("div", "log-row");
    if (d.id > UI.lastDecisionId) row.classList.add("fresh");
    row.append(el("div", "t", `${d.t_ms}ms`));

    const who = el("div", "who");
    const out = el("span", `out ${d.outcome}`);
    out.title = d.label || d.reason;
    who.append(out, el("span", null, d.node || "—"));
    row.append(who);

    const body = el("div", "body");
    const head2 = el("div", "head2");
    head2.append(el("span", "reason", d.label || d.reason), el("span", "code", d.reason));
    if (d.marker) head2.append(el("span", "meta", `marker ${d.marker}`));
    if (d.kind === "read") {
      const meta = el("span", "meta");
      meta.append(`wait ${d.waited_ms}/${d.budget_ms ?? "—"}ms`);
      if (d.fallback) {
        const b = el("span", "warn", ` · fallback ${d.quota_used}/${d.quota_limit}`);
        meta.append(b);
      }
      if (typeof d.queue_wait_ms === "number" && d.queue_wait_ms > 0) {
        meta.append(` · queue ${d.queue_wait_ms}ms`);
      }
      head2.append(meta);
    }
    if (d.kind === "write" && d.mode) head2.append(el("span", "meta", `mode ${d.mode} · ack ${d.ack}`));
    body.append(head2);
    body.append(el("div", "detail", d.detail));
    row.append(body);
    host.append(row);
  }
  const newest = state.decisions.length ? state.decisions[state.decisions.length - 1].id : 0;
  if (newest > UI.lastDecisionId) UI.lastDecisionId = newest;
}

/* --------------------------------------------------------------- actions */
function currentMarker() {
  return $("#in-marker").value.trim() || null;
}

function bindControls() {
  $("#in-marker").addEventListener("input", () => {
    const v = $("#in-marker").value.trim();
    UI.autoMarker = v === "" || UI.state && UI.state.last_writes[0] &&
      v === UI.state.last_writes[0].marker;
  });

  $("#btn-write").addEventListener("click", () => act(async () => {
    const res = await api("/api/write", { mode: "eventual" });
    $("#in-marker").value = res.marker;
    UI.autoMarker = true;
    toast(`提交 ${res.marker}（任期 e${res.epoch}）`);
  }));

  $("#btn-write-strong").addEventListener("click", () => act(async () => {
    const res = await api("/api/write", { mode: "strong" });
    $("#in-marker").value = res.marker;
    UI.autoMarker = true;
    toast(`强写 ${res.marker}：${res.ack}，等了 ${res.waited_ms}ms`);
  }));

  $("#btn-write-burst").addEventListener("click", () => act(async () => {
    const res = await api("/api/burst", { count: 25 });
    $("#in-marker").value = res.last_marker;
    UI.autoMarker = true;
    toast(`连写 25 条，最后标记 ${res.last_marker}`);
  }));

  $("#btn-read").addEventListener("click", () => act(async () => {
    const budget = $("#in-budget").value.trim();
    const res = await api("/api/read", {
      marker: currentMarker(),
      wait_budget_ms: budget === "" ? null : Number(budget),
    });
    toast(`${res.reason} → ${res.node || "—"}（${res.outcome}）`);
  }));

  $("#btn-surge").addEventListener("click", () => act(async () => {
    const count = Number($("#in-surge").value || 20);
    const stalePct = Number($("#in-stale-pct").value || 0);
    const staleMarker = $("#in-stale-marker").value.trim() || null;
    const res = await api("/api/surge", {
      marker: currentMarker(), count, stale_pct: stalePct, stale_marker: staleMarker,
    });
    const o = res.outcome;
    toast(`突变 ${res.count} 读：从库 ${o.served || 0} · 回退 ${o.fallback || 0} · 失败 ${o.rejected || 0}`);
  }));

  $("#btn-failover").addEventListener("click", () => doFailover(currentMarker()));

  $("#btn-rejoin").addEventListener("click", () => act(async () => {
    const old = UI.state.events.filter((e) => e.reason === "FAILOVER").slice(-1)[0];
    const id = old ? old.old_primary : "p";
    await api("/api/rejoin", { id });
    toast(`${id} 已重新入列`);
  }));

  $("#btn-reset").addEventListener("click", () => act(async () => {
    await api("/api/reset", {});
    $("#in-marker").value = "";
    $("#in-stale-marker").value = "";
    UI.lastDecisionId = 0;
    toast("集群已重置");
  }));

  const clockBtn = $("#btn-clock");
  let running = true;
  clockBtn.addEventListener("click", () => act(async () => {
    running = !running;
    await api("/api/clock", { running });
    clockBtn.textContent = running ? "暂停时钟" : "恢复时钟";
    $("#pill-clock").textContent = running ? "时钟 运行中" : "时钟 已暂停";
    $("#pill-clock").classList.toggle("live", running);
  }));

  $$(".chip").forEach((chip) => {
    chip.addEventListener("click", () => {
      UI.logFilter = chip.dataset.filter;
      $$(".chip").forEach((c) => c.setAttribute("aria-pressed",
        String(c === chip)));
      if (UI.state) renderLog(UI.state);
    });
  });

  const lagBtn = $("#btn-lag-table");
  lagBtn.addEventListener("click", () => {
    const open = lagBtn.getAttribute("aria-pressed") !== "true";
    lagBtn.setAttribute("aria-pressed", String(open));
    $("#lag-table").classList.toggle("open", open);
    lagBtn.textContent = open ? "隐藏表格" : "表格视图";
  });

  $("#btn-scenario").addEventListener("click", () => runScenario());
  $("#in-budget").addEventListener("change", () => act(async () => {
    const v = $("#in-budget").value.trim();
    if (v === "") return;
    await api("/api/config", { wait_budget_ms: Number(v) });
    toast(`等待额度已设为 ${v}ms`);
  }));
  $("#in-stale-pct").addEventListener("change", () => {
    if (!UI.state || UI.state.scenario) return;
  });
}

async function doFailover(marker) {
  await act(async () => {
    const beforeEpoch = UI.state ? UI.state.epoch : 1;
    const oldPrimary = UI.state ? UI.state.primary : "p";
    const staleValue = $("#in-stale-marker").value.trim();
    const res = await api("/api/failover", {});
    if (marker && !staleValue) $("#in-stale-marker").value = marker;
    toast(`任期 e${beforeEpoch} → e${res.epoch}；${res.old_primary} 退位，${res.primary} 继任。` +
      `旧标记 ${res.promoted_watermark} 不能用于新主`);
    void oldPrimary;
  });
}

/* ------------------------------------------------------------- scenario */
async function runScenario() {
  const btn = $("#btn-scenario");
  if (UI.pending) return;
  UI.pending = true;
  btn.disabled = true;
  btn.textContent = "运行中…";
  try {
    const body = {
      read_count: Number($("#sc-reads").value || 120),
      stale_pct: Number($("#sc-stale").value || 0),
      no_marker_pct: Number($("#sc-nomarker").value || 0),
    };
    const res = await api("/api/scenario", body);
    renderScenario(res);
    $("#in-marker").value = res.surge_marker;
    $("#in-stale-marker").value = res.seed_marker;
    UI.autoMarker = true;
    toast(`用例完成：${res.ok ? "全部断言通过" : "存在未通过断言"}`);
  } catch (err) {
    toast(err.message || String(err));
  } finally {
    UI.pending = false;
    btn.disabled = false;
    btn.textContent = "运行用例";
    await refresh();
    if (UI.state && UI.state.scenario) renderScenario(UI.state.scenario);
  }
}

function renderScenario(sc) {
  const box = $("#scenario-result");
  box.classList.add("open");
  const verdict = $("#sc-verdict");
  verdict.textContent = sc.ok ? "全部通过" : "有断言未通过";
  verdict.className = `verdict ${sc.ok ? "ok" : "fail"}`;
  $("#sc-summary").textContent =
    `e${sc.epoch_before} → e${sc.epoch_after}（${sc.old_primary} 退位 → ${sc.new_primary} 继任）· ` +
    `旧标记 ${sc.seed_marker} · 新标记 ${sc.surge_marker} · ${fmt(sc.reads)} 读`;
  const list = $("#sc-checks");
  list.replaceChildren();
  for (const c of sc.checks) {
    const li = el("li", "check");
    li.append(el("span", `icon ${c.ok ? "ok" : "fail"}`, c.ok ? "✓" : "✕"));
    const wrap = el("div");
    wrap.append(el("div", "cname", c.name), el("div", "cdetail", c.detail));
    li.append(wrap);
    list.append(li);
  }
  $("#sc-note").textContent =
    `从库命中 ${sc.served_replica} · 主库回退 ${sc.primary_fallback} · 旧任期拒绝 ${sc.stale_rejected} · ` +
    `额度耗尽/排队拒绝 ${sc.budget_rejected} · 无标记命中 ${sc.no_marker_served} · ` +
    `恢复后命中 ${sc.healed_reads}/12 · 最大等待 ${sc.max_wait_ms}ms。` +
    (sc.ok ? "" : " 断言未通过时，日志里能看到具体是哪一条读走错了路。");
}

/* ---------------------------------------------------------------- loop */
async function refresh() {
  try {
    const state = await api("/api/state");
    render(state);
  } catch (err) {
    $("#pill-clock").textContent = "连接失败";
  }
}

bindControls();
refresh();
setInterval(refresh, 650);
window.addEventListener("resize", () => {
  if (UI.state) renderLagChart(UI.state);
});
