"use strict";

const TABLE_LABEL = { hot: "reservations", cold: "catalog" };
const state = {
  table: "hot",
  pageID: null,
  pk: 1,
  growth: {},
  timer: null,
};

const $ = (s) => document.querySelector(s);
const el = (tag, cls, html) => {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (html != undefined) n.innerHTML = html;
  return n;
};
const fmtB = (n) => {
  if (n == null) return "—";
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
  return (n / 1048576).toFixed(2) + " MiB";
};
const pct = (a, b) => (b > 0 ? (100 * a / b).toFixed(1) + "%" : "—");
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c] || c));

async function get(path) {
  const r = await fetch(path, { cache: "no-store" });
  if (!r.ok) throw new Error(path + " " + r.status);
  return r.json();
}

// ---------------------------------------------------------------- cards
function renderCards(d) {
  const s = d.stats;
  const target = d.chainTarget || 8;
  const cards = $("#cards");
  cards.innerHTML = "";
  const totalIndex = s.index.reduce((a, x) => a + x.bytes, 0);
  const totalNaive = s.index.reduce((a, x) => a + x.naiveBytes, 0);
  const add = (k, v, cls, sub) => {
    const c = el("div", "card " + (cls || ""));
    c.appendChild(el("div", "k", k));
    c.appendChild(el("div", "v", v + (sub ? ` <small>${sub}</small>` : "")));
    cards.appendChild(c);
  };
  add("行数", s.rows, "", `rev ${s.revision}`);
  add("页数", s.pages, "", `全可见 ${s.allVisiblePages}`);
  add("表占用", fmtB(s.usedBytes), "info", `预留 ${fmtB(s.headroomBytes)}`);
  add("可回收", fmtB(s.reclaimableBytes), s.reclaimableBytes > 0 ? "warn" : "", `整理可释放`);
  add("索引总量", fmtB(totalIndex), "good", `${pct(totalIndex, totalNaive)} 于普通做法`);
  add("普通做法索引", fmtB(totalNaive), "warn", `省 ${fmtB(totalNaive - totalIndex)}`);
  add("最长版本链", s.longestChain, "", `均值 ${s.averageChain.toFixed(2)}`);
  add("长链行数", s.longChains, s.longChains > 0 ? "warn" : "good", `> ${target}`);
  add("整理轮次", s.compactionRounds, "", `累计回收 ${fmtB(s.totalReclaimed)}`);
}

// ---------------------------------------------------------------- page grid
function renderPages(d) {
  const s = d.stats;
  const wrap = $("#pages");
  $("#pagehint").textContent =
    `${d.pages.length} 页 · ${s.allVisiblePages} 页整页可见（${pct(s.allVisiblePages, d.pages.length)} 扫描免逐行判断）`;
  wrap.innerHTML = "";
  if (d.pages.length === 0) {
    wrap.appendChild(el("div", "empty", "还没有页"));
    return;
  }
  for (const p of d.pages) {
    const box = el("div", "pbox" + (p.allVisible ? " allvis" : "") + (p.id === state.pageID ? " selected" : ""));
    const head = el("div", "pid");
    head.appendChild(el("span", "", "P" + p.id));
    head.appendChild(el("span", "badge", p.allVisible ? "整页可见" : `${p.superseded} 旧版本`));
    box.appendChild(head);

    const bar = el("div", "bar");
    const live = Math.max(0, p.used - p.reclaimable);
    const scale = p.capacity;
    const seg = (cls, n) => {
      const b = el("div", "seg " + cls);
      b.style.width = (100 * n / scale) + "%";
      bar.appendChild(b);
    };
    seg("live", live);
    seg("dead", p.reclaimable);
    seg("free", Math.max(0, p.capacity - p.used));
    box.appendChild(bar);

    const meta = el("div", "meta");
    meta.appendChild(el("span", "", `${p.current} 当前/${p.entries} 条`));
    meta.appendChild(el("span", "", p.reclaimable > 0 ? `可回收 ${fmtB(p.reclaimable)}` : `空 ${fmtB(p.free)}`));
    box.appendChild(meta);

    box.title = `页 ${p.id}: 用 ${p.used}/${p.capacity} B，可回收 ${p.reclaimable} B`;
    box.onclick = () => { state.pageID = p.id; selectPage(p.id); };
    wrap.appendChild(box);
  }
}

async function selectPage(id) {
  state.pageID = id;
  document.querySelectorAll(".pbox").forEach((b) => b.classList.remove("selected"));
  const d = await get(`/api/page?table=${state.table}&id=${id}`);
  renderPageDetail(d);
  // re-highlight after re-render
  const boxes = document.querySelectorAll(".pbox");
  boxes.forEach((b) => b.classList.toggle("selected", b.querySelector(".pid span").textContent === "P" + id));
}

function renderPageDetail(d) {
  $("#detailhint").textContent = `页 ${d.id} · 用 ${fmtB(d.used)}/${fmtB(d.capacity)} · 可回收 ${fmtB(d.reclaimable)} · 整理 ${d.compactions} 次`;
  const wrap = $("#pagedetail");
  wrap.innerHTML = "";

  // Physical slot map: each entry drawn at its byte offset.
  const slot = el("div", "slotbar");
  slot.style.height = ((d.capacity / d.used) * 22 > 22 ? 22 : 22) + "px";
  slot.title = "物理槽位（按字节偏移）";
  for (const e of d.entries) {
    const b = el("div", "blk");
    b.style.left = (100 * e.offset / d.capacity) + "%";
    b.style.width = Math.max(0.4, 100 * e.size / d.capacity) + "%";
    b.style.background = e.current ? "var(--live)" : e.reclaimable ? "var(--dead)" : "#6e7681";
    b.title = `slot ${e.slot} · pk ${e.pk} · rev ${e.rev} · ${e.size}B` + (e.reclaimable ? " · 可回收" : "");
    slot.appendChild(b);
  }
  wrap.appendChild(el("div", "hint", "物理槽位"));
  wrap.appendChild(slot);

  const idx = el("div", "idxkeys");
  for (const ix of d.index) {
    idx.appendChild(el("div", "idxkey", `${ix.name} <b>${ix.keys.length}</b> 键 · ${fmtB(ix.bytes)}`));
  }
  wrap.appendChild(idx);

  const list = el("div", "entries");
  for (const e of d.entries.slice(0, 60)) {
    const row = el("div", "entry");
    row.appendChild(el("span", "slot", "s" + e.slot));
    row.appendChild(el("span", "rev", "rev " + e.rev));
    row.appendChild(el("span", "pk", "pk " + e.pk));
    row.appendChild(el("span", "", e.current
      ? '<span class="tag cur">当前</span>'
      : e.reclaimable ? '<span class="tag old">可回收</span>' : '<span class="tag old">保留</span>'));
    row.appendChild(el("span", "vals", esc(e.row.join(" · ")) + (e.prevRev ? `  ← rev ${e.prevRev}` : "")));
    list.appendChild(row);
  }
  if (d.entries.length > 60) {
    list.appendChild(el("div", "hint", `仅显示前 60 条，共 ${d.entries.length} 条`));
  }
  wrap.appendChild(list);
}

// ---------------------------------------------------------------- chains
async function loadChain() {
  const pk = parseInt($("#pk").value, 10);
  if (!pk || pk < 1) return;
  state.pk = pk;
  const d = await get(`/api/row?table=${state.table}&pk=${pk}`);
  $("#chainhint").textContent = `链长 ${d.length}（阈值 ${d.target}）${d.long ? " · 过长" : ""}`;
  const wrap = $("#chain");
  wrap.innerHTML = "";
  if (d.versions.length === 0) { wrap.appendChild(el("div", "empty", "无此版本记录")); return; }
  for (const v of d.versions) {
    const node = el("div", "chvernode");
    const rail = el("div", "rail");
    const dot = el("div", "dot" + (!v.current ? (v.reclaimable ? " recl" : " sup") : ""));
    rail.appendChild(dot);
    const line = el("div", "line");
    rail.appendChild(line);
    node.appendChild(rail);
    const body = el("div", "body" + (d.long ? " long" : ""));
    const head = el("div", "head");
    head.appendChild(el("b", "", "rev " + v.rev));
    head.appendChild(el("span", "", "P" + v.page + " / s" + v.slot));
    head.appendChild(el("span", "", `${fmtB(v.size)}`));
    if (v.current) head.appendChild(el("span", "tag cur", "当前"));
    else if (v.reclaimable) head.appendChild(el("span", "tag old", "可回收"));
    else head.appendChild(el("span", "tag old", "被快照引用"));
    body.appendChild(head);
    body.appendChild(el("div", "vals", esc(v.row.join(" · "))));
    node.appendChild(body);
    wrap.appendChild(node);
  }
}

async function loadLongChains() {
  const d = await get(`/api/chains?table=${state.table}&min=1`);
  const wrap = $("#longchains");
  wrap.innerHTML = "";
  if (!d.rows.length) { wrap.appendChild(el("div", "empty", "暂无版本链超过 1 的行")); return; }
  wrap.appendChild(el("div", "hint", `最长 ${d.longest} · 均值 ${d.average.toFixed(2)} · 过长 ${d.long} 行（阈值 ${d.target}）`));
  for (const r of d.rows.slice(0, 25)) {
    const row = el("div", "longrow");
    row.appendChild(el("span", "", "pk " + r.pk));
    row.appendChild(el("span", "len" + (r.long ? " bad" : ""), r.length + (r.long ? " ⚠" : "")));
    row.onclick = () => { $("#pk").value = r.pk; loadChain(); };
    wrap.appendChild(row);
  }
}

// ---------------------------------------------------------------- charts
function svgEl(tag, attrs) {
  const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const k in attrs) n.setAttribute(k, attrs[k]);
  return n;
}

function lineChart(host, series, opts) {
  const width = host.clientWidth || 700, height = opts.height || 170;
  const padL = 56, padR = 12, padT = 10, padB = 22;
  host.innerHTML = "";
  const svg = svgEl("svg", { viewBox: `0 0 ${width} ${height}`, height });
  let maxY = 1, minX = Infinity, maxX = -Infinity;
  for (const s of series) {
    for (const v of s.y) maxY = Math.max(maxY, v);
    for (const v of s.x) { minX = Math.min(minX, v); maxX = Math.max(maxX, v); }
  }
  if (!isFinite(minX)) { minX = 0; maxX = 1; }
  const sx = (v) => padL + (maxX === minX ? 0.5 : (v - minX) / (maxX - minX)) * (width - padL - padR);
  const sy = (v) => height - padB - (v / maxY) * (height - padT - padB);
  // grid + y labels
  for (let i = 0; i <= 4; i++) {
    const y = padT + (i / 4) * (height - padT - padB);
    svg.appendChild(svgEl("line", { x1: padL, x2: width - padR, y1: y, y2: y, stroke: "#273140", "stroke-width": 1 }));
    const t = svgEl("text", { x: padL - 6, y: y + 3, fill: "#8b97a7", "font-size": 9, "text-anchor": "end" });
    t.textContent = fmtB(maxY * (1 - i / 4));
    svg.appendChild(t);
  }
  for (const s of series) {
    if (!s.y.length) continue;
    let dpath = "";
    for (let i = 0; i < s.y.length; i++) {
      dpath += (i ? "L" : "M") + sx(s.x[i]).toFixed(1) + "," + sy(s.y[i]).toFixed(1);
    }
    svg.appendChild(svgEl("path", {
      d: dpath, fill: "none", stroke: s.color,
      "stroke-width": s.dash ? 1.4 : 1.8,
      "stroke-dasharray": s.dash ? "4 3" : "",
    }));
  }
  host.appendChild(svg);
}

function renderGrowth(growth) {
  const pts = (growth.tables && growth.tables[state.table]) || [];
  const names = growth.index || [];
  const series = [];
  // Sum index bytes and include the table itself.
  const idxSum = [], naiveSum = [], table = [], naiveTable = [];
  const x = [];
  const perIndex = names.map(() => []);
  for (const p of pts) {
    x.push(p.at);
    idxSum.push(p.indexBytes.reduce((a, b) => a + b, 0));
    naiveSum.push(p.naiveIndexBytes.reduce((a, b) => a + b, 0));
    table.push(p.tableBytes);
    naiveTable.push(p.naiveTableBytes);
    names.forEach((_, i) => perIndex[i].push(p.indexBytes[i] || 0));
  }
  const palette = ["#3fb950", "#58a6ff", "#a371f7", "#d29922", "#db6d28", "#39c5cf"];
  names.forEach((nm, i) => series.push({ x, y: perIndex[i], color: palette[i % palette.length], label: nm }));
  series.push({ x, y: table, color: "#e6edf3", label: "表（按页）", dash: true });
  series.push({ x, y: naiveTable, color: "#f85149", label: "表（普通追加做法）", dash: true });
  series.push({ x, y: idxSum, color: "#a371f7", label: "索引（按页）" });
  series.push({ x, y: naiveSum, color: "#f85149", label: "索引合计（普通做法）", dash: true });
  const host = $("#growth");
  host.style.height = "190px";
  lineChart(host, series, { height: 190 });
  const legend = $("#growthlegend");
  legend.innerHTML = "";
  for (const s of series) {
    const sp = el("span", "", `${s.label}：<b>${fmtB(s.y.length ? s.y[s.y.length - 1] : 0)}</b>`);
    sp.style.setProperty("--c", s.color);
    legend.appendChild(sp);
  }
}

let fillCompareLoaded = false;
async function renderFillComparison() {
  const d = await get("/api/fill-compare");
  const host = $("#fillcompare");
  host.innerHTML = "";
  const maxCap = Math.max(...d.map((p) => p.capacityBytes), 1);
  // Grouped bars: allocated capacity, live table bytes and index bytes per
  // fill percentage, so the capacity/locality trade-off is visible directly.
  const row = el("div", "fillerrows");
  for (const p of d) {
    const cell = el("div", "fillercell");
    cell.appendChild(el("div", "fillercap", `预留 ${p.reservePercent}% <small>(${p.pages} 页)</small>`));
    const mk = (v, max, color, label) => {
      const wrap = el("div", "fbwrap");
      const bar = el("div", "fbar");
      const i = el("i");
      i.style.width = (100 * v / max) + "%";
      i.style.background = color;
      bar.appendChild(i);
      wrap.appendChild(bar);
      wrap.appendChild(el("span", "flabel", `${label} ${fmtB(v)}`));
      cell.appendChild(wrap);
    };
    mk(p.capacityBytes, maxCap, "#2f6f86", "分配容量");
    mk(p.peakTableBytes, maxCap, "#d29922", "表峰值");
    mk(p.tableBytes, maxCap, "#58a6ff", "表稳态");
    mk(p.indexBytes, maxCap, "#a371f7", "索引");
    row.appendChild(cell);
  }
  host.appendChild(row);
  host.appendChild(el("div", "chartlegend",
    "预留大 → 页更多、容量更高，但改动留在本页、索引键更少；预留小 → 页少，但版本被迫搬页，索引随页增长。"));
}

function renderLatency(lat) {
  const h = lat.hot;
  const host = $("#latency");
  host.innerHTML = "";
  const bars = h.buckets.map((b) => ({ label: b.label, count: b.count }));
  const maxC = Math.max(1, ...bars.map((b) => b.count));
  const width = host.clientWidth || 600, height = 150;
  const padT = 6, padB = 26;
  const svg = svgEl("svg", { viewBox: `0 0 ${width} ${height}`, height });
  const bw = (width - 10) / bars.length;
  bars.forEach((b, i) => {
    const hgt = (height - padT - padB) * b.count / maxC;
    svg.appendChild(svgEl("rect", {
      x: 6 + i * bw + 1, y: padT + (height - padT - padB) - hgt,
      width: Math.max(1, bw - 3), height: Math.max(0, hgt),
      fill: i <= 4 ? "#3fb950" : i <= 7 ? "#58a6ff" : "#d29922", rx: 2,
    }));
    if (i % 2 === 0) {
      const t = svgEl("text", { x: 6 + i * bw + bw / 2, y: height - 12, fill: "#8b97a7", "font-size": 8, "text-anchor": "middle" });
      t.textContent = b.label.split("-")[0];
      svg.appendChild(t);
    }
  });
  host.appendChild(svg);
  $("#latencystats").innerHTML = "";
  const stats = $("#latencystats");
  for (const [k, v] of [["p50", h.p50US], ["p95", h.p95US], ["p99", h.p99US], ["max", h.maxUS], ["样本", h.total]]) {
    stats.appendChild(el("span", "", `${k} <b>${typeof v === "number" ? v.toFixed(2) : v}${k === "样本" ? "" : " µs"}</b>`));
  }
}

function renderCompactions(list) {
  const wrap = $("#compactions");
  wrap.innerHTML = "";
  if (!list.length) { wrap.appendChild(el("div", "empty", "还没有整理记录（可点右上「立即整理」）")); return; }
  const max = Math.max(...list.map((c) => c.reclaimed), 1);
  for (const c of list.slice().reverse().slice(0, 40)) {
    const row = el("div", "crow");
    row.appendChild(el("span", "t", new Date(c.at).toLocaleTimeString()));
    const bar = el("div", "cbar");
    const i = el("i");
    i.style.width = (100 * c.reclaimed / max) + "%";
    bar.appendChild(i);
    row.appendChild(bar);
    row.appendChild(el("span", "amt", fmtB(c.reclaimed)));
    wrap.appendChild(row);
  }
}

function renderReport(rep, tables) {
  const wrap = $("#report");
  wrap.innerHTML = "";
  const line = (k, v, cls) => {
    const r = el("div", "repline");
    r.appendChild(el("span", "", k));
    r.appendChild(el("span", cls || "", v));
    wrap.appendChild(r);
  };
  line("状态", rep.active ? "运行中" : "空闲", rep.active ? "on" : "off");
  line("快照 rev", rep.rev);
  line("扫描轮次", rep.reads);
  line("最近一次行数", rep.rows);
  line("当前偏移", rep.pages);
  const hot = tables.find((t) => t.key === "hot");
  if (hot) line("引擎可回收", fmtB(hot.stats.reclaimableBytes), "off");
}

async function renderScheduler() {
  const d = await get("/api/scheduler");
  const wrap = $("#scheduler");
  wrap.innerHTML = "";
  const max = Math.max(1, ...d.tables.map((t) => t.churn));
  for (const t of d.tables) {
    const row = el("div", "schedrow");
    row.appendChild(el("span", "", t.name));
    const bar = el("div", "sbar");
    const i = el("i");
    i.style.width = (100 * t.churn / max) + "%";
    i.style.background = t.name === "reservations" ? "var(--hot)" : "var(--cold)";
    bar.appendChild(i);
    row.appendChild(bar);
    row.appendChild(el("span", "n", `${t.churn} 写`));
    wrap.appendChild(row);
  }
  wrap.appendChild(el("div", "hint", "整理预算按 churn/pages 分配，忙表优先；冷表有垃圾时靠 aging 兜底"));
}

// ---------------------------------------------------------------- loop
async function refresh() {
  try {
    const [ov, pages] = await Promise.all([
      get("/api/overview"),
      get(`/api/pages?table=${state.table}`),
    ]);
    renderCards(pages);
    renderPages(pages);
    renderReport(ov.tables.find((t) => t.key === "hot").report, ov.tables);
    $("#tick").textContent = `预留 ${100 - ov.fillPercent}% · 更新于 ${new Date().toLocaleTimeString()}`;
    const fillSel = $("#fill");
    if (fillSel && String(fillSel.value) !== String(ov.fillPercent)) fillSel.value = String(ov.fillPercent);
    const growth = await get("/api/indexes/growth");
    state.growth = growth;
    renderGrowth(growth);
    loadLongChains();
    renderScheduler();
    const lat = await get("/api/latency");
    renderLatency(lat);
    const comp = await get(`/api/compaction?table=${state.table}`);
    renderCompactions(comp);
    if (state.pageID != null) {
      const d = await get(`/api/page?table=${state.table}&id=${state.pageID}`);
      renderPageDetail(d);
    }
  } catch (e) {
    console.error(e);
  }
}

function boot() {
  $("#table").onchange = (e) => {
    state.table = e.target.value;
    state.pageID = null;
    $("#pagedetail").innerHTML = "";
    refresh();
  };
  $("#compact").onclick = async () => {
    await fetch(`/api/compact?table=${state.table}`, { method: "POST" });
    refresh();
  };
  $("#fill").onchange = async (e) => {
    await fetch(`/api/fill?pct=${e.target.value}`, { method: "POST" });
    refresh();
  };
  $("#loadchain").onclick = loadChain;
  $("#pk").onkeydown = (e) => { if (e.key === "Enter") loadChain(); };
  refresh();
  loadChain();
  state.timer = setInterval(refresh, 1200);
  setTimeout(renderFillComparison, 500);
}

boot();
