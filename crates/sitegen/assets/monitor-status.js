// SPDX-FileCopyrightText: 2026 Caspar Water Company
// SPDX-License-Identifier: Apache-2.0

// The monitor decides the state. Display samples may omit observations.
const states = new Set(["healthy", "alarm", "unknown"]);
const tones = new Set(["good", "watch", "concern", "alarm"]);
const number = new Intl.NumberFormat(undefined, { maximumSignificantDigits: 4 });
const clock = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });

function add(parent, tag, className, text) {
  const node = document.createElement(tag);
  node.className = className;
  if (text !== undefined) node.textContent = text;
  parent.append(node);
  return node;
}

function duration(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) throw new Error("Invalid duration");
  for (const [scale, unit] of [[86400, "d"], [3600, "h"], [60, "min"]]) {
    if (seconds >= scale) return `${number.format(seconds / scale)} ${unit}`;
  }
  return `${number.format(seconds)} s`;
}

function reading(value, unit = "") {
  if (!Number.isFinite(value)) throw new Error("Invalid measurement");
  return `${number.format(value)} ${unit}`.trimEnd();
}

function localPath(path) {
  return typeof path === "string" && path.startsWith("/") && !path.startsWith("//") &&
    !path.includes("\\") && new URL(path, location.href).origin === location.origin;
}

function observedAt(timestamp) {
  const time = Date.parse(timestamp);
  if (!Number.isFinite(time)) throw new Error("Invalid observation time");
  return time;
}

function svgElement(parent, tag, attributes) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  parent.append(node);
  return node;
}

function sparkline(parent, series, seconds, limits, now, label) {
  if (!Number.isFinite(seconds) || seconds <= 0) throw new Error("Invalid display window");
  if (!Array.isArray(series.points) || series.points.length > 120) throw new Error("Invalid display points");
  const span = seconds * 1000;
  const start = now - span;
  const points = series.points.map(({ timestamp, value }) => {
    if (!Number.isFinite(value)) throw new Error("Invalid observation value");
    return { time: observedAt(timestamp), value };
  }).filter(p => p.time >= start && p.time <= now);
  if (!points.length) {
    add(parent, "span", "monitor-note", `No reported readings in the last ${duration(seconds)}.`);
    return;
  }
  const values = points.map(p => p.value);
  const min = Math.min(...values, ...limits);
  const max = Math.max(...values, ...limits);
  const y = v => max === min ? 28 : 52 - 48 * (v - min) / (max - min);
  const svg = svgElement(parent, "svg", {
    viewBox: "0 0 304 56", preserveAspectRatio: "none", role: "img",
    "aria-label": `${label}, last ${duration(seconds)}, oldest to newest`,
  });
  for (const value of limits) {
    svgElement(svg, "line", { x1: 2, x2: 302, y1: y(value), y2: y(value) });
  }
  // Join only adjacent marks. Never extend the line to the right edge.
  let path = "";
  let previousX = -Infinity;
  for (const { time, value } of points) {
    const x = 2 + 300 * (time - start) / span;
    path += `${x - previousX <= 10 ? "L" : "M"}${x},${y(value)}`;
    previousX = x;
    svgElement(svg, "circle", { cx: x, cy: y(value), r: 1.7 });
  }
  svgElement(svg, "path", { d: path });
  const axis = add(parent, "div", "monitor-axis");
  add(axis, "span", "", `${duration(seconds)} ago`);
  add(axis, "span", "", "Now");
}

function renderSeries(card, check, series, now) {
  const panel = add(card, "div", "monitor-series");
  const rate = check.rule === "rate-while";
  const unit = rate ? "" : check.unit;
  const freshness = check.evidence.freshness;
  const sameColumn = freshness?.column === series.column;
  const latest = series.latest ?? (sameColumn ? freshness.latest : null);
  const label = check.evidence.series.length > 1 || rate ? series.column : check.label;
  if (label !== check.label) add(panel, "strong", "monitor-column", label);
  if (latest) {
    const time = observedAt(latest.timestamp);
    const age = Math.max(0, (now - time) / 1000);
    const last = add(panel, "div", "monitor-reading");
    add(last, "strong", "", reading(latest.value, unit));
    const stamp = add(last, "time", "", `${duration(Math.floor(age))} ago`);
    stamp.dateTime = latest.timestamp;
    stamp.title = clock.format(time);
    if (age > check.window_seconds) add(panel, "span", "monitor-note", "Outside the check window");
  }
  const bands = check.evidence.score_bands;
  const limits = rate ? [] : [
    check.threshold, check.lower_bound, check.upper_bound,
    bands?.good_max, bands?.watch_max, bands?.concern_max,
  ].filter(Number.isFinite);
  const trend = sameColumn && freshness.points ? freshness : series;
  sparkline(panel, trend, trend === freshness ? freshness.window_seconds : check.window_seconds,
    limits, now, label);
  if (series.below_threshold_count > 0) {
    add(panel, "div", "monitor-note",
      `${series.below_threshold_count} below ${reading(check.threshold, unit)} · Low ${reading(series.minimum.value, unit)} at ${clock.format(observedAt(series.minimum.timestamp))}`);
  }
}

function decision(check) {
  const value = v => reading(v, check.unit);
  if (check.rule === "average-range") {
    const mean = Number.isFinite(check.average) ? `Mean ${value(check.average)}` : "No mean";
    return `${mean} · Range ${reading(check.lower_bound)}–${value(check.upper_bound)}`;
  }
  if (check.rule === "rate-while") {
    const rate = Number.isFinite(check.rate) ? `Rate ${value(check.rate)}` : "No rate";
    const condition = check.evidence?.condition?.predicate;
    const active = condition ? `${condition.column} = ${condition.value}` : "Active";
    return `${rate} · Minimum ${value(check.threshold)} · ${active}: ${duration(check.active_seconds)} of ${duration(check.minimum_active_seconds)} required`;
  }
  const bands = check.evidence?.score_bands;
  if (bands) {
    return `Good ≤ ${value(bands.good_max)} · Watch ≤ ${value(bands.watch_max)} · Concern ≤ ${value(bands.concern_max)}`;
  }
  if (Number.isFinite(check.threshold)) {
    const peak = ["all-observed-below", "stale-or-all-below"].includes(check.rule)
      && Number.isFinite(check.maximum) ? `High ${value(check.maximum)} · ` : "";
    return `${peak}Threshold ${value(check.threshold)}`;
  }
  return "";
}

function renderCheck(grid, check, now, reportStale) {
  if (!check || typeof check.label !== "string" || typeof check.description !== "string" ||
      !states.has(check.state) || (check.tone != null && !tones.has(check.tone)) ||
      !localPath(check.href)) throw new Error("Invalid monitor check");
  const state = check.tone ?? check.state;
  const stale = reportStale || (check.state === "healthy" && check.observed_end &&
    now - observedAt(check.observed_end) > check.window_seconds * 1000);
  const card = add(grid, "a", `monitor-card monitor-${stale ? "unknown" : state}`);
  card.href = check.href;
  const header = add(card, "header", "monitor-heading");
  add(header, "strong", "", check.label);
  add(header, "span", "monitor-state", stale ? `Stale · last ${state}` : state);
  add(card, "div", "monitor-reason", check.reason || check.description);
  if (check.evidence) {
    for (const series of check.evidence.series) renderSeries(card, check, series, now);
    const fresh = check.evidence.freshness;
    if (fresh && fresh.column !== check.value_column) {
      const last = fresh.latest ? clock.format(observedAt(fresh.latest.timestamp)) : "no readings";
      add(card, "div", "monitor-note", `${fresh.column}: ${last}`);
    }
  }
  const detail = decision(check);
  if (detail) add(card, "div", "monitor-detail", detail);
  if (Number.isInteger(check.sample_count) && Number.isFinite(check.window_seconds)) {
    add(card, "div", "monitor-note", `${check.sample_count} readings in ${duration(check.window_seconds)} at evaluation`);
  }
}

function render(container, report) {
  if (report?.schema_version !== 4 || !states.has(report.state) ||
      !Array.isArray(report.checks) || !Number.isInteger(report.transaction_sequence) ||
      !Number.isFinite(Date.parse(report.generated_at))) throw new Error("Invalid monitor report");
  const now = Date.now();
  const generated = Date.parse(report.generated_at);
  const content = document.createDocumentFragment();
  const grid = add(content, "div", "monitor-grid");
  const stale = now - generated > 6 * 3600_000;
  for (const check of report.checks) renderCheck(grid, check, now, stale);
  if (!report.checks.length) add(grid, "p", "monitor-note", "No checks configured.");
  add(content, "p", stale ? "monitor-warning" : "monitor-meta",
    `${stale ? "Stale report" : "Evaluated"} ${clock.format(generated)} · Transaction ${report.transaction_sequence}`);
  const focused = container.contains(document.activeElement) && document.activeElement.href;
  container.replaceChildren(content);
  if (focused) {
    Array.from(grid.children).find(card => card.href === focused)?.focus({ preventScroll: true });
  }
}

for (const container of document.querySelectorAll(".monitor-status[data-status-url]")) {
  let previous;
  async function refresh() {
    try {
      const src = container.dataset.statusUrl;
      if (!localPath(src)) throw new Error("Invalid monitor source");
      const response = await fetch(src, { cache: "no-store", mode: "same-origin", signal: AbortSignal.timeout(15000) });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const report = await response.json();
      render(container, report);
      previous = report;
    } catch (error) {
      if (previous) render(container, previous);
      else container.replaceChildren();
      const warning = document.createElement("p");
      warning.className = "monitor-warning";
      warning.textContent = `${container.dataset.title} unavailable: ${error.message}` +
        (previous ? ". Showing the last report." : "");
      container.prepend(warning);
    }
  }
  refresh();
  setInterval(() => {
    if (!document.hidden) refresh();
  }, 60_000);
}
