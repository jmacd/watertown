// SPDX-FileCopyrightText: 2026 Caspar Water Company
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import puppeteer from "puppeteer";

const assets = new URL("../../../crates/sitegen/assets/", import.meta.url);
const script = await readFile(new URL("monitor-status.js", assets), "utf8");
const css = await readFile(new URL("monitor-status.css", assets), "utf8");
const now = Date.parse("2026-12-22T10:00:00Z");
const point = (minutes, value) => ({ timestamp: new Date(now - minutes * 60000).toISOString(), value });
const report = checks => ({
  schema_version: 4, state: "unknown", transaction_sequence: 10,
  generated_at: new Date(now).toISOString(), checks,
});
const check = {
  label: "Pressure", href: "/details", description: "System pressure", state: "unknown",
  rule: "average-range", lower_bound: 0.5, upper_bound: 2.2, unit: "psi",
  sample_count: 0, window_seconds: 300,
};

test("monitor tiles keep evidence, gaps and report failures separate", async t => {
  const browser = await puppeteer.launch({ headless: true, args: ["--no-sandbox", "--disable-setuid-sandbox"] });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.setViewport({ width: 360, height: 720 });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  const points = [point(50, 1.5), point(49.5, 1.6), point(20, 1.8)];
  const battery = (column, value) => ({
    column, minimum: point(30, value), latest: point(10, value),
    below_threshold_count: value < 20 ? 2 : 0, points: [point(30, value), point(10, value)],
  });
  const reports = {
    "/water.json": report([{
      ...check, reason: "No readings in the check window.",
      evidence: {
        series: [{ column: "p", latest: null, points: [] }],
        freshness: { column: "p", latest: points.at(-1), points, window_seconds: 3600 },
      },
    }]),
    "/station.json": report([{
      label: "Station", href: "/batteries", description: "Battery levels", state: "alarm",
      rule: "stale-or-below-any-column", unit: "%", threshold: 20, window_seconds: 86400,
      evidence: { series: [battery("First", 12), battery("Second", 49)] },
    }]),
    "/old.json": report([{ ...check, label: "Legacy <img>", state: "healthy", average: 1.7,
      observed_end: point(1, 1.7).timestamp, sample_count: 1 }]),
    "/pump.json": report([{
      label: "Pump", href: "/pump", state: "unknown", description: "Pump rate",
      rule: "rate-while", window_seconds: 86400, threshold: 2.5, unit: "units/hour",
      rate: 4, active_seconds: 60, minimum_active_seconds: 1800,
      evidence: {
        condition: { predicate: { column: "phase", value: "pumping" } },
        series: [{ column: "level", latest: point(2, 45), points: [point(2, 45)] }],
      },
    }]),
    "/invalid.json": report([{ ...check, href: "//other.invalid/details" }]),
  };
  await page.setRequestInterception(true);
  page.on("request", request => {
    const { pathname } = new URL(request.url());
    if (pathname === "/") {
      return request.respond({
        contentType: "text/html",
        body: `<!doctype html><meta charset="utf-8"><style>${css}</style>
          <script>
            Date.now = () => ${now};
            window.timers = [];
            window.setInterval = fn => window.timers.push(fn);
          </script>
          ${Object.keys(reports).map(src =>
            `<div class="monitor-status" data-status-url="${src}" data-title="Device"></div>`).join("")}
          <script type="module" src="/monitor-status.js"></script>`,
      });
    }
    if (pathname === "/monitor-status.js") {
      return request.respond({ contentType: "text/javascript", body: script });
    }
    if (reports[pathname]) {
      return request.respond({ contentType: "application/json", body: JSON.stringify(reports[pathname]) });
    }
    return request.respond({ status: 503 });
  });
  await page.goto("http://localhost/", { waitUntil: "networkidle0" });
  const pressure = '[data-status-url="/water.json"]';
  const result = await page.$eval(pressure, el => ({
    text: el.textContent, href: el.querySelector("a").getAttribute("href"),
    xs: [...el.querySelectorAll("circle")].map(dot => Number(dot.getAttribute("cx"))),
    guides: el.querySelectorAll("line").length,
    path: el.querySelector("path").getAttribute("d"),
  }));
  assert.equal(result.href, "/details");
  assert.match(result.text, /unknown.*No readings.*1.8 psi.*20 min ago.*No mean/i);
  assert.deepEqual(result.xs, [52, 54.5, 202], "uniform time scale ends at now, not at the last reading");
  assert.equal(result.guides, 2);
  assert.match(result.path, /^M[^M]+L[^M]+M/, "the gap starts a new segment");
  const loggers = await page.$$eval(".monitor-alarm .monitor-series", nodes => nodes.map(n => n.textContent));
  assert.match(loggers[0], /First.*12 %.*2 below 20 %/);
  assert.match(loggers[1], /Second.*49 %/);
  assert.doesNotMatch(loggers[1], /below/);
  assert.match(await page.$eval(".monitor-healthy", el => el.textContent), /Legacy <img>.*Mean 1.7 psi/);
  const pump = '[data-status-url="/pump.json"]';
  assert.match(await page.$eval(pump, el => el.textContent),
    /unknown.*Rate 4 units\/hour.*phase = pumping: 1 min of 30 min required/);
  assert.equal(await page.$(`${pump} svg line`), null, "a rate threshold is not a raw level");
  assert.equal(await page.$("img"), null);
  assert.match(await page.$eval(".monitor-warning", el => el.textContent), /Invalid monitor check/);
  assert.equal(await page.evaluate(() => document.body.scrollWidth <= innerWidth), true);

  delete reports["/water.json"];
  await page.evaluate(now => {
    Date.now = () => now + 6 * 60000;
    window.timers.forEach(fn => fn());
  }, now);
  await page.waitForSelector(`${pressure} .monitor-warning`);
  await page.waitForSelector('[data-status-url="/old.json"] .monitor-unknown');
  assert.match(await page.$eval('[data-status-url="/old.json"]', el => el.textContent), /Stale · last healthy/);
  assert.match(await page.$eval(pressure, el => el.textContent), /HTTP 503.*last report.*Pressure/);
  assert.deepEqual(errors, []);
});
