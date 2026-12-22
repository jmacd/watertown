// SPDX-FileCopyrightText: 2026 Caspar Water Company
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { copyFile, readFile, rename } from "node:fs/promises";
import { join } from "node:path";
import puppeteer from "puppeteer";

const root = process.env.SITE_ROOT;
const base = process.env.BASE_URL;
const pressure = '.monitor-card[href="/pressure"]';
const last = JSON.parse(await readFile(join(root, "gap.json"), "utf8"));
const browser = await puppeteer.launch({
  headless: true,
  args: ["--no-sandbox", "--disable-setuid-sandbox", "--lang=en-US"],
});

try {
  const page = await browser.newPage();
  const errors = [];
  let navigations = 0;
  page.on("pageerror", error => errors.push(error.message));
  page.on("framenavigated", frame => {
    if (frame === page.mainFrame()) navigations++;
  });
  await page.setViewport({ width: 360, height: 720 });
  // Keep the actual polling callbacks, but step them without sleeping a minute.
  // Anchor the display to the producer clock even if CI was slow to start Vite.
  await page.evaluateOnNewDocument(now => {
    Date.now = () => now;
    const interval = window.setInterval.bind(window);
    window.monitorTimers = [];
    window.setInterval = (callback, ms, ...args) => ms === 60000
      ? window.monitorTimers.push(callback)
      : interval(callback, ms, ...args);
  }, Date.parse(last.generated_at) + 1000);
  await page.goto(`${base}/index.html`, { waitUntil: "domcontentloaded" });
  await page.waitForFunction(() =>
    document.querySelectorAll(".monitor-card").length === 8 || document.querySelector(".monitor-warning"));
  const tiles = await page.$$eval(".monitor-card", cards => cards.map(card => ({
    href: card.getAttribute("href"),
    state: card.querySelector(".monitor-state").textContent,
    text: card.textContent,
    plots: [...card.querySelectorAll("svg")].map(svg => ({
      width: svg.getBoundingClientRect().width,
      points: svg.querySelectorAll("circle").length,
      guides: svg.querySelectorAll("line").length,
    })),
  })));
  const warnings = () => page.$$eval(".monitor-warning", nodes => nodes.map(n => n.textContent));
  assert.deepEqual(await warnings(), []);
  assert.equal(tiles.length, 8);
  assert.deepEqual(Object.fromEntries(tiles.map(t => [t.href, t.state])), {
    "/well": "healthy", "/tank": "alarm", "/pressure": "alarm",
    "/chlorine": "healthy", "/leak": "concern", "/ph": "healthy",
    "/septic": "healthy", "/battery": "alarm",
  });
  for (const tile of tiles) {
    assert.equal(tile.plots.length, tile.href === "/battery" ? 2 : 1, tile.href);
    assert.ok(tile.plots.every(p => p.width > 0 && p.points > 0), tile.href);
  }
  const byPath = Object.fromEntries(tiles.map(t => [t.href, t]));
  assert.match(byPath["/well"].text, /High 42 m.*Threshold 40 m/);
  assert.match(byPath["/tank"].text, /1 below 3 m.*Low 2\.75 m/);
  assert.match(byPath["/pressure"].text, /Mean 0\.3 psi.*0\.5.*2\.2 psi/);
  assert.equal(byPath["/pressure"].plots[0].guides, 2);
  assert.match(byPath["/chlorine"].text, /Rate 60 units\/hour.*phase = pumping: 30 min/);
  assert.equal(byPath["/chlorine"].plots[0].guides, 0);
  assert.match(byPath["/leak"].text, /0\.625.*Concern ≤ 0\.75/);
  assert.match(byPath["/ph"].text, /7\.25.*Threshold 6\.5/);
  assert.match(byPath["/septic"].text, /31 readings in 1 d/);
  assert.match(byPath["/battery"].text, /Vulink1.*12\.5 %.*1 below 20 %.*Vulink2.*49 %/);
  assert.equal(await page.$eval(".monitor-grid", grid => getComputedStyle(grid).display), "grid");
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));

  async function publish(snapshot, expected) {
    await copyFile(join(root, `${snapshot}.json`), join(root, "incoming.json"));
    await rename(join(root, "incoming.json"), join(root, "water.json"));
    await page.evaluate(() => window.monitorTimers.forEach(callback => callback()));
    await page.waitForFunction((selector, state) =>
      document.querySelector(`${selector} .monitor-state`)?.textContent === state ||
      document.querySelector(".monitor-warning"), {}, pressure, expected);
    assert.deepEqual(await warnings(), []);
    return page.$eval(pressure, card => card.textContent);
  }

  assert.match(await publish("recovery", "healthy"), /Mean 1\.8 psi.*10 readings/);
  assert.equal((await page.$$(`${pressure} circle`)).length, 20, "the trend retains the low readings");
  assert.match(await publish("gap", "unknown"), /1\.8 psi.*Outside the check window.*No mean/);
  const x = await page.$$eval(`${pressure} circle`, dots => dots.map(d => Number(d.getAttribute("cx"))));
  assert.equal(x.length, 20);
  assert.ok(x.every((v, i) => !i || v > x[i - 1]), "time increases left to right");
  assert.ok(x.at(-1) < 252, "ten minutes of missing readings stay blank at the right edge");
  assert.match(await publish("legacy", "alarm"), /Five-minute mean.*Mean 0\.3 psi/);
  assert.equal(await page.$(`${pressure} svg`), null, "legacy summary has no invented points");
  assert.equal(navigations, 1, "all updates rendered on the original page");
  assert.deepEqual(errors, []);
  console.log("PASS: all eight checks and pressure transitions rendered from generated monitor reports.");
} finally {
  await browser.close();
}
