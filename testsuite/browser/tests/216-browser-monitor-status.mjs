// SPDX-FileCopyrightText: 2026 Caspar Water Company
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { copyFile, readFile, rename } from "node:fs/promises";
import { join } from "node:path";
import puppeteer from "puppeteer";
import { pressureHandoff } from "./216-pressure-handoff.mjs";

const root = process.env.SITE_ROOT;
const base = process.env.BASE_URL;
const pressure = '.monitor-card[href="/pressure"]';
const last = JSON.parse(await readFile(join(root, "gap.json"), "utf8"));
const browser = await puppeteer.launch({
  headless: true,
  args: ["--no-sandbox", "--disable-setuid-sandbox", "--lang=en-US"],
});

let notification;
try {
  notification = await pressureHandoff(root, base);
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
  await page.goto(notification.link, { waitUntil: "domcontentloaded" });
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
  const shown = await page.$eval(`${pressure} time`, time => ({
    observed: time.dateTime, top: time.getBoundingClientRect().top,
  }));
  assert.equal(Date.parse(shown.observed), Date.parse(notification.observed),
    "the pressure tile and simulated SMS describe the same observation");
  assert.ok(shown.top >= 0 && shown.top < 720, "the SMS opens with pressure in view");
  assert.match(byPath["/chlorine"].text, /Rate 60 units\/hour.*phase = pumping: 30 min/);
  assert.equal(byPath["/chlorine"].plots[0].guides, 0);
  assert.match(byPath["/leak"].text, /0\.625.*Concern ≤ 0\.75/);
  assert.match(byPath["/ph"].text, /7\.25.*Threshold 6\.5/);
  assert.match(byPath["/septic"].text, /31 readings in 1 d/);
  assert.match(byPath["/battery"].text, /Vulink1.*12\.5 %.*1 below 20 %.*Vulink2.*49 %/);
  assert.equal(await page.$eval(".monitor-grid", grid => getComputedStyle(grid).display), "grid");
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));

  async function refresh(expected) {
    await page.evaluate(() => window.monitorTimers.forEach(callback => callback()));
    await page.waitForFunction((selector, state) =>
      document.querySelector(`${selector} .monitor-state`)?.textContent === state ||
      document.querySelector(".monitor-warning"), {}, pressure, expected);
    assert.deepEqual(await warnings(), []);
    return page.$eval(pressure, card => card.textContent);
  }

  await notification.recover();
  assert.match(await refresh("healthy"), /Mean 1\.8 psi.*10 readings/);
  assert.equal((await page.$$(`${pressure} circle`)).length, 20, "the trend retains the low readings");

  // Open the original message after recovery, without the first tab's in-memory report.
  const later = await browser.newPage();
  later.on("pageerror", error => errors.push(error.message));
  await later.setViewport({ width: 360, height: 720 });
  await later.evaluateOnNewDocument(now => { Date.now = () => now; },
    Date.parse(last.generated_at) + 2 * 60000);
  await later.goto(notification.link, { waitUntil: "domcontentloaded" });
  await later.waitForSelector(`${pressure} .monitor-state`);
  assert.match(await later.$eval(pressure, card => card.textContent), /healthy.*Mean 1\.8 psi/);
  assert.equal((await later.$$(`${pressure} circle`)).length, 20);
  await later.close();
  await page.bringToFront();

  async function publish(snapshot, expected) {
    await copyFile(join(root, `${snapshot}.json`), join(root, "incoming.json"));
    await rename(join(root, "incoming.json"), join(root, "status.json"));
    return refresh(expected);
  }

  assert.match(await publish("gap", "unknown"), /1\.8 psi.*Outside the check window.*No mean/);
  const x = await page.$$eval(`${pressure} circle`, dots => dots.map(d => Number(d.getAttribute("cx"))));
  assert.equal(x.length, 20);
  assert.ok(x.every((v, i) => !i || v > x[i - 1]), "time increases left to right");
  assert.ok(x.at(-1) < 252, "ten minutes of missing readings stay blank at the right edge");
  assert.match(await publish("legacy", "alarm"), /Five-minute mean.*Mean 0\.3 psi/);
  assert.equal(await page.$(`${pressure} svg`), null, "legacy summary has no invented points");
  assert.equal(navigations, 1, "all updates rendered on the original page");
  assert.deepEqual(errors, []);
  console.log("PASS: verified upload before simulated SMS, click-through, recovery and all eight checks.");
} finally {
  notification?.close();
  await browser.close();
}
