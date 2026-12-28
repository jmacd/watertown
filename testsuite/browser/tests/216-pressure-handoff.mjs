// SPDX-FileCopyrightText: 2026 Caspar Water Company
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile, rename, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join } from "node:path";

// Experiment only. The monitor decides; the notifier never reclassifies readings.
async function handoff(bytes, previous, { upload, viewer, send }) {
  const report = JSON.parse(bytes);
  const check = report.checks.find(c => c.id === "pressure");
  assert.equal(report.pond, "water");
  assert.equal(check?.rule, "average-range");
  const sequence = report.transaction_sequence;
  const evaluated = Date.parse(report.generated_at);
  assert.ok(Number.isSafeInteger(sequence) && Number.isFinite(evaluated));
  if (sequence < previous.sequence ||
      (sequence === previous.sequence && evaluated < previous.evaluated)) {
    throw new Error("Out-of-order pressure report");
  }

  const next = { sequence, evaluated, open: previous.open };
  if (check.state === "unknown") return next;
  assert.ok(["healthy", "alarm"].includes(check.state));
  next.open = check.state === "alarm";
  if (next.open === previous.open) return next;

  await upload(bytes);
  const options = { cache: "no-store", redirect: "error", signal: AbortSignal.timeout(5000) };
  const page = await fetch(viewer, options);
  assert.equal(page.status, 200, "operator page unavailable");
  assert.match(await page.text(), /data-status-url="\/status\.json"/);
  const response = await fetch(new URL("/status.json", viewer), options);
  assert.equal(response.status, 200, "status unavailable");
  if (!bytes.equals(Buffer.from(await response.arrayBuffer()))) {
    throw new Error("Operator still sees a different report");
  }
  if (next.open) {
    await send(`${check.label} alarm: mean ${check.average} ${check.unit} ` +
      `(range ${check.lower_bound}-${check.upper_bound} ${check.unit}). ` +
      `Last reading ${check.observed_end}. ${viewer}`);
  }
  return next;
}

// The upload endpoint and the operator's static host have different URLs.
// Only the latter is allowed to confirm publication.
export async function pressureHandoff(root, base) {
  const viewer = new URL("/index.html", base).href;
  const messages = [];
  let uploads = 0;
  let fault;
  const receiver = createServer(async (req, res) => {
    if (req.method !== "PUT" || req.url !== "/status.json") return res.writeHead(404).end();
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const bytes = Buffer.concat(chunks);
      uploads++;
      if (fault === "offline") return res.writeHead(503).end();
      if (fault !== "stale") {
        const pending = join(root, "incoming.json");
        await writeFile(pending, bytes);
        await rename(pending, join(root, "status.json"));
      }
      res.writeHead(204).end();
    } catch (error) {
      res.writeHead(500).end(error.message);
    }
  });
  receiver.listen(0, "127.0.0.1");
  await once(receiver, "listening");
  const url = `http://127.0.0.1:${receiver.address().port}/status.json`;
  const transport = {
    viewer,
    async upload(bytes) {
      const response = await fetch(url, {
        method: "PUT", body: bytes, headers: { "Content-Type": "application/json" },
        signal: AbortSignal.timeout(5000),
      });
      if (!response.ok) throw new Error(`Upload HTTP ${response.status}: ${await response.text()}`);
    },
    send: text => messages.push(text),
  };
  let state = { sequence: -1, evaluated: 0, open: false };
  async function deliver(name) {
    state = await handoff(await readFile(join(root, `${name}.json`)), state, transport);
  }
  try {
    await deliver("quiet");
    assert.equal(uploads, 0);
    fault = "offline";
    await assert.rejects(deliver("alarm"), /Upload HTTP 503/);
    fault = "stale";
    await assert.rejects(deliver("alarm"), /different report/);
    assert.equal(messages.length, 0, "a successful PUT alone cannot release an SMS");
    fault = undefined;
    await deliver("alarm");
    assert.equal(messages.length, 1);
    assert.match(messages[0], /^System pressure alarm: mean 0\.3 psi \(range 0\.5-2\.2 psi\)/);
    const [, observed, link] = messages[0].match(/Last reading (\S+)\. (\S+)$/);
    assert.equal(link, viewer);
    console.log(`Simulated SMS: ${messages[0]}`);
    return {
      link,
      observed,
      async recover() {
        const before = uploads;
        await deliver("alarm");
        await deliver("still-low");
        await deliver("interrupted");
        assert.ok(state.open, "missing readings must not clear the alarm");
        assert.equal(uploads, before, "repeated evaluations do not publish again");
        await deliver("recovery");
        assert.equal(state.open, false);
        await assert.rejects(deliver("alarm"), /Out-of-order/);
        assert.equal(uploads, before + 1, "only recovery should replace the published alarm");
        assert.equal(messages.length, 1, "only the alarm transition sends SMS");
      },
      close: () => receiver.close(),
    };
  } catch (error) {
    receiver.close();
    throw error;
  }
}
