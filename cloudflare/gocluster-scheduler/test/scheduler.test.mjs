import test from "node:test";
import assert from "node:assert/strict";
import { generateKeyPairSync, verify } from "node:crypto";
import { readFileSync } from "node:fs";
import worker from "../src/worker.mjs";

const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
const env = {
  APP_ID: "12", INSTALLATION_ID: "34",
  APP_KEY_PKCS8: privateKey.export({ type: "pkcs8", format: "der" }).toString("base64"),
};
const slot = Date.parse("2026-12-16T08:30:00Z");
const event = { scheduledTime: slot, cron: "30 8-23 * * *" };
const json = (data, status = 200) => Response.json(data, { status });
const token = () => json({ token: "test-secret" }, 201);
const accepted = () => json({ workflow_run_id: 123 });

function setup(t, replies) {
  const calls = [];
  const logs = [];
  t.mock.method(Date, "now", () => slot);
  t.mock.method(console, "log", (...args) => logs.push(args));
  t.mock.method(globalThis, "fetch", async (url, init) => {
    calls.push([url, init]);
    return replies.shift()();
  });
  return { calls, logs };
}

test("scheduled only, pinned target and independently verifiable JWT", async t => {
  const config = readFileSync(new URL("../wrangler.toml", import.meta.url), "utf8");
  assert.ok(config.includes('crons = ["30 8-23 * * *"]'));
  assert.match(config, /workers_dev = false/);
  assert.match(config, /preview_urls = false/);
  assert.deepEqual(Object.keys(worker), ["scheduled"]);
  const timeout = t.mock.method(AbortSignal, "timeout");
  const { calls, logs } = setup(t, [token, accepted, token, accepted]);
  // GitHub serializes these separate requests and owns the daily limit.
  for (let i = 0; i < 2; i++) await worker.scheduled(event, env);
  assert.equal(calls.length, 4);
  assert.deepEqual(timeout.mock.calls.map(c => c.arguments[0]), [10000, 10000, 10000, 10000]);
  for (const [i, [, init]] of calls.entries()) {
    assert.equal(init.signal, timeout.mock.calls[i].result);
    assert.equal(init.method, "POST");
    assert.equal(init.redirect, "manual");
    assert.ok(init.signal instanceof AbortSignal);
  }
  const [[url, auth], [target, dispatch]] = calls;
  assert.equal(url, "https://api.github.com/app/installations/34/access_tokens");
  assert.deepEqual(JSON.parse(auth.body), { repositories: ["GoCluster"], permissions: { actions: "write" } });
  const [header, claims, sig] = auth.headers.Authorization.slice(7).split(".");
  const decode = s => JSON.parse(Buffer.from(s, "base64url"));
  assert.deepEqual(decode(header), { alg: "RS256", typ: "JWT" });
  assert.deepEqual(decode(claims), { iss: "12", iat: slot / 1000 - 60, exp: slot / 1000 + 300 });
  assert.ok(verify("RSA-SHA256", Buffer.from(header + "." + claims), publicKey, Buffer.from(sig, "base64url")));
  assert.equal(target, "https://api.github.com/repos/N2WQ/GoCluster/actions/workflows/release.yml/dispatches");
  assert.equal(dispatch.headers.Authorization, "Bearer test-secret");
  assert.deepEqual(JSON.parse(dispatch.body), { ref: "main", inputs: { slot: "2026-12-16T08:30:00.000Z" } });
  assert.deepEqual(logs, Array(2).fill(["Release check requested", "2026-12-16T08:30:00.000Z", 123]));
});

test("Cloudflare schedules within minute 30 but GitHub receives the minute boundary", async t => {
  const { calls } = setup(t, [token, accepted, token, accepted]);
  const start = Date.parse("2026-12-16T17:30:00Z");
  for (const offset of [49000, 59999]) {
    Date.now.mock.mockImplementation(() => start + offset);
    await worker.scheduled({ ...event, scheduledTime: start + offset }, env);
    assert.equal(JSON.parse(calls.at(-1)[1].body).inputs.slot, "2026-12-16T17:30:00.000Z");
  }
  for (const offset of [-1, 60000, 3600000]) {
    Date.now.mock.mockImplementation(() => start + offset);
    const scheduledTime = start + (offset === 3600000 ? 49000 : offset);
    await assert.rejects(worker.scheduled({ ...event, scheduledTime }, env), /expired/);
  }
  assert.equal(calls.length, 4);
});

test("invalid configuration or stale time cannot dispatch", async t => {
  const { calls } = setup(t, []);
  for (const patch of [{ cron: "*" }, ...[-3600000, 1, 3600000].map(n => ({ scheduledTime: slot + n }))]) {
    await assert.rejects(worker.scheduled({ ...event, ...patch }, env), /expired/);
  }
  for (const patch of [{ APP_ID: "" }, { INSTALLATION_ID: "../" }, { APP_KEY_PKCS8: "bad" }]) {
    await assert.rejects(worker.scheduled(event, { ...env, ...patch }), /authentication failed/);
  }
  Date.now.mock.mockImplementation(() => slot - 3600000);
  await assert.rejects(worker.scheduled({ ...event, scheduledTime: slot - 3600000 }, env), /expired/);
  assert.equal(calls.length, 0);
});

for (const stalled of [1, 2]) {
  test("deadline aborts request " + stalled, { timeout: 2000 }, async t => {
    const deadlines = [];
    t.mock.method(AbortSignal, "timeout", ms => {
      const controller = new AbortController();
      deadlines.push({ controller, ms });
      return controller.signal;
    });
    const fetchMock = t.mock.method(globalThis, "fetch", async (_, init) => {
      if (deadlines.length < stalled) return token();
      return new Promise((resolve, reject) => {
        const fallback = setTimeout(() => resolve(stalled === 1 ? token() : accepted()), 500);
        init.signal.addEventListener("abort", () => {
          clearTimeout(fallback);
          reject(new Error("test-secret"));
        }, { once: true });
        deadlines[stalled - 1].controller.abort();
      });
    });
    t.mock.method(Date, "now", () => slot);
    await assert.rejects(worker.scheduled(event, env), stalled === 1 ? /authentication failed/ : /dispatch unconfirmed/);
    assert.deepEqual(deadlines.map(d => d.ms), Array(stalled).fill(10000));
    assert.equal(fetchMock.mock.callCount(), stalled);
    assert.equal(fetchMock.mock.calls[stalled - 1].arguments[1].signal, deadlines[stalled - 1].controller.signal);
  });
}

test("recheck time after authentication", async t => {
  const { calls } = setup(t, [() => {
    Date.now.mock.mockImplementation(() => slot + 3600000);
    return token();
  }]);
  await assert.rejects(worker.scheduled(event, env), /slot expired/);
  assert.equal(calls.length, 1);
});

for (const [name, replies] of [
  ["redirect", [token, () => Response.redirect("https://example.org")]],
  ["denied", [() => json("test-secret", 403)]],
  ["missing token", [() => json({}, 201)]],
  ["throttled", [token, () => json("test-secret", 429)]],
  ["timeout after dispatch", [token, () => { throw new DOMException("test-secret", "TimeoutError"); }]],
  ["oversize", [token, () => json({ workflow_run_id: 1, extra: "x".repeat(16384) })]],
  ["malformed reply", [token, () => new Response("test-secret")]],
  ["no run ID", [token, () => json({})]],
]) {
  test(name + " is sanitized and never retried", async t => {
    const { calls, logs } = setup(t, [...replies]);
    await assert.rejects(worker.scheduled(event, env), err => {
      assert.doesNotMatch(err.stack, /test-secret/);
      return err.message.endsWith(replies.length === 1 ? "authentication failed" : "dispatch unconfirmed");
    });
    assert.equal(calls.length, replies.length);
    assert.deepEqual(logs, []);
  });
}
