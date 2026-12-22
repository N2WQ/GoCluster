// The bundled replay, played through the console's own button (ADR-0452).
const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const { before, after, test } = require("node:test");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright-core");

const site = path.join(__dirname, "../site");
const records = readFileSync(path.join(site, "replay/session.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
const schema = name => records.find(r => r[0] === "schema" && r[1] === name)[3];
const at = (name, field) => schema(name).indexOf(field);
const spots = records.filter(r => r[0] === "s"), history = records.filter(r => r[0] === "h");
const START = Date.parse("2027-03-01T09:00:30Z");
let browser;

before(async () => { browser = await chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || undefined }); });
after(async () => { await browser?.close(); });

test("the capture is the generator's output and holds no ordinary callsign", () => {
  const run = spawnSync(process.execPath, [path.join(__dirname, "../scripts/generate-replay.mjs"), "--check"], { encoding: "utf8" });
  assert.equal(run.status, 0, run.stderr);
  for (const record of [...spots, ...history]) for (const end of ["dx", "de"]) {
    assert.match(record[at("s", end)][at("station", "call")], /^[A-Z0-9]{2,3}Q[R-U][A-Z](-#)?$/);
  }
  const values = field => new Set(spots.map(r => r[at("s", field)]));
  assert.equal(values("band").size, 11);
  assert.deepEqual([...values("path")].sort(), ["CLOSED", "HIGH", "INSUFFICIENT", "LOW", "MEDIUM", "UNLIKELY"]);
  assert.deepEqual([...values("conf")].sort(), ["?", "B", "C", "P", "S", "V"]);
  for (const mode of ["CW", "USB", "LSB", "FT8", "RTTY"]) assert.ok(values("mode").has(mode), mode);
});

test("Replay fills the list, band counts, Openings and bandmap, and Live keeps report times", async t => {
  const page = await browser.newPage({ viewport: { width: 1600, height: 1000 }, reducedMotion: "reduce" });
  t.after(() => page.close());
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.route("http://console.test/**", route => route.fulfill({ path: path.join(site, new URL(route.request().url()).pathname.replace(/^\/$/, "/index.html")) }));
  await page.clock.install({ time: START });
  await page.goto("http://console.test/");
  await page.getByRole("button", { name: /Replay the pilot capture/ }).click();
  await page.waitForFunction(() => cluster.replay);
  const banner = page.getByText(/^Replay of /);
  assert.match(await banner.innerText(), /^Replay of session\.jsonl: generated spots, not live\./);
  // 350 ms a record. A 40 s stop on the way shows the list aging.
  await page.clock.runFor(40000);
  assert.match(await page.locator(".stream .c-time").first().innerText(), /^[0-2]s$/);
  assert.ok(await page.locator(".stream .row.new-minute").count() >= 1, "no minute line");
  for (let i = 0; i < 12 && await page.evaluate(() => cluster.phase !== "replay-done"); i++) await page.clock.runFor(10000);
  await page.clock.runFor(1500);
  assert.equal(await page.evaluate(() => cluster.phase), "replay-done");

  const want = {};
  for (const r of spots) want[r[at("s", "band")]] = (want[r[at("s", "band")]] || 0) + 1;
  const tiles = await page.locator(".bandstrip .bt").evaluateAll(list => list.map(el => [el.dataset.band || "All", el.innerText.replace(/\s+/g, " ")]));
  for (const [band, count] of Object.entries(want)) {
    assert.ok(tiles.find(([name]) => name === band)[1].split(" ").includes(String(count)), `${band} ${count}: ${JSON.stringify(tiles)}`);
  }
  await page.locator('.bandstrip .bt[data-band="40m"]').click();
  await page.clock.runFor(1500);
  assert.ok(await page.locator(".bm-rail .bm-vspot").count() > 5, "empty bandmap");
  assert.ok(await page.locator(".op-rail").innerText().then(text => /\d/.test(text)), "empty rail");
  await page.getByRole("link", { name: "Openings", exact: true }).click();
  await page.clock.runFor(1500);
  assert.ok(await page.locator(".op-table .cell:not([disabled])").count() > 30, "empty Openings");
  await page.getByRole("link", { name: "History", exact: true }).click();
  await page.clock.runFor(1500);
  assert.equal(await page.locator(".hist .row").count(), history.length);
  assert.match(await page.locator(".hist .c-time").first().innerText(), /^1[23]:\d\dZ$/, "history keeps its recorded time");

  // A file someone loads is their own recording.
  await page.evaluate(text => cluster.startReplay(text, "mine.jsonl"), records.map(r => JSON.stringify(r)).join("\n"));
  await page.clock.runFor(1500);
  assert.match(await banner.innerText(), /^Replay of mine\.jsonl: recorded data, not live\./);

  // The same page, now live: a report delayed at its source keeps its own time.
  const live = await page.evaluate(({ spot, headers }) => {
    cluster.stopReplay();
    const session = new GCP.Session({ emit(event, data) { cluster.onSession(session, event, data); }, parseYaml: JSON.parse, send() {} });
    session.state = cluster.mode = cluster.phase = "live";
    session.mode = "json";
    cluster.session = session;
    headers.forEach(record => session.onJsonLine(JSON.stringify(record)));
    const reported = Date.now() - 180000, record = [...spot];
    record[2] = String(BigInt(reported) * 1000000n);
    session.onJsonLine(JSON.stringify(record));
    cluster.flushSpots();
    const s = S.spots.at(-1);
    return [s.t - reported, s.receivedAt - reported];
  }, { spot: spots[0], headers: records.filter(r => r[0] === "schema") });
  assert.deepEqual(live, [0, 180000]);
  assert.deepEqual(errors, []);
});

test("a Replay spot still waiting to be shown does not reach a Live session", async t => {
  const page = await browser.newPage({ viewport: { width: 1600, height: 1000 } });
  t.after(() => page.close());
  await page.route("http://console.test/**", route => route.fulfill({ path: path.join(site, new URL(route.request().url()).pathname.replace(/^\/$/, "/index.html")) }));
  await page.clock.install({ time: START });
  await page.goto("http://console.test/");
  await page.getByRole("button", { name: /Replay the pilot capture/ }).click();
  await page.waitForFunction(() => cluster.replay);
  for (let i = 0; i < 200 && !await page.evaluate(() => cluster.spotBuf.length); i++) await page.clock.runFor(50);
  assert.equal(await page.evaluate(() => {
    const waiting = cluster.spotBuf.length;
    cluster.connectLive("K1ABC-9");
    return waiting;
  }), 1);
  await page.clock.runFor(1000);
  assert.deepEqual(await page.evaluate(() => [cluster.mode, S.spots.length, cluster.sample.length]), ["live", 0, 0]);
  // Retry, as offered by an expired sign-in's banner, is another way back to Live.
  await page.evaluate(async () => cluster.startReplay(await (await fetch("replay/session.jsonl")).text(), "again"));
  for (let i = 0; i < 200 && await page.evaluate(() => S.spots.length < 3); i++) await page.clock.runFor(50);
  assert.deepEqual(await page.evaluate(() => {
    const shown = S.spots.length;
    cluster.disconnect();
    cluster.retryNow();
    return [shown >= 3, cluster.mode, S.spots.length, cluster.sample.length, cluster.spotBuf.length];
  }), [true, "live", 0, 0, 0]);
});
