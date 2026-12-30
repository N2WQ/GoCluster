// Spot-card 24-hour outlook against a simulated node (ADR-0427). Only the
// network peer is simulated; the shipped page, session and drawer run as is.
const assert = require("node:assert/strict");
const { before, after, test } = require("node:test");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

const site = pathToFileURL(path.resolve(__dirname, "../site/index.html")).href;
const capture = readFileSync(path.join(__dirname, "fixtures/session.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
let browser;

before(async () => {
  browser = await chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || undefined });
});
after(async () => { await browser?.close(); });

const CLASSES = ["HIGH", "MEDIUM", "LOW", "UNLIKELY", "CLOSED"];

// The peer answers each SHOW PROP ID request unless it is told to hold.
async function livePage(t, { prop = true, viewport = { width: 1400, height: 1000 } } = {}) {
  const page = await browser.newPage({ viewport });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.goto(site);
  await page.evaluate(({ prop, classes }) => {
    window.connect = timeouts => {
      const peer = window.peer = { sent: [], held: [], hold: false, reply: null, grid: "FN20", revision: 0 };
      const session = new GCP.Session({
        timeouts,
        emit(event, data) { cluster.onSession(session, event, data); },
        parseYaml: JSON.parse,
        send(text) {
          if (text.startsWith("GET YAML CONFIG SCHEMA 7 ID ")) {
            const go = { include_beacons: "DEFAULT", allow_wwv: "DEFAULT", allow_wcy: "DEFAULT", allow_announce: "DEFAULT", allow_self: "DEFAULT", allow_toxic: "DEFAULT", rules: [] };
            const reply = { schema_version: 7, revision: String(++peer.revision), request_id: text.split(" ").at(-1),
              configuration: { settings: { dialect: "go", grid: peer.grid, noise_class: "QUIET" }, filters: { go } } };
            queueMicrotask(() => session.onYaml(JSON.stringify(reply)));
            return;
          }
          if (!text.startsWith("SHOW PROP ")) return;
          // The node uppercases human command lines before parsing them.
          const words = text.toUpperCase().split(" ");
          peer.sent.push(words.join(" "));
          const id = words.at(-1), [target, band, mode] = words.slice(2, -2);
          const answer = () => {
            const record = peer.reply ? peer.reply(id, target, band, mode) : ["prop", id, {
              target, grid: target.length >= 4 ? target.slice(0, 4) : "FN31", source: "grid", userGrid: "FN20", noise: "QUIET",
              band: band.toLowerCase(), mode, engine: "propprior", start: "1", status: "ready",
              hours: Array.from({ length: 24 }, (_, i) => ({ h: (13 + i) % 24, eff: classes[i % 5], rx: classes[(i + 1) % 5], tx: classes[(i + 2) % 5] })),
            }];
            session.onJsonLine(JSON.stringify(record));
          };
          if (peer.hold) peer.held.push(answer); else queueMicrotask(answer);
        },
      });
      session.state = cluster.mode = cluster.phase = "live";
      session.mode = "json";
      cluster.session = session;
      cluster.loginCall = "TEST-1";
      session.onHello(["hello", 1, { login: "TEST-1", ...(prop ? { prop: true } : {}) }]);
      return session;
    };
    window.connect();
    set({ connectOpen: false });
  }, { prop, classes: CLASSES });
  await feedSpots(page);
  return page;
}

async function feedSpots(page) {
  await page.evaluate(records => {
    const feed = record => cluster.session.feed(JSON.stringify(record) + "\n");
    records.filter(record => record[0] === "schema").forEach(feed);
    const sample = records.find(record => record[0] === "s");
    for (const [index, [call, band, freq, mode = "CW"]] of [
      ["JA1AAA", "20m", 14025], ["VK2BBB", "40m", 7025], ["ZS6CCC", "15m", 21025], ["DL1DDD", "160m", 1840, "FT8"],
    ].entries()) {
      const record = [...sample];
      record[1] = index + 1;
      record[2] = String(BigInt(Date.now() - 1000 * index) * 1_000_000n);
      record[3] = freq;
      record[5] = band;
      record[6] = mode;
      record[18] = [call, ...sample[18].slice(1)];
      feed(record);
    }
  }, capture);
  await page.waitForFunction(() => !cluster.spotTimer && cluster.sample.length >= 4);
}

const closeDrawer = async page => {
  await page.evaluate(() => set({ selSpot: null, drawer: null }));
  await page.locator(".spot-dr").waitFor({ state: "detached" });
};
const select = (page, call) => page.evaluate(call => set({ selSpot: cluster.sample.find(s => s.dxCall === call), drawer: "spot" }), call);
const strip = page => page.locator(".spot-dr .prop[aria-label='Next 24 hours']");
const cells = page => page.locator(".spot-dr .prop .ph");

test("an advertised node fills the 24-hour strip with classes, labels and tooltips", async t => {
  const page = await livePage(t);
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  assert.equal(await cells(page).count(), 24);
  const sent = await page.evaluate(() => peer.sent);
  assert.equal(sent.length, 1);
  assert.match(sent[0], /^SHOW PROP \S+ 20M CW ID P-[0-9A-Z-]+$/);
  const classes = await cells(page).evaluateAll(list => list.map(c => c.className));
  assert.deepEqual(classes.slice(0, 6), ["ph p-high", "ph p-medium", "ph p-low", "ph p-unlikely", "ph p-closed", "ph p-high"]);
  const labels = await cells(page).evaluateAll(list => list.map(c => c.textContent.trim()));
  assert.deepEqual(labels.filter(Boolean), ["13", "16", "19", "22", "01", "04", "07", "10"]);
  assert.equal(await cells(page).nth(1).getAttribute("title"), "14Z Workable · you hear them Weak · they hear you Poor");
  assert.match(await strip(page).innerText(), /Next 24 hours on 20m CW/);
});

test("a 160m FT8 card requests its own band and shows the hourly outlook", async t => {
  const page = await livePage(t);
  await select(page, "DL1DDD");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  assert.match(await page.evaluate(() => peer.sent[0]), /^SHOW PROP \S+ 160M FT8 ID P-[0-9A-Z-]+$/);
  assert.match(await strip(page).innerText(), /Next 24 hours on 160m FT8/);
  assert.equal(await cells(page).count(), 24);
});

test("strip cells follow the path ramp: 3:1 shapes, dashed hollow Closed, dotted Not rated and no red, in all four themes", async t => {
  const page = await livePage(t);
  await page.emulateMedia({ reducedMotion: "reduce" });
  const all = [...CLASSES, "INSUFFICIENT"];
  await page.evaluate(all => {
    peer.reply = (id, target, band, mode) => ["prop", id, {
      target, grid: "FN31", source: "grid", userGrid: "FN20", noise: "QUIET", band: band.toLowerCase(), mode,
      engine: "propprior", start: "1", status: "ready",
      hours: Array.from({ length: 24 }, (_, i) => ({ h: i, eff: all[i % 6], rx: all[i % 6], tx: all[i % 6] })),
    }];
  }, all);
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  for (const [ui, contrast] of [["light", "normal"], ["dark", "normal"], ["light", "high"], ["dark", "high"]]) {
    const out = await page.evaluate(({ ui, contrast }) => {
      document.documentElement.dataset.ui = ui;
      document.documentElement.dataset.contrast = contrast;
      const parse = str => { const m = str.match(/rgba?\(([\d.]+),\s*([\d.]+),\s*([\d.]+)(?:,\s*([\d.]+))?\)/); return [+m[1], +m[2], +m[3], m[4] === undefined ? 1 : +m[4]]; };
      const blend = (fg, bg) => [0, 1, 2].map(i => fg[i] * fg[3] + bg[i] * (1 - fg[3])).concat(1);
      const lum = c => { const ch = c.slice(0, 3).map(v => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }); return 0.2126 * ch[0] + 0.7152 * ch[1] + 0.0722 * ch[2]; };
      const cr = (a, b) => (Math.max(lum(a), lum(b)) + 0.05) / (Math.min(lum(a), lum(b)) + 0.05);
      const red = c => {
        const [r, g, b] = c.slice(0, 3).map(v => v / 255), max = Math.max(r, g, b), min = Math.min(r, g, b), l = (max + min) / 2, d = max - min;
        if (!d || l <= 0.08 || l >= 0.92) return false;
        let h = max === r ? ((g - b) / d) % 6 : max === g ? (b - r) / d + 2 : (r - g) / d + 4;
        h = (h * 60 + 360) % 360;
        return d / (1 - Math.abs(2 * l - 1)) > 0.25 && (h >= 345 || h <= 15);
      };
      let host = document.querySelector(".spot-dr .prop");
      while (parse(getComputedStyle(host).backgroundColor)[3] < 1) host = host.parentElement;
      const bg = parse(getComputedStyle(host).backgroundColor);
      const res = [];
      const cell = c => getComputedStyle(document.querySelector(`.spot-dr .prop .ph.p-${c} i`));
      for (const c of ["high", "medium", "low", "unlikely", "closed"]) {
        const s = cell(c), fill = blend(parse(s.backgroundColor), bg), edge = blend(parse(s.borderTopColor), bg);
        if (Math.max(cr(fill, bg), cr(edge, bg)) < 3) res.push(`shape:${c}`);
        if (c !== "closed" && (red(fill) || red(edge))) res.push(`red:${c}`);
      }
      const closed = cell("closed"), unrated = cell("insufficient");
      if (parse(closed.backgroundColor)[3] !== 0 || closed.borderTopStyle !== "dashed") res.push("closed");
      if (unrated.borderTopStyle !== "dotted" || unrated.borderTopColor === closed.borderTopColor) res.push("unrated");
      return res;
    }, { ui, contrast });
    assert.deepEqual(out, [], `Strip in ${ui} ${contrast}`);
  }
});

test("reopening uses the cache and a reconnect clears it", async t => {
  const page = await livePage(t);
  // Keep both selections in the same half-hour weather window.
  await page.clock.setFixedTime(new Date());
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  await closeDrawer(page);
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  assert.equal(await page.evaluate(() => peer.sent.length), 1);
  await page.evaluate(() => {
    const old = cluster.session; cluster.session = null; old.close("test reconnect"); cluster.clearConnectionViews();
    window.connect();
  });
  await closeDrawer(page);
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  assert.equal(await page.evaluate(() => peer.sent.length), 1, "the new connection asked again");
});

test("a grid change empties the cache, even for a reply already in flight", async t => {
  const page = await livePage(t);
  // Expiry at :00 or :30 would also invalidate the unchanged-grid hit.
  await page.clock.setFixedTime(new Date());
  await page.evaluate(() => cluster.refreshConfig());
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  await closeDrawer(page);
  await page.evaluate(() => { peer.hold = true; });
  await select(page, "VK2BBB");
  await page.waitForFunction(() => peer.held.length === 1);
  await page.evaluate(async () => { peer.grid = "FN31"; await cluster.refreshConfig(); peer.hold = false; peer.held.shift()(); });
  await closeDrawer(page);
  for (const call of ["VK2BBB", "JA1AAA"]) {
    await select(page, call);
    await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
    await closeDrawer(page);
  }
  assert.deepEqual(await page.evaluate(() => peer.sent.map(s => s.split(" ")[3])), ["20M", "40M", "40M", "20M"]);
  // Unchanged settings keep the cache.
  await page.evaluate(() => cluster.refreshConfig());
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  assert.equal(await page.evaluate(() => peer.sent.length), 4);
});

test("one request is in flight, only the newest waiting selection is sent, late replies are ignored", async t => {
  const page = await livePage(t);
  await page.evaluate(() => { peer.hold = true; });
  await select(page, "JA1AAA");
  await page.locator(".spot-dr .prop[aria-busy='true']").waitFor();
  await select(page, "VK2BBB");
  await select(page, "ZS6CCC");
  assert.deepEqual(await page.evaluate(() => peer.sent.map(s => s.split(" ")[3])), ["20M"]);
  const firstId = await page.evaluate(() => peer.sent[0].split(" ").at(-1));
  await page.evaluate(() => { peer.hold = false; peer.held.shift()(); });
  await page.waitForFunction(() => peer.sent.length === 2);
  assert.equal(await page.evaluate(() => peer.sent[1].split(" ")[3]), "15M");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  assert.match(await strip(page).innerText(), /15m CW/);
  // A duplicate reply for the finished request changes nothing.
  await page.evaluate(id => cluster.session.onJsonLine(JSON.stringify(["prop", id, { band: "20m", mode: "CW", hours: [] }])), firstId);
  assert.match(await strip(page).innerText(), /15m CW/);
});

test("timeout, error records and an unadvertised node show no strip", async t => {
  const page = await livePage(t);
  await page.evaluate(() => { const old = cluster.session; old.close("t"); window.connect({ yaml: 200 }); peer.hold = true; });
  await select(page, "JA1AAA");
  await page.locator(".spot-dr .prop[aria-busy='true']").waitFor();
  await page.locator(".spot-dr .prop").waitFor({ state: "detached" });

  await page.evaluate(() => {
    const old = cluster.session; old.close("t"); cluster.clearConnectionViews(); window.connect();
    peer.reply = id => ["prop", id, null, { code: "bad_mode", message: "Unsupported mode" }];
  });
  await closeDrawer(page);
  await select(page, "VK2BBB");
  await page.waitForFunction(() => peer.sent.length === 1);
  await page.locator(".spot-dr .prop").waitFor({ state: "detached" });

  const old = await livePage(t, { prop: false });
  await select(old, "JA1AAA");
  await old.locator(".spot-dr").waitFor();
  assert.equal(await old.locator(".spot-dr .prop").count(), 0);
  assert.equal(await old.evaluate(() => peer.sent.length), 0);
});

test("a reconnect rejects the pending request and the strip fits a 320 px drawer", async t => {
  const page = await livePage(t, { viewport: { width: 320, height: 700 } });
  await page.evaluate(() => { peer.hold = true; });
  await select(page, "JA1AAA");
  await page.locator(".spot-dr .prop[aria-busy='true']").waitFor();
  const rejected = page.evaluate(() => new Promise(resolve => {
    cluster.session.pendingProp.values().next().value.reject = e => resolve(e.code);
  }));
  await page.evaluate(() => { const old = cluster.session; cluster.session = null; old.close("t"); cluster.clearConnectionViews(); });
  assert.equal(await rejected, "disconnected");
  await page.evaluate(() => window.connect());
  await closeDrawer(page);
  await select(page, "JA1AAA");
  await strip(page).and(page.locator(":not([aria-busy])")).waitFor();
  const fit = await page.evaluate(() => {
    const row = document.querySelector(".spot-dr .prop-row");
    return { scroll: row.scrollWidth, client: row.clientWidth };
  });
  assert.ok(fit.scroll <= fit.client, `strip overflows: ${JSON.stringify(fit)}`);
});
