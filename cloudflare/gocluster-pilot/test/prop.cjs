// Spot-card clock and legacy strip against a simulated node. Only the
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
const fullBands = ["160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m"];
const golden = JSON.parse(readFileSync(path.join(__dirname, "../../../telnet/testdata/prop_clock.golden.json"), "utf8"));

// The peer answers each SHOW PROP ID request unless it is told to hold.
async function livePage(t, { prop = true, viewport = { width: 1400, height: 1000 }, bands, rules = [], hasTouch = false } = {}) {
  const page = await browser.newPage({ viewport, hasTouch });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.goto(site);
  if (bands) await page.clock.setFixedTime(new Date("2026-12-31T23:18:00Z"));
  await page.evaluate(async ({ prop, classes, bands, rules }) => {
    window.connect = timeouts => {
      const peer = window.peer = { sent: [], held: [], hold: false, reply: null, grid: "FN20", noise: "QUIET", revision: 0 };
      if (bands) {
        peer.body = () => ({
          v: 1, start: String(BigInt(Math.floor(Date.now() / 3600000)) * 3600000000000n), horizon: 24,
          bands: bands.map(band => ({ band, status: "ready", eff: "HMLUCHMLUCHMLUCHMLUCHMLU", rx: "M".repeat(24), tx: "L".repeat(24) })),
        });
        peer.reply = id => ["prop", id, peer.body()];
      }
      const session = new GCP.Session({
        timeouts,
        emit(event, data) { cluster.onSession(session, event, data); },
        parseYaml: JSON.parse,
        send(text) {
          if (text.startsWith("GET YAML CONFIG SCHEMA 7 ID ")) {
            const go = { include_beacons: "DEFAULT", allow_wwv: "DEFAULT", allow_wcy: "DEFAULT", allow_announce: "DEFAULT", allow_self: "DEFAULT", allow_toxic: "DEFAULT", rules };
            const reply = { schema_version: 7, revision: String(++peer.revision), request_id: text.split(" ").at(-1),
              configuration: { settings: { dialect: "go", grid: peer.grid, noise_class: peer.noise }, filters: { go } } };
            if (peer.failRead) {
              delete reply.configuration;
              reply.error = { code: "read_failed", message: "Profile read failed" };
            }
            const finish = () => session.onYaml(JSON.stringify(reply));
            if (peer.pauseRead) peer.finish = finish;
            else queueMicrotask(finish);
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
      peer.hello = supported => session.onHello(["hello", 1, { login: "TEST-1", ...(prop ? { prop: true } : {}),
        ...(supported ? { propClock: { v: 1, bands: supported } } : {}) }]);
      peer.hello(bands);
      return session;
    };
    window.connect();
    if (bands) await cluster.refreshConfig();
    set({ connectOpen: false });
  }, { prop, classes: CLASSES, bands, rules });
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

  await closeDrawer(page);
  await page.evaluate(() => { peer.reply = id => ["prop", id, { status: "ready", hours: [], rows: [] }]; });
  await select(page, "JA1AAA");
  await page.waitForFunction(() => peer.sent.length === 2 && !cluster.propBusy);
  await page.locator(".spot-dr .sd-hist").waitFor();
  assert.equal(await page.locator(".spot-dr .prop-clock, .spot-dr .prop").count(), 0);
  assert.equal(await page.evaluate(() => cluster.propCache.size), 0);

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

const face = page => page.locator(".spot-dr .prop-clock svg.pc-face");
const cell = (page, band, h) => face(page).locator(`path.pc-cell[data-band="${band}"][data-hour="${h}"]`);
const detail = page => page.locator(".spot-dr .pc-detail");
const sent = page => page.evaluate(() => peer.sent);
const clockSpot = (page, id, dxGrid, band = "20m", mode = "CW") => page.evaluate(({ id, dxGrid, band, mode }) => {
  set({ selSpot: { ...cluster.sample.find(s => s.dxCall === "JA1AAA"), id, dxGrid, band, mode }, drawer: "spot" });
}, { id, dxGrid, band, mode });

test("the Go wire golden keeps midnight missing, 01 closed and 23 directional, without caching a partial", async t => {
  const page = await livePage(t, { bands: ["160m", "20m"] });
  await page.evaluate(record => { peer.reply = id => [record[0], id, record[2]]; }, golden);
  await select(page, "JA1AAA");
  await face(page).waitFor();
  assert.match((await sent(page))[0], /^SHOW PROP FN42 ALL CW ID P-[0-9A-Z-]+$/);
  assert.equal(await face(page).locator(".pc-cell").count(), 48);
  const directions = page.locator(".prop-clock .seg button");
  assert.deepEqual(await directions.allTextContents(), ["Two-way", "I hear them", "They hear me"]);
  for (const [i, classes] of [["high", "closed"], ["medium", "low"], ["low", "unlikely"]].entries()) {
    await directions.nth(i).click();
    for (const [h, label] of [[23, classes[0]], [0, "insufficient"], [1, classes[1]]]) {
      await cell(page, "20m", h).and(page.locator(".p-" + label)).waitFor();
    }
  }
  assert.equal((await sent(page)).length, 1);
  await face(page).focus();
  await page.keyboard.press("ArrowRight");
  assert.match(await detail(page).innerText(), /20m · 00–01 UTC/);
  assert.match(await detail(page).innerText(), /01-01 · Tomorrow/);
  assert.match(await detail(page).innerText(), /Not rated/);
  await page.keyboard.press("ArrowRight");
  assert.match(await detail(page).innerText(), /20m · 01–02 UTC/);
  assert.match(await detail(page).innerText(), /Poor/);
  await page.keyboard.press("ArrowRight");
  assert.match(await detail(page).innerText(), /Outside forecast/);
  await page.keyboard.press("Escape");
  assert.match(await detail(page).innerText(), /20m · 23–00 UTC/);
  await page.keyboard.press("ArrowDown");
  assert.match(await detail(page).innerText(), /Forecast busy/);
  await closeDrawer(page);
  await select(page, "JA1AAA");
  await face(page).waitFor();
  assert.equal((await sent(page)).length, 2);
});

test("all ten physical rings survive a 20m-only filter and band focus, alongside existing actions at 320px", async t => {
  const page = await livePage(t, { bands: [...fullBands].reverse(), rules: [{ slot: 1, action: "pass", expr: "BAND=20M" }],
    viewport: { width: 320, height: 720 } });
  await page.evaluate(() => set({ focusBand: "20m" }));
  await select(page, "JA1AAA");
  await face(page).waitFor();
  const geometry = await face(page).evaluate(svg => {
    const { x, y, width, height } = svg.viewBox.baseVal;
    const cx = x + width / 2, cy = y + height / 2;
    const paths = [...svg.querySelectorAll("path.pc-cell")];
    const centre = p => {
      const rect = p.getBBox();
      return [rect.x + rect.width / 2 - cx, rect.y + rect.height / 2 - cy];
    };
    const radii = paths.filter(p => p.dataset.hour === "12").map(p => [p.dataset.band, Math.hypot(...centre(p))]);
    const quadrants = [0, 6, 12, 18].map(h => centre(paths.find(p => p.dataset.hour === String(h))));
    const drawer = svg.closest(".dr-scroll");
    return { unique: new Set(paths.map(p => p.dataset.band + "/" + p.dataset.hour)).size,
      order: radii.sort((a, b) => a[1] - b[1]).map(r => r[0]), quadrants, overflow: drawer.scrollWidth - drawer.clientWidth };
  });
  assert.equal(geometry.unique, 240);
  assert.deepEqual(geometry.order, fullBands);
  for (const [i, [x, y]] of geometry.quadrants.entries()) {
    assert.ok([-y, x, y, -x][i] > 0.95 * Math.hypot(x, y), "00 at top, moving clockwise");
  }
  assert.equal(geometry.overflow, 0);
  await face(page).focus();
  await page.keyboard.press("ArrowUp");
  assert.match(await detail(page).innerText(), /17\s*m/);
  await cell(page, "160m", 0).hover();
  assert.match(await detail(page).innerText(), /160m · 00–01 UTC/);
  await cell(page, "160m", 23).click();
  assert.match(await detail(page).innerText(), /160m · 23–00 UTC/);
  const drawer = page.locator(".spot-dr");
  const visible = (await drawer.innerText()).toLowerCase();
  for (const text of ["LOCAL DEMO ONE", "Heard by", "Source", "Grid", "Other reports you received", "Hide JA1AAA", "SH DX JA1AAA 10"]) {
    assert.ok(visible.includes(text.toLowerCase()), text);
  }
  await drawer.getByRole("button", { name: "Watch", exact: true }).click();
  await drawer.getByRole("button", { name: "Unwatch", exact: true }).click();
  assert.equal((await sent(page)).length, 1);
});

test("clock cells use the Path fills and edges in all themes and retain text under forced colours", async t => {
  const page = await livePage(t, { bands: fullBands });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await select(page, "JA1AAA");
  await face(page).waitFor();
  for (const ui of ["light", "dark"]) for (const contrast of ["normal", "high"]) {
    const differences = await page.evaluate(({ ui, contrast }) => {
      Object.assign(document.documentElement.dataset, { ui, contrast });
      return ["high", "medium", "low", "unlikely", "closed"].filter(name => {
        const cell = getComputedStyle(document.querySelector(".pc-cell.p-" + name));
        const swatch = getComputedStyle(document.querySelector(".pc-legend .sw.p-" + name));
        return cell.fill !== swatch.backgroundColor || cell.stroke !== swatch.borderColor ||
          (cell.strokeDasharray !== "none") !== (name === "closed");
      });
    }, { ui, contrast });
    assert.deepEqual(differences, [], ui + " " + contrast);
  }
  await page.emulateMedia({ forcedColors: "active" });
  const shapes = await page.locator(".pc-legend .sw").evaluateAll(elements => elements.map(el => {
    const s = getComputedStyle(el);
    return [s.backgroundColor, s.borderStyle, s.borderWidth].join("/");
  }));
  assert.equal(new Set(shapes).size, 6);
  await face(page).focus();
  await page.keyboard.press("ArrowRight");
  assert.match(await detail(page).innerText(), /Favorable/);
  await page.keyboard.press("ArrowRight");
  assert.match(await detail(page).innerText(), /Workable/);
});

test("cache spans bands for one mode and target, never an unsupported spot, grid change, noise change or weather expiry", async t => {
  const page = await livePage(t, { bands: ["20m", "160m"] });
  await select(page, "VK2BBB");
  await page.locator(".spot-dr .sd-hist").waitFor();
  assert.deepEqual(await sent(page), []);
  for (const [id, band, mode, count] of [[100, "20m", "CW", 1], [101, "160m", "CW", 1], [102, "160m", "FT8", 2]]) {
    await clockSpot(page, id, "FN42", band, mode);
    await face(page).waitFor();
    assert.equal((await sent(page)).length, count);
    await closeDrawer(page);
  }
  assert.match((await sent(page))[1], / ALL FT8 ID /);
  for (const [field, value] of [["grid", "FN21"], ["noise", "URBAN"]]) {
    await page.evaluate(async ([field, value]) => { peer[field] = value; await cluster.refreshConfig(); }, [field, value]);
    await select(page, "JA1AAA");
    await face(page).waitFor();
    await closeDrawer(page);
  }
  assert.equal((await sent(page)).length, 4);
  await page.clock.setFixedTime(new Date("2026-12-31T23:30:00Z"));
  await select(page, "JA1AAA");
  await face(page).waitFor();
  assert.equal((await sent(page)).length, 5);
});

test("a cached selection overtakes the queue and a retired answer cannot repaint the clock", async t => {
  const page = await livePage(t, { bands: fullBands });
  await clockSpot(page, 100, "FN42");
  await face(page).waitFor();
  await page.evaluate(() => { peer.hold = true; });
  await clockSpot(page, 101, "JN18");
  await page.waitForFunction(() => peer.held.length === 1);
  await clockSpot(page, 102, "JO22");
  await page.waitForFunction(() => !!cluster.propQueued);
  await clockSpot(page, 103, "FN42");
  await face(page).waitFor();
  await page.evaluate(() => {
    peer.reply = id => ["prop", id, null, { code: "unavailable" }];
    peer.held.shift()();
  });
  await page.waitForFunction(() => !cluster.propBusy);
  assert.deepEqual((await sent(page)).map(c => c.split(" ")[2]), ["FN42", "JN18"]);
  assert.ok(await face(page).isVisible());
});

test("a held forecast cannot repopulate a profile changed away and back, or outlive its weather window in cache", async t => {
  const page = await livePage(t, { bands: fullBands });
  await page.evaluate(() => { peer.hold = true; });
  await select(page, "JA1AAA");
  await page.waitForFunction(() => peer.held.length === 1);
  await closeDrawer(page);
  await page.evaluate(async () => {
    peer.grid = "FN31";
    await cluster.refreshConfig();
    peer.grid = "FN20";
    await cluster.refreshConfig();
    peer.held.shift()();
  });
  await page.waitForFunction(() => !cluster.propBusy);
  await select(page, "JA1AAA");
  await page.waitForFunction(() => peer.held.length === 1);
  await page.clock.setFixedTime(new Date("2026-12-31T23:30:01Z"));
  await page.evaluate(() => { peer.hold = false; peer.held.shift()(); });
  await page.waitForFunction(() => !cluster.propBusy);
  await closeDrawer(page);
  await select(page, "JA1AAA");
  await face(page).waitFor();
  assert.equal((await sent(page)).length, 3);
});

test("an unsupported spot never substitutes CW for UNKNOWN or sends a request for 6m", async t => {
  const page = await livePage(t, { bands: fullBands });
  await page.evaluate(() => {
    peer.reply = id => ["prop", id, null, { code: "bad_mode", message: "Unsupported mode" }];
  });
  await clockSpot(page, 100, "JO22", "6m");
  await page.locator(".spot-dr .sd-hist").waitFor();
  await closeDrawer(page);
  await clockSpot(page, 101, "JO22", "20m", "UNKNOWN");
  await page.waitForFunction(() => peer.sent.length && !cluster.propBusy);
  assert.deepEqual((await sent(page)).map(line => line.split(" ID ")[0]), ["SHOW PROP JO22 ALL UNKNOWN"]);
  assert.equal(await face(page).count(), 0);
  assert.ok(await page.locator(".spot-dr .sd-hist").isVisible());
});

test("a failed profile read after a change suppresses the old forecast until confirmed", async t => {
  const page = await livePage(t, { bands: fullBands });
  await select(page, "JA1AAA");
  await face(page).waitFor();
  await page.evaluate(() => {
    peer.failRead = true;
    cluster.session.onJsonLine(JSON.stringify(["notice", "config-changed", "Grid updated"]));
  });
  await page.waitForFunction(() => cluster.cfgError);
  await face(page).waitFor({ state: "detached" });
  await page.evaluate(async () => { peer.failRead = false; peer.grid = "FN31"; await cluster.refreshConfig(); });
  await face(page).waitFor();
  assert.equal((await sent(page)).length, 2);
});

test("same socket renegotiation cannot use a profile read owned by the previous hello", async t => {
  const page = await livePage(t, { bands: fullBands });
  await select(page, "JA1AAA");
  await face(page).waitFor();
  await page.evaluate(schemas => {
    peer.pauseRead = true;
    cluster.refreshConfig().catch(() => {});
    const session = cluster.session;
    session.feed('["notice","json-off",""]\n');
    session.feed("JSON ON 1\n");
    peer.hello(["160m", "20m"]);
    for (const schema of schemas) session.feed(JSON.stringify(schema) + "\n");
    peer.body = () => ({ v: 1, start: "1798758000000000000", horizon: 24, bands: ["160m", "20m"].map(band =>
      ({ band, status: "ready", eff: "H".repeat(24), rx: "M".repeat(24), tx: "L".repeat(24) })) });
    peer.finish();
  }, capture.filter(record => record[0] === "schema"));
  await page.waitForFunction(() => peer.revision >= 3);
  assert.equal((await sent(page)).length, 1);
  assert.equal(await face(page).count(), 0);
  await page.evaluate(() => { peer.pauseRead = false; peer.finish(); });
  await face(page).waitFor();
  assert.equal(await face(page).locator(".pc-cell").count(), 48);
  assert.equal((await sent(page)).length, 2);
});

test("invalid windows, shapes and inconsistent rows leave the drawer usable without caching or falling back", async t => {
  const page = await livePage(t, { bands: fullBands });
  for (const fault of ["date", "duplicate", "class", "direction", "horizon", "old", "empty"]) {
    await page.evaluate(fault => {
      peer.reply = id => {
        const body = peer.body();
        if (fault === "date") body.start = "1798758000000000001";
        if (fault === "duplicate") body.bands[1].band = "160m";
        if (fault === "class") body.bands[0].eff = "?".repeat(24);
        if (fault === "direction") body.bands[1].tx = "-".repeat(24);
        if (fault === "horizon") body.horizon = 1;
        if (fault === "old") return ["prop", id, { hours: [{ h: 23, eff: "HIGH" }] }];
        if (fault === "empty") for (const row of body.bands) row.eff = row.rx = row.tx = "-".repeat(24);
        return ["prop", id, body];
      };
    }, fault);
    const count = (await sent(page)).length;
    await select(page, "JA1AAA");
    await page.waitForFunction(n => peer.sent.length > n && !cluster.propBusy, count);
    await page.locator(".spot-dr .sd-hist").waitFor();
    assert.equal(await face(page).count(), 0, fault);
    assert.equal(await strip(page).count(), 0, fault);
    assert.equal((await sent(page)).length, count + 1, fault);
    await closeDrawer(page);
  }
});

test("touch controls and an open snapshot follow UTC without polling or recycling yesterday", async t => {
  const page = await livePage(t, { bands: fullBands, hasTouch: true, viewport: { width: 320, height: 800 } });
  await select(page, "JA1AAA");
  await face(page).waitFor();
  await cell(page, "10m", 6).tap();
  assert.match(await detail(page).innerText(), /10m · 06–07 UTC/);
  await page.getByRole("button", { name: "Inner band" }).tap();
  await page.getByRole("button", { name: "Next hour" }).tap();
  assert.match(await detail(page).innerText(), /12m · 07–08 UTC/);
  await page.locator(".pc-step").getByText("Now").tap();
  await page.clock.setFixedTime(new Date("2026-12-31T23:30:00Z"));
  await page.getByText(/Earlier forecast/).waitFor();
  await page.clock.setFixedTime(new Date("2027-01-01T00:03:00Z"));
  await page.waitForFunction(() => document.querySelector(".pc-detail").innerText.includes("00–01 UTC"));
  assert.match(await detail(page).innerText(), /01-01 · Today/);
  await cell(page, "20m", 23).and(page.locator(".p-insufficient")).waitFor();
  await page.clock.setFixedTime(new Date("2027-01-01T23:01:00Z"));
  await page.getByText(/Forecast expired/).waitFor();
  assert.equal(await face(page).locator(".p-insufficient").count(), 240);
  assert.equal((await sent(page)).length, 1);
});

test("ready all-band cache is bounded and evicts the oldest target", async t => {
  const page = await livePage(t, { bands: fullBands });
  const result = await page.evaluate(async () => {
    const ask = n => cluster.prop({ dxGrid: "FN" + String(n).padStart(2, "0"), mode: "CW", band: "20m" });
    for (let n = 0; n < 65; n++) await ask(n);
    await ask(64);
    await ask(0);
    return [cluster.propCache.size, peer.sent.length, peer.sent.at(-1).split(" ")[2]];
  });
  assert.deepEqual(result, [64, 66, "FN00"]);
});
