const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { before, after, test } = require("node:test");
const { chromium } = require("playwright-core");

const site = path.resolve(__dirname, "../site");
const index = pathToFileURL(path.join(site, "index.html")).href;
const capture = readFileSync(path.join(__dirname, "fixtures/session.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
const short = { width: 844, height: 260 };
let browser;

before(async () => {
  browser = await chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || undefined });
});
after(async () => { await browser?.close(); });

const button = (scope, name) => scope.getByRole("button", { name, exact: true });
const view = (page, name) => page.getByRole("link", { name, exact: true });

async function openPage(t, viewport, touch = true, origin, clockTime) {
  const page = await browser.newPage({ viewport, isMobile: touch, hasTouch: touch });
  page.setDefaultTimeout(5000);
  t.after(() => page.close());
  if (origin) {
    // Context routing also intercepts the first navigation in a new tab.
    await page.context().route("**/*", route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (url.pathname === "/") return route.fulfill({ path: path.join(site, "index.html") });
      if (url.pathname === "/privacy.html" || url.pathname.startsWith("/assets/")) return route.fulfill({ path: path.join(site, url.pathname) });
      return route.abort();
    });
  }
  if (clockTime) await page.clock.install({ time: new Date(clockTime) });
  await page.goto(origin || index);
  await page.getByRole("dialog", { name: "Connect to GoCluster" }).waitFor();
  return page;
}

async function simulatedNode(page, count = 70, grid = "") {
  // Drive the shipped client with captured wire records and a local command sink.
  await page.evaluate(({ records, count, grid }) => {
    window.commands = [];
    window.profileGrid = grid;
    window.effectiveGrid = "";
    const feed = record => session.onJsonLine(JSON.stringify(record));
    const session = new GCP.Session({
      emit(event, data) { cluster.onSession(session, event, data); },
      parseYaml: JSON.parse,
      send(command) {
        window.commands.push(command);
        queueMicrotask(() => {
          if (command.startsWith("SH DX")) records.filter(record => ["hb", "h", "he"].includes(record[0])).forEach(feed);
          else if (command.startsWith("DX ")) feed(["text", "Spot queued."]);
          else if (command.startsWith("GET YAML")) session.onYaml(JSON.stringify({
            schema_version: 7, request_id: command.split(" ").at(-1), revision: "1",
            configuration: { settings: { dialect: "go", grid: window.profileGrid }, filters: { go: {
              include_beacons: "DEFAULT", allow_wwv: "DEFAULT", allow_wcy: "DEFAULT", allow_announce: "DEFAULT",
              allow_self: "DEFAULT", allow_toxic: "DEFAULT", rules: [{ slot: 1, action: "pass", expr: "MODE=CW" }],
            } } },
            status: { effective: { grid: window.effectiveGrid, grid_derived: !!window.effectiveGrid } },
          }));
        });
      },
    });
    session.state = cluster.mode = cluster.phase = "live";
    session.mode = "json";
    cluster.session = session;
    cluster.loginCall = "TEST-1";
    records.filter(record => record[0] === "schema").forEach(feed);
    cluster.refreshConfig();
    const sample = records.find(record => record[0] === "s");
    window.feedSpots = (first, last) => {
      for (let id = first; id <= last; id++) {
        const record = [...sample];
        record[1] = id;
        record[2] = String(BigInt(Date.now() - (last - id) * 1000) * 1000000n);
        record[18] = ["W1A" + String(id).padStart(2, "0"), ...sample[18].slice(1)];
        feed(record);
      }
    };
    window.feedSpots(1, count);
    set({ connectOpen: false });
  }, { records: capture, count, grid });
  await page.locator(".stream .row").first().waitFor();
}

const legacyReplacement = "Another login with your call. This session is being closed (multiple logins are not allowed).";

const protectedOrigin = "https://gocluster-pilot.n2wq-api.workers.dev";

async function controlledConnection(t, { origin = "https://ui.n2wq.com", form = false, response = "hang", startup = false } = {}) {
  // Install before navigation for startup tests so idle age ticks run
  // under the same clock as the simulated socket.
  const time = Date.parse("2026-11-24T00:00:00Z");
  const page = await openPage(t, { width: 1440, height: 900 }, false, origin, startup ? time : null);
  if (!startup) await page.clock.install({ time: new Date(time) });
  await page.clock.pauseAt(new Date(time + (startup ? 10000 : 1000)));
  await page.evaluate(({ schemas, form, response, startup }) => {
    window.sockets = [];
    window.probes = [];
    window.fetch = async input => {
      const url = new URL(input.url || input, location.href);
      if (url.href === location.origin + "/visitor-ip") return Response.json({ ipv4: null });
      window.probes.push(url.href);
      if (response === "hang") return new Promise(() => {});
      if (response === "redirect") return { type: "opaqueredirect", status: 0 };
      return new Response(null, { status: response });
    };
    Math.random = () => 0.5;
    if (!startup) cluster.deploy.startupHistory = 0;
    window.searches = [];
    class ControlledSocket {
      constructor() { this.readyState = 0; window.sockets.push(this); }
      open() { this.readyState = 1; this.onopen(); }
      message(data) { this.onmessage({ data }); }
      record(record) { this.message(JSON.stringify(record) + "\n"); }
      drop() { this.readyState = 3; this.onclose({ code: 1006, reason: "" }); }
      close(code, reason) {
        this.readyState = 3;
        queueMicrotask(() => this.onclose({ code, reason }));
      }
      send(text) {
        if (text.startsWith("SH DX")) searches.push(text);
        if (!text.startsWith("GET YAML CONFIG")) return;
        this.reply = (revision, grid, { self = "DEFAULT", rules = [], cc } = {}) => this.record(["yaml", JSON.stringify({
          schema_version: 7, request_id: text.split(" ").at(-1), revision,
          configuration: { settings: { dialect: cc ? "cc" : "go", grid }, filters: { cc, go: {
            include_beacons: "DEFAULT", allow_wwv: "DEFAULT", allow_wcy: "DEFAULT", allow_announce: "DEFAULT",
            allow_self: self, allow_toxic: "DEFAULT", rules,
          } } },
        })]);
        if (!this.holdProfile) queueMicrotask(() => this.reply("1", "FN31"));
      }
    }
    window.WebSocket = ControlledSocket;
    window.finishJSONLogin = () => {
      const socket = window.sockets.at(-1);
      socket.message("JSON ON 1\r\n");
      socket.record(["hello", 1, { node: "N0DE-1", login: "K1ABC-7" }]);
      schemas.forEach(row => socket.record(row));
    };
    window.ready = () => {
      const socket = window.sockets.at(-1);
      socket.open();
      socket.message("login:");
      socket.message("K1ABC-7 de N0DE-1>");
      window.finishJSONLogin();
    };
    if (!form) {
      cluster.connectLive("K1ABC-7");
      set({ connectOpen: false });
    }
  }, { schemas: capture.filter(row => row[0] === "schema"), form, response, startup });
  if (form) {
    await page.getByLabel("Callsign with SSID").fill("K1ABC-7");
    await button(page.getByRole("dialog"), "Connect").click({ force: true });
  }
  return page;
}

// Exercise the shipped startup setting and actual socket negotiation. The
// simulatedNode helper starts *after* login and cannot test this request.
async function startupPage(t) {
  const page = await controlledConnection(t, { startup: true });
  await page.evaluate(([history, live]) => {
    window.report = (call, age, type = "h", freq = 14025, spotter = "K9XYZ") => {
      const row = structuredClone(type === "h" ? history : live);
      row[2] = String(BigInt(Date.now() - age) * 1000000n);
      row[3] = freq;
      row[18][0] = call;
      row[19][0] = spotter;
      return row;
    };
    window.sendRecord = row => sockets.at(-1).record(row);
    window.archivePage = (rows, end = "exhausted", count = rows.length, older = false) => {
      sendRecord(["hb", { count, older }]);
      rows.forEach(sendRecord);
      sendRecord(["he", end, end === "count" ? "TOKEN" : null, {}]);
    };
  }, ["h", "s"].map(type => capture.find(row => row[0] === type)));
  return page;
}
const spotCalls = page => page.locator(".stream:not(.hist) .row").evaluateAll(rows => rows.map(r => r.dataset.call));

test("startup fills all four views before live traffic, with original ages and a single all-band page", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    sockets[0].holdProfile = true;
    ready();
    const rows = Array.from({ length: 245 }, (_, i) => report("W2X" + i, 900001));
    archivePage([...rows, report("W2OLD", 900000), report("W2AAA", 360000), report("W2BBB", 180000),
      report("W2CCC", 120000), report("W2FUT", -10000)], "count");
  });
  await page.clock.runFor(500);
  assert.deepEqual(await page.evaluate(() => searches), ["SH DX 250"]);
  assert.deepEqual(await spotCalls(page), []);
  await page.evaluate(() => sockets[0].reply("1", "FN31"));
  await page.clock.runFor(500);
  assert.deepEqual(await spotCalls(page), ["W2CCC", "W2BBB", "W2AAA"]);
  assert.equal(await page.locator(".stream .row").getByRole("img", { name: "From history" }).count(), 3);
  assert.deepEqual(await page.locator(".stream .row .c-time").allTextContents(), ["2m", "3m", "6m"]);
  assert.equal(await page.locator(".bt.all .bc").textContent(), "3");
  assert.equal(await page.locator(".bt-rate").textContent(), "0/m");
  assert.deepEqual(await page.evaluate(() => [cluster.sample.length, recentSample().length, cluster.history.pages[0].rows.length]), [0, 0, 250]);
  await page.evaluate(() => document.querySelector('[data-band="20m"]').click());
  await page.clock.runFor(500);
  assert.equal(await page.locator(".bm-active-btn").innerText(), "1 of 3 active");
  assert.equal(await page.locator(".op-card").filter({ hasText: "North America" }).locator(".n").innerText(), "3");
  for (const [call, state] of [["W2AAA", "age-old"], ["W2BBB", "age-mid"], ["W2CCC", "bm-active"]]) {
    assert.equal(await page.locator('.bm-vspot.' + state + '[data-call="' + call + '"]').count(), 1);
  }
  await page.evaluate(() => document.querySelector(".bm-active").dispatchEvent(new MouseEvent("mouseenter")));
  await page.clock.runFor(500);
  assert.match(await page.locator(".bm-tooltip:visible").innerText(), /From history.*last spotted 2 min ago/);
  await page.evaluate(() => document.querySelector('a[href="#openings"]').click());
  await page.clock.runFor(500);
  const cell = page.locator('.cell[aria-label^="20m to North America"]');
  assert.equal(await cell.getAttribute("aria-label"), "20m to North America: 3 stations. 3 not rated");
  await cell.evaluate(el => el.click());
  await page.clock.runFor(500);
  assert.deepEqual(await spotCalls(page), ["W2CCC", "W2BBB", "W2AAA"]);
  await page.setViewportSize({ width: 375, height: 700 });
  await page.clock.runFor(500);
  assert.equal(await page.locator(".stream .row").first().getByRole("img", { name: "From history" }).isVisible(), true);
  await page.getByRole("radio", { name: "Bandmap" }).evaluate(el => el.click());
  await page.clock.runFor(500);
  assert.equal(await page.locator(".bm-active-btn").isVisible(), true);
  await page.clock.fastForward(60000);
  await page.clock.runFor(500);
  assert.equal(await page.locator(".bm-active-btn").innerText(), "0 of 3 active");
  await page.clock.fastForward(720000);
  await page.clock.runFor(1200);
  assert.deepEqual(await spotCalls(page), []);
  assert.equal(await page.locator(".bt.all .bc").textContent(), "0");
  assert.deepEqual(await page.evaluate(() => searches), ["SH DX 250"]);
});

test("startup respects a smaller deployment setting, rejects unsolicited pages and resets for Replay", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    cluster.deploy.startupHistory = 1;
    ready();
    archivePage([report("W2YES", 60000)], "budget");
    archivePage([report("W2NO", 1000)]);
  });
  await page.clock.runFor(500);
  assert.deepEqual(await page.evaluate(() => searches), ["SH DX 1"]);
  assert.deepEqual(await spotCalls(page), ["W2YES"]);
  await page.evaluate(records => {
    cluster.startReplay(records.map(r => JSON.stringify(r)).join("\n"), "test");
  }, capture.filter(r => r[0] !== "s"));
  await page.clock.runFor(5000);
  assert.deepEqual(await spotCalls(page), []);
  assert.deepEqual(await page.evaluate(() => [searches, cluster.startup.length, cluster.history.pages[0].rows.length]), [["SH DX 1"], 0, 2]);
  await page.evaluate(() => {
    cluster.deploy.startupHistory = 0;
    cluster.connectLive("K1ABC-7");
    ready();
  });
  await page.clock.runFor(500);
  assert.deepEqual(await page.evaluate(() => searches), ["SH DX 1"]);
});

test("startup reconciles each live overlap only once, preserves distinct reports and live groups", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    ready();
    const a = report("W3A", 10000), b = report("W3B", 20000);
    sendRecord(["hb", { count: 5, older: false }]);
    sendRecord(report("W3A", 10000, "s"));
    cluster.flushSpots();
    [b, report("W3B", 20000, "h", 14025, "K8DE"), a, a, report("W3C", 5000)].forEach(sendRecord);
    sendRecord(["he", "exhausted", null, {}]);
    sendRecord(report("W3B", 20000, "s"));
    sendRecord(report("W3C", 5000, "s", 14035));
    sendRecord(report("W3A", 100, "s"));
  });
  await page.clock.runFor(800);
  assert.deepEqual(await spotCalls(page), ["W3A", "W3C", "W3B", "W3C", "W3A", "W3B"]);
  assert.equal(await page.locator(".repeat-summary").count(), 1);
  assert.equal(await page.locator(".bt.all .bc").textContent(), "7");
  assert.deepEqual(await page.evaluate(() => [cluster.sample.length, cluster.startup.map(s => s.deCall)]), [4, ["K8DE", "K9XYZ", "K9XYZ"]]);
  await page.evaluate(() => document.querySelector('[data-band="20m"]').click());
  await page.clock.runFor(500);
  assert.equal(await page.locator(".bm-vspot").count(), 3);
  await page.locator('.bm-vspot[data-call="W3C"]').evaluate(el => el.click());
  await page.clock.runFor(500);
  assert.deepEqual(await page.evaluate(() => [S.selSpot.kind, S.selSpot.freq]), ["live", 14035]);
});

test("startup only matches blank live beacon comments to the archive's default labels", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    ready();
    const beacon = (type, text) => {
      const row = report("W3BCN", 5000, type);
      row[9] = text;
      row[15] = true;
      return row;
    };
    archivePage(["QSY 14.025", "BEACON", "NCDXF BEACON"].map(text => beacon("h", text)));
    sendRecord(beacon("s", ""));
    sendRecord(beacon("s", ""));
  });
  await page.clock.runFor(500);
  assert.deepEqual(await page.evaluate(() => cluster.startup.map(s => s.comment)), ["QSY 14.025"]);
  assert.equal(await page.locator(".bt.all .bc").textContent(), "3");
});

test("startup is per login, retries stay bounded and History searches cannot replace it", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    ready();
    archivePage([], "busy");
    archivePage([report("W4STRAY", 1000)]);
  });
  await page.clock.runFor(999);
  assert.deepEqual(await spotCalls(page), []);
  assert.deepEqual(await page.evaluate(() => searches), ["SH DX 250"]);
  await page.clock.runFor(1);
  await page.evaluate(() => {
    archivePage([], "restart");
    archivePage([report("W4A", 2000)], "count");
    cluster.historyOlder();
    archivePage([], "restart", 0, true);
    archivePage([report("W4B", 2000)]);
    cluster.historySearch({ count: 250 });
    archivePage([report("W4C", 2000)]);
    sendRecord(["notice", "json-off", "JSON off"]);
    finishJSONLogin();
  });
  await page.clock.runFor(500);
  assert.deepEqual(await page.evaluate(() => searches), ["SH DX 250", "SH DX 250", "SH DX 250", "SH DX NEXT TOKEN", "SH DX 250", "SH DX 250"]);
  assert.deepEqual(await spotCalls(page), ["W4A"]);
  assert.equal(await page.evaluate(() => cluster.history.pages[0].rows[0].dxCall), "W4C");
  await page.evaluate(() => sockets[0].drop());
  await page.clock.runFor(1000);
  await page.evaluate(() => {
    sockets[1].holdProfile = true;
    ready();
    archivePage([report("W4D", 5000)]);
  });
  await page.clock.runFor(500);
  assert.deepEqual(await spotCalls(page), []);
  await page.evaluate(() => sockets[1].reply("2", "FN32"));
  await page.clock.runFor(500);
  assert.deepEqual(await spotCalls(page), ["W4D"]);
  assert.equal(await page.evaluate(() => searches.length), 7);
});

test("startup ignores interrupted, failed and invalid pages while live spots keep arriving", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    ready();
    sendRecord(["hb", { count: 1, older: false }]);
    sendRecord(report("W4OLD", 1000));
    sendRecord(report("W4LIVE", 0, "s"));
  });
  await page.clock.runFor(500);
  assert.deepEqual(await spotCalls(page), ["W4LIVE"]);
  for (const fault of ["failed", "mismatch", "older", "time", "invalid", "busy"]) {
    await page.evaluate(() => { sockets.at(-1).drop(); cluster.retryNow(); ready(); });
    await page.evaluate(fault => {
      sockets[0].record(["he", "exhausted", null, {}]);
      const row = report("W4BAD", 1000);
      if (fault === "time") row[2] = null;
      const rows = fault === "invalid" ? [["h", null], row] : [row];
      archivePage(rows, fault === "failed" || fault === "busy" ? fault : "count", fault === "mismatch" ? 2 : 1, fault === "older");
    }, fault);
    await page.clock.runFor(500);
    assert.deepEqual(await spotCalls(page), ["W4LIVE"], fault);
  }
  for (const delay of [500, 2000, 4000]) {
    await page.clock.runFor(delay);
    await page.evaluate(() => archivePage([], "busy"));
  }
  await page.clock.runFor(5000);
  assert.deepEqual(await page.evaluate(() => [searches.length, cluster.history.status]), [10, "failed"]);
  assert.deepEqual(await spotCalls(page), ["W4LIVE"]);
});

test("startup honors the active SELF switch, CC count availability and unrated PATH rules", async t => {
  const page = await startupPage(t);
  for (const [profile, expected, count] of [
    [{ self: false }, ["W5DX"], "1"],
    [{ self: true, cc: { allow_self: false } }, ["W5DX"], ""],
    [{ self: false, cc: { allow_self: true } }, ["W5DX", "K1ABC/P"], ""],
    [{ self: true, rules: [{ slot: 0, action: "pass", expr: "PATH=HIGH" }] }, ["W5DX", "K1ABC/P"], "0"],
  ]) {
    await page.evaluate(profile => {
      if (cluster.live) { sockets.at(-1).drop(); cluster.retryNow(); }
      sockets.at(-1).holdProfile = true;
      ready();
      sockets.at(-1).reply("login-" + sockets.length, "FN31", profile);
      archivePage([report("K1ABC/P", 3000), report("W5DX", 1000)]);
    }, profile);
    await page.clock.runFor(500);
    assert.deepEqual(await spotCalls(page), expected);
    assert.equal(await page.locator(".bt.all .bc").textContent(), count);
    assert.equal(await page.evaluate(() => cluster.history.pages[0].rows.length), 2);
    if (!profile.cc && !profile.self) {
      await page.evaluate(() => {
        set({ focusBand: "20m" });
        editDraft(d => { d.switches.self = true; });
      });
      await page.clock.runFor(600);
      assert.deepEqual(await spotCalls(page), [], "draft preview samples live reports only");
      assert.equal(await page.locator(".bm-vspot").count(), 1);
      assert.equal(await page.locator('.bm-vspot[data-call="K1ABC/P"]').count(), 0);
      assert.equal(await page.locator(".bt.all .bc").textContent(), "1");
      await page.evaluate(() => set({ draft: null, focusBand: "ALL" }));
    } else if (profile.rules) {
      await page.evaluate(() => set({ focusBand: "20m" }));
      await page.clock.runFor(500);
      assert.deepEqual(await page.locator(".bm-vspot").evaluateAll(rows => rows.map(r => r.dataset.call)), ["K1ABC/P"],
        "portable own call bypasses GO with SELF on, ordinary unrated spots cannot pass PATH=HIGH locally");
    }
  }
});

test("startup keeps a paused archive tail across live arrivals and respects row limits", async t => {
  const page = await startupPage(t);
  await page.evaluate(() => {
    ready();
    const rows = Array.from({ length: 250 }, (_, i) => report("W6X" + i, 5000 - i));
    sendRecord(report("W6LIVE", 50, "s"));
    archivePage(rows);
  });
  await page.clock.runFor(700);
  const before = await spotCalls(page);
  assert.equal(before.length, 250);
  assert.deepEqual([before[0], before.at(-1)], ["W6LIVE", "W6X1"]);
  await page.evaluate(() => {
    const el = document.querySelector(".spot-scroll");
    el.scrollTop = 200;
    el.dispatchEvent(new Event("scroll"));
    sendRecord(report("W6NEW", 0, "s"));
  });
  await page.clock.runFor(700);
  assert.deepEqual(await spotCalls(page), before);
  assert.equal(await page.locator(".newer").innerText(), "1 newer spot");
  await page.evaluate(() => {
    const el = document.querySelector(".spot-scroll");
    el.scrollTop = 0;
    el.dispatchEvent(new Event("scroll"));
  });
  await page.clock.runFor(500);
  assert.deepEqual((await spotCalls(page)).slice(0, 3), ["W6NEW", "W6LIVE", "W6X249"]);
});

test("startup capacity gives current live traffic priority even after a long outage", async t => {
  const page = await startupPage(t);
  for (const live of [0, 29999, 30000]) {
    await page.evaluate(live => {
      if (cluster.live) { sockets.at(-1).drop(); cluster.retryNow(); }
      ready();
      const recent = { t: Date.now(), band: "20m", dxCall: "W7A", timeNs: "1", kind: "live" };
      cluster.sample = Array(30000).fill({ ...recent, t: Date.now() - 900000 }).fill(recent, 0, live);
      if (live === 29999) cluster.sample[live] = { ...recent, t: Date.now() + 2000 };
      archivePage([report("W7B", 60000), report("W7C", 1000)]);
    }, live);
    await page.clock.runFor(500);
    assert.deepEqual(await spotCalls(page), live === 0 ? ["W7C", "W7B"] : live === 29999 ? ["W7C"] : []);
    const band = page.locator('.bt[data-band="20m"]');
    assert.match(await band.getAttribute("title"), live ? /^20m: 30000 spots / : /^20m: 2 spots /);
    if (live === 29999) {
      await page.clock.runFor(3000);
      assert.match(await band.getAttribute("title"), /^20m: 30000 spots /);
      assert.deepEqual(await spotCalls(page), []);
    }
    assert.equal(await page.evaluate(() => cluster.sample.length), 30000);
  }
});

test("Privacy Policy opens separately before login and preserves a live session", async t => {
  const origin = "https://console.test";
  for (const live of [false, true]) {
    const page = live ? await controlledConnection(t, { origin }) : await openPage(t, { width: 320, height: 568 }, false, origin);
    if (live) {
      await page.evaluate(() => window.ready());
      await page.clock.runFor(50);
      await button(page, "Cluster login and connection").press("Enter");
      await page.clock.runFor(50);
    }
    const dialog = page.getByRole("dialog", { name: "Connect to GoCluster" });
    const input = dialog.getByLabel("Callsign with SSID");
    await input.fill("W1AW-9");
    const link = dialog.getByRole("link", { name: /Privacy Policy/ });
    assert.ok(await link.evaluate(el => Array.from(el.getClientRects()).every(r => r.left >= 0 && r.right <= innerWidth)));
    await link.focus();
    await inViewport(link);
    const [policy] = await Promise.all([page.context().waitForEvent("page", { timeout: 5000 }), link.press("Enter")]);
    policy.setDefaultTimeout(5000);
    await policy.waitForLoadState();
    assert.equal(policy.url(), origin + "/privacy.html");
    assert.deepEqual(await policy.evaluate(() => [window.opener === null, document.referrer, document.scripts.length]), [true, "", 0]);
    assert.equal(await policy.locator("h1").innerText(), "Privacy Policy");
    assert.equal(await policy.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await policy.close();
    assert.ok(await dialog.isVisible());
    assert.equal(await input.inputValue(), "W1AW-9");
    if (live) {
      assert.deepEqual(await page.evaluate(() => [cluster.phase, cluster.ws === sockets[0], sockets.length, cluster.loginCall]), ["live", true, 1, "K1ABC-7"]);
    } else {
      assert.equal(await page.evaluate(() => cluster.ws), null);
    }
  }
});

async function expectRetry(page, delay, count) {
  await page.clock.runFor(delay - 1);
  assert.deepEqual(await page.evaluate(() => [sockets.length, probes, !!cluster.snapshot().conn.retryAt]), [count, [], true]);
  await page.clock.runFor(1);
  assert.equal(await page.evaluate(() => sockets.length), count + 1);
}

for (const [origin, response, hint] of [
  ["https://ui.n2wq.com", "hang", false],
  [protectedOrigin, "redirect", true],
  ["https://abc-gocluster-pilot.n2wq-api.workers.dev", 403, false],
  [protectedOrigin + ":8443", 401, false],
  [protectedOrigin.replace("https:", "http:"), "hang", false],
  ["http://127.0.0.1:8000", 403, false],
]) {
  test("pre-open failure retries without a probe at " + origin, async t => {
    const page = await controlledConnection(t, { origin, response, form: true });
    if (hint) await page.setViewportSize({ width: 320, height: 640 });
    await page.evaluate(() => sockets[0].drop());
    await page.clock.runFor(50);
    assert.deepEqual(await page.evaluate(() => [probes, cluster.error, cluster.phase]), [[], null, "disconnected"]);
    const dialog = page.getByRole("dialog");
    for (const scope of [dialog, page.locator(".conn-banner")]) {
      const link = scope.getByRole("link", { name: "reopen the console" });
      assert.doesNotMatch(await scope.innerText(), /expired/i);
      assert.equal(await link.isVisible(), hint);
      if (hint) {
        assert.equal(await link.evaluate(a => a.href), protectedOrigin + "/");
        await link.scrollIntoViewIfNeeded();
        assert.ok(await link.evaluate(a => Array.from(a.getClientRects()).every(r => r.left >= 0 && r.right <= innerWidth)));
      }
      if (scope === dialog) {
        await button(dialog, "Close").click({ force: true });
        await page.clock.runFor(50);
      }
    }
    await expectRetry(page, 900, 1);
    await page.clock.runFor(50); // Let the pending render reflect the new attempt.
    assert.equal(await page.getByText(/reopen the console/i).count(), 0);
  });
}

test("recovery after a failed second socket applies the third socket's profile", async t => {
  const page = await controlledConnection(t, { origin: protectedOrigin, response: 403 });
  await page.evaluate(() => window.ready());
  assert.equal(await page.evaluate(() => cluster.cfg.revision), "1");
  await page.evaluate(() => sockets[0].drop());
  await page.clock.runFor(50);
  assert.equal(await page.getByText(/reopen the console/i).count(), 0);
  await expectRetry(page, 950, 1);
  await page.evaluate(() => sockets[1].drop());
  assert.equal(await page.evaluate(() => cluster.stale), true);
  await expectRetry(page, 2000, 2);
  await page.evaluate(() => { sockets[2].holdProfile = true; window.ready(); });
  assert.deepEqual(await page.evaluate(() => [typeof sockets[2].reply, cluster.cfg.revision, cluster.canWrite]), ["function", "1", false]);
  await page.evaluate(() => sockets[2].reply("2", "EM12"));
  await page.clock.runFor(100);
  assert.deepEqual(await page.evaluate(() => [cluster.live, cluster.stale, cluster.cfg.revision, cluster.cfg.settings.grid, cluster.canWrite, probes]),
    [true, false, "2", "EM12", true, []]);
  assert.equal(await page.locator(".conn-banner").count(), 0);
});

test("pre-open failures share the retry limit and preserve the optional sign-in link", async t => {
  const page = await controlledConnection(t, { origin: protectedOrigin, form: true });
  for (const [i, delay] of [1000, 2000, 5000, 10000, 20000, 30000, 60000, 60000].entries()) {
    await page.evaluate(() => sockets.at(-1).drop());
    await expectRetry(page, delay, i + 1);
  }
  await page.evaluate(() => sockets.at(-1).drop());
  await page.clock.runFor(120000);
  assert.deepEqual(await page.evaluate(() => [sockets.length, cluster.error.code, probes]), [9, "gave-up", []]);
  const dialog = page.getByRole("dialog");
  assert.ok(await dialog.getByRole("link", { name: "reopen the console" }).isVisible());
  await button(dialog, "Close").click({ force: true });
  await page.clock.runFor(50);
  assert.match(await page.locator(".conn-banner").innerText(), /Automatic retries have stopped.*reopen the console/is);
});

test("opening failure in the socket constructor uses the next delay", async t => {
  const page = await controlledConnection(t);
  await page.evaluate(() => {
    const Socket = window.WebSocket;
    window.WebSocket = class { constructor() { window.WebSocket = Socket; throw Error("offline"); } };
    sockets[0].drop();
  });
  await page.clock.runFor(1000);
  assert.equal(await page.evaluate(() => cluster.error.message), "offline");
  await expectRetry(page, 2000, 1);
});

test("Stop, a fresh login and Replay retire pre-open retries", async t => {
  const page = await controlledConnection(t, { origin: protectedOrigin });
  await page.evaluate(() => sockets[0].drop());
  await page.clock.runFor(50);
  await button(page.locator(".conn-banner"), "Stop").click({ force: true });
  await page.clock.runFor(2000);
  assert.equal(await page.getByText(/reopen the console/i).count(), 0);
  assert.equal(await page.evaluate(() => sockets.length), 1);
  await page.evaluate(() => {
    cluster.retryNow();
    sockets[1].drop();
    cluster.connectLive("W1AW-1");
  });
  await page.clock.runFor(2000);
  assert.deepEqual(await page.evaluate(() => [sockets.length, cluster.loginCall, cluster.snapshot().conn.retryAt]), [3, "W1AW-1", 0]);
  await page.evaluate(text => { sockets[2].drop(); cluster.startReplay(text, "offline"); }, JSON.stringify(capture.find(row => row[0] === "hello")));
  await page.clock.runFor(5000);
  assert.deepEqual(await page.evaluate(() => [sockets.length, cluster.mode, probes]), [3, "replay", []]);
  assert.equal(await page.getByText(/reopen the console/i).count(), 0);
});

for (const [description, message] of [
  ["typed with custom prose", JSON.stringify(["notice", "session-replaced", "Your browser was replaced."])],
  ["typed with blank prose", JSON.stringify(["notice", "session-replaced", ""])],
  ["legacy JSON text", JSON.stringify(["text", legacyReplacement])],
  ["legacy startup text", legacyReplacement],
]) {
  test(`browser takeover stops retries for ${description}`, async t => {
    const page = await controlledConnection(t);
    await page.evaluate(({ message, inText, legacyReplacement }) => {
      if (inText) window.sockets.at(-1).open();
      else {
        window.ready();
        const socket = window.sockets.at(-1);
        socket.record(["notice", "session-replaced", { toString: null, valueOf: null }]);
        socket.record(["notice", "refused", legacyReplacement]);
        socket.record(["text", legacyReplacement + " Extra text."]);
        if (!cluster.live) throw new Error("An unrelated record stopped the connection");
      }
      window.sockets.at(-1).message(message + "\n");
    }, { message, inText: description === "legacy startup text", legacyReplacement });
    await page.clock.runFor(120000);
    assert.deepEqual(await page.evaluate(() => [window.sockets.length, cluster.phase, cluster.snapshot().conn.retryAt]), [1, "failed", 0]);
    const banner = page.locator(".conn-banner");
    assert.match(await banner.textContent(), /Another browser connected as K1ABC-7/);
    await button(banner, "Reconnect").click({ force: true });
    assert.deepEqual(await page.evaluate(() => [window.sockets.length, cluster.snapshot().conn.attempt]), [2, 0]);
  });
}

test("eight automatic retries bound repeated short Live connections after a lost notice", async t => {
  const page = await controlledConnection(t);
  for (const [attempt, delay] of [1000, 2000, 5000, 10000, 20000, 30000, 60000, 60000].entries()) {
    await page.evaluate(() => { window.ready(); window.sockets.at(-1).drop(); });
    await page.clock.runFor(delay - 1);
    assert.equal(await page.evaluate(() => window.sockets.length), attempt + 1);
    await page.clock.runFor(1);
    assert.equal(await page.evaluate(() => window.sockets.length), attempt + 2);
  }
  await page.evaluate(() => { window.ready(); window.sockets.at(-1).drop(); });
  await page.clock.runFor(120000);
  assert.deepEqual(await page.evaluate(() => [window.sockets.length, cluster.snapshot().conn.error.code]), [9, "gave-up"]);
  assert.match(await page.locator(".conn-banner").textContent(), /Automatic retries have stopped/);
});

for (const elapsed of [59999, 60000]) {
  test(`a completed Live interval of ${elapsed} ms settles the retry budget at the boundary`, async t => {
    const page = await controlledConnection(t);
    await page.evaluate(() => { window.ready(); window.sockets.at(-1).drop(); });
    await page.clock.runFor(1000);
    await page.evaluate(() => window.ready());
    await page.clock.runFor(elapsed);
    await page.evaluate(() => window.sockets.at(-1).drop());
    const delay = elapsed === 60000 ? 1000 : 2000;
    await page.clock.runFor(delay - 1);
    assert.equal(await page.evaluate(() => window.sockets.length), 2);
    await page.clock.runFor(1);
    assert.equal(await page.evaluate(() => window.sockets.length), 3);
  });
}

test("JSON renegotiation interrupts the Live interval without spending a retry", async t => {
  const page = await controlledConnection(t);
  await page.evaluate(() => { window.ready(); window.sockets.at(-1).drop(); });
  await page.clock.runFor(1000);
  await page.evaluate(() => window.ready());
  await page.clock.runFor(30000);
  await page.evaluate(() => window.sockets.at(-1).record(["notice", "json-off", ""]));
  assert.equal(await page.evaluate(() => cluster.phase), "negotiating");
  await page.evaluate(() => window.finishJSONLogin());
  await page.clock.runFor(30000);
  await page.evaluate(() => window.sockets.at(-1).drop());
  await page.clock.runFor(1999);
  assert.equal(await page.evaluate(() => window.sockets.length), 2);
  await page.clock.runFor(1);
  assert.equal(await page.evaluate(() => window.sockets.length), 3);
});

test("retired socket callbacks cannot change or duplicate the current retry", async t => {
  const page = await controlledConnection(t);
  assert.deepEqual(await page.evaluate(() => {
    const first = window.sockets.at(-1);
    first.drop();
    cluster.retryNow();
    const second = window.sockets.at(-1);
    // A queued close must not retire the replacement even before it opens.
    first.drop();
    return [cluster.ws === second, cluster.phase, cluster.snapshot().conn.retryAt];
  }), [true, "connecting", 0]);
  await page.evaluate(() => {
    const [first, second] = window.sockets;
    second.drop();
    first.message("Another login with your call.\n");
    first.drop();
    cluster.scheduleRetry();
  });
  assert.deepEqual(await page.evaluate(() => [cluster.snapshot().conn.attempt, cluster.error]), [1, null]);
  await page.clock.runFor(1000);
  assert.equal(await page.evaluate(() => window.sockets.length), 3);
  await page.clock.runFor(5000);
  assert.equal(await page.evaluate(() => window.sockets.length), 3);
});

test("replacement records in Replay do not schedule or stop a Live connection", async t => {
  const page = await controlledConnection(t);
  const records = [
    ...capture.filter(record => ["hello", "schema"].includes(record[0])),
    ["notice", "session-replaced", ""], ["text", legacyReplacement],
  ];
  await page.evaluate(text => cluster.startReplay(text, "replacement capture"), records.map(JSON.stringify).join("\n"));
  await page.clock.runFor(10000);
  assert.deepEqual(await page.evaluate(() => [window.sockets.length, cluster.phase, cluster.snapshot().conn.error]), [1, "replay-done", null]);
});

test("Club Log columns preserve alignment on old rows and label ranked spots at narrow widths", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await simulatedNode(page, 1);
  const sample = capture.find(record => record[0] === "s");
  const columns = capture.find(record => record[0] === "schema" && record[1] === "s")[3];
  await page.evaluate(({ sample, columns }) => {
    const send = record => cluster.session.onJsonLine(JSON.stringify(record));
    send(["schema", "s", 2, [...columns, "clubRank", "clubScope"]]);
    const row = [...sample, 27, "world"];
    row[1] = 100;
    row[2] = String(BigInt(Date.now()) * 1000000n);
    row[18] = ["K1RANK", ...row[18].slice(1)];
    send(row);
    setPrefs({ colOrder: ["dx", "clubRank", "freq"], colShow: { clubRank: true } });
  }, { sample, columns });

  const spots = page.getByRole("region", { name: "Spots" });
  const legacy = spots.getByRole("row").filter({ hasText: "W1A01" });
  const ranked = spots.getByRole("row").filter({ hasText: "K1RANK" });
  const rankCell = ranked.locator(".c-clubrank");
  const symbol = rankCell.getByRole("img", { name: "Club Log #27 (Top 50 \u00b7 World list)", exact: true });
  await symbol.waitFor();
  assert.equal(await legacy.locator(".c-clubrank").textContent(), "");
  const frequencyX = row => row.locator(".c-freq").evaluate(el => el.getBoundingClientRect().x);
  assert.equal(await frequencyX(legacy), await frequencyX(ranked));

  await page.setViewportSize({ width: 320, height: 568 });
  await symbol.waitFor();
  await inViewport(symbol);
  await page.evaluate(() => setPrefs({ clubLogDisplay: "numbers" }));
  const number = rankCell.getByText("27", { exact: true });
  await number.waitFor();
  assert.match(await number.getAttribute("title"), /#27 .* World list$/);
  assert.equal(await legacy.locator(".c-clubrank").isVisible(), false);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  await ranked.getByText("K1RANK", { exact: true }).click();
  const details = page.getByRole("dialog", { name: "Spot details for K1RANK" });
  await details.locator(".sd-club").filter({ hasText: /#27 .* World list/ }).waitFor();
});

test("default columns match across Spots, History, reset and saved visibility", async t => {
  const page = await openPage(t, { width: 1600, height: 900 }, false);
  const defaults = ["time", "mode", "dx", "freq", "rep", "conf", "path", "azimuth", "de", "where", "clubRank"];
  const all = [...defaults.slice(0, 9), "via", "where", "clubRank", "cmt", "distance"];
  const columns = () => page.locator(".spot-grid .thead > .th").evaluateAll(nodes => nodes.map(n => n.dataset.column));
  const settings = page.getByRole("dialog", { name: "Settings" });
  const showHidden = async () => {
    await button(page, "Settings").click();
    for (const name of ["Via", "Comment", "Distance"]) {
      const toggle = settings.getByRole("switch", { name: "Show " + name, exact: true });
      assert.equal(await toggle.getAttribute("aria-checked"), "false");
      await toggle.click();
    }
    await button(settings, "Close settings").click();
    await page.locator(".th-cmt").waitFor();
  };
  await simulatedNode(page, 1);
  assert.deepEqual(await columns(), defaults);
  await showHidden();
  assert.deepEqual(await columns(), all);
  await page.evaluate(record => {
    record[9] = "UP 2";
    record[10] = ["28"];
    cluster.session.onJsonLine(JSON.stringify(record));
  }, capture.find(record => record[0] === "s"));
  await page.locator(".c-cmt .split-tag").waitFor();
  assert.match(await page.locator(".c-cmt").first().textContent(), /28 WPM UP 2/);

  await page.reload();
  await simulatedNode(page, 1);
  assert.deepEqual(await columns(), all);
  await view(page, "History").click();
  await button(page, "Search").click();
  await page.locator(".hist .row").first().waitFor();
  assert.deepEqual(await columns(), all);
  // All 14 columns need 1287px and the list gets about 930, so four step aside.
  await page.setViewportSize({ width: 960, height: 800 });
  await page.locator(".th-cmt").waitFor({ state: "detached" });
  assert.deepEqual(await columns(), all.filter(k => !["cmt", "distance", "clubRank", "via"].includes(k)));
  await page.setViewportSize({ width: 1600, height: 900 });
  await page.locator(".th-cmt").waitFor();
  await button(page, "Settings").click();
  await button(settings, "Move Mode left").click();
  await button(settings, "Reset columns").click();
  await button(settings, "Close settings").click();
  assert.deepEqual(await columns(), defaults);
  await showHidden();
  assert.deepEqual(await columns(), all);
});

test("Spotter and Via keep independent preferences and identify the same report", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await page.evaluate(() => localStorage.setItem("gcui.prefs", JSON.stringify({
    colOrder: ["dx", "de", "freq"], colShow: { de: false }, colWidths: { de: 143, conf: 36 },
  })));
  await page.reload();
  await simulatedNode(page, 1);

  const spots = page.getByRole("region", { name: "Spots" });
  const settings = page.getByRole("dialog", { name: "Settings" });
  const toggle = name => settings.getByRole("switch", { name, exact: true });
  const columns = () => spots.locator(".thead > .th").evaluateAll(cells => cells.map(cell => cell.dataset.column));
  await button(page, "Settings").click();
  assert.equal(await toggle("Show Spotter").getAttribute("aria-checked"), "false");
  assert.equal(await toggle("Show Via").getAttribute("aria-checked"), "false");
  await toggle("Show Via").click();
  await toggle("Show Spotter").click();
  await button(settings, "Close settings").click();
  // Via steps aside while Settings is open, so it returns last.
  await spots.locator(".th-via").waitFor();
  assert.deepEqual((await columns()).slice(0, 4), ["dx", "de", "via", "freq"]);
  assert.equal((await spots.locator(".th-de").boundingBox()).width, 143);
  const confidence = spots.locator(".th-conf .col-label");
  assert.match(await confidence.textContent(), /CONF$/);
  assert.equal(await confidence.evaluate(el => el.scrollWidth <= el.clientWidth), true);
  const viaHeader = spots.locator(".th-via");
  const grip = await viaHeader.getByRole("separator", { name: "Resize Via" }).boundingBox();
  const viaWidth = Math.round((await viaHeader.boundingBox()).width);
  const gripX = Math.round(grip.x + grip.width / 2);
  const gripY = Math.round(grip.y + grip.height / 2);
  await page.mouse.move(gripX, gripY);
  await page.mouse.down();
  await page.mouse.move(gripX + 20, gripY);
  await page.mouse.up();
  await page.waitForFunction(width => S.prefs.colWidths.via === width, viaWidth + 20);
  await page.waitForFunction(width => document.querySelector(".th-via")?.offsetWidth === width, viaWidth + 20);
  assert.equal((await spots.locator(".th-de").boundingBox()).width, 143);

  const reports = [
    ["K1RBN", "EA8BFK-#", "RBN", "RBN", 31, "RBN"],
    ["K1PSK", "N1PSK", "PSKREPORTER", "PSKREPORTER", 9, "PSKr"],
    ["K1DXS", "N1DXS", "UPSTREAM", "DXSUMMIT", null, "DXs"],
    ["K1UP", "N1UP", "UPSTREAM", "N2UP-1", null, "N2UP-1"],
    ["K1UP0", "N1UP", "UPSTREAM", null, null, "Upstream"],
    ["K1FT", "N1FT-#", "FT8", "RBN-DIGITAL", 3, "RBN"],
    ["K1UNK", "N1UNK", "PEER", null, null, "Peer"],
    ["K1RBN", "UA9BA", "PEER", "EA2CW-1", 5, "EA2CW-1"],
  ];
  const sample = capture.find(record => record[0] === "s");
  await page.evaluate(({ sample, reports }) => {
    reports.forEach(([dx, de, source, node, snr], index) => {
      const record = [...sample];
      record[1] = 100 + index;
      record[2] = String(BigInt(Date.now() + index) * 1000000n);
      record[8] = snr;
      record[12] = source;
      record[13] = node;
      record[14] = source === "UPSTREAM";
      record[18] = [dx, ...sample[18].slice(1)];
      record[19] = [de, ...sample[19].slice(1)];
      cluster.session.onJsonLine(JSON.stringify(record));
    });
  }, { sample, reports });
  const cells = async (row, spotter, via) => {
    assert.equal(await row.locator(".c-de .mono").first().textContent(), spotter);
    assert.equal(await row.locator(".c-via").textContent(), via);
  };
  for (const [dx, de, , , , via] of reports.slice(1, -1)) {
    await cells(spots.getByRole("row").filter({ has: page.getByText(dx, { exact: true }) }), de, via);
  }
  const group = spots.locator(".repeat-group").filter({ hasText: "K1RBN" });
  // The two reports come from different sources, so the summary lists both with counts.
  await cells(group.locator(".repeat-summary"), "UA9BA", "EA2CW-1 1 · RBN 1");
  assert.equal(await group.locator(".repeat-summary .c-via").getAttribute("title"), "2 reports: EA2CW-1 1, RBN 1");
  await group.getByRole("button", { name: /2 reports/ }).click();
  await cells(group.locator(".repeat-member").first(), "UA9BA", "EA2CW-1");

  await page.setViewportSize({ width: 320, height: 568 });
  await group.locator(".repeat-summary .c-via").waitFor();
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  await page.setViewportSize({ width: 1440, height: 900 });
  await button(page, "Settings").click();
  await toggle("Show Via").click();
  await button(settings, "Move Via left").click();
  await button(settings, "Close settings").click();
  await spots.locator(".th-via").waitFor({ state: "detached" });
  assert.equal((await columns()).includes("de"), true);

  await page.reload();
  await simulatedNode(page, 1);
  await view(page, "History").click();
  await button(page, "Search").click();
  const history = page.getByRole("region", { name: "History" });
  const archived = history.getByRole("row").filter({ hasText: "W1AW" });
  await archived.locator(".c-de").waitFor();
  assert.equal(await history.locator(".th-via").count(), 0);
  await button(page, "Settings").click();
  assert.equal(await toggle("Show Via").getAttribute("aria-checked"), "false");
  await toggle("Show Via").click();
  await button(settings, "Close settings").click();
  await history.locator(".th-via").waitFor();
  assert.deepEqual(await history.locator(".th").evaluateAll(cells => cells.slice(0, 4).map(cell => cell.dataset.column)),
    ["dx", "via", "de", "freq"]);
  await cells(archived, "K9XYZ", "Local");
});

test("spot geometry shares column preferences and the current grid across Spots and History", async t => {
  const page = await openPage(t, { width: 1440, height: 1000 }, false);
  await page.evaluate(() => localStorage.setItem("gcui.prefs", JSON.stringify({ colOrder: ["dx", "time"], colShow: { conf: false } })));
  await page.reload();
  await simulatedNode(page, 1, "FN41");

  const spots = page.getByRole("region", { name: "Spots" });
  const history = page.getByRole("region", { name: "History" });
  await spots.getByText("≈000°", { exact: true }).waitFor();
  assert.equal(await spots.locator(".th-distance, .th-conf").count(), 0);
  assert.equal(await spots.locator(".th").first().getAttribute("data-column"), "dx");

  const settings = page.getByRole("dialog", { name: "Settings" });
  const toggle = name => settings.getByRole("switch", { name, exact: true });
  const units = name => settings.getByRole("radio", { name, exact: true });
  await button(page, "Settings").click();
  assert.equal(await toggle("Show Azimuth").getAttribute("aria-checked"), "true");
  assert.equal(await toggle("Show Distance").getAttribute("aria-checked"), "false");
  await toggle("Show Distance").click();
  await button(settings, "Close settings").click();
  // FN41 and FN42 lie on one meridian, one degree of latitude apart.
  await spots.getByText("≈111 km", { exact: true }).waitFor();

  await view(page, "History").click();
  await button(page, "Search").click();
  const w1aw = history.getByRole("row").filter({ hasText: "W1AW" });
  await w1aw.getByText("≈000°", { exact: true }).waitFor();
  await w1aw.getByText("≈111 km", { exact: true }).waitFor();
  await page.evaluate(async () => {
    window.profileGrid = "";
    window.effectiveGrid = "FN43";
    await cluster.refreshConfig();
  });
  await w1aw.getByText("≈180°", { exact: true }).waitFor();
  assert.match(await w1aw.locator(".c-azimuth").getAttribute("title"), /derived user and DX locator/);

  await button(page, "Settings").click();
  await units("Miles").click();
  await toggle("Show Azimuth").click();
  await button(settings, "Close settings").click();
  await w1aw.getByText("≈69 mi", { exact: true }).waitFor();
  await history.locator(".c-azimuth").first().waitFor({ state: "detached" });

  await view(page, "Spots").click();
  await page.reload();
  await simulatedNode(page, 1, "FN41");
  await spots.getByText("≈69 mi", { exact: true }).waitFor();
  assert.equal(await spots.locator(".c-azimuth").count(), 0);
  assert.equal(await spots.locator(".th").first().getAttribute("data-column"), "dx");
  await page.setViewportSize({ width: 320, height: 568 });
  await spots.getByText("Distance", { exact: true }).last().waitFor();
  assert.equal(await spots.locator(".row .c-distance").evaluate(el => el.scrollWidth <= el.clientWidth), true);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
});

test("geometry handles six-character, missing, coincident and antipodal grid centers", async t => {
  const page = await openPage(t, { width: 1440, height: 1000 }, false);
  await page.evaluate(() => localStorage.setItem("gcui.prefs", JSON.stringify({ colShow: { distance: true } })));
  await page.reload();
  await simulatedNode(page, 1, "FN42AA");
  const sample = capture.find(record => record[0] === "s");
  const add = async (call, grid, derived = false) => {
    await page.evaluate(({ sample, call, grid, derived }) => {
      const record = [...sample];
      record[2] = String(BigInt(Date.now()) * 1000000n);
      record[12] = "RBN";
      record[14] = false;
      record[18] = [...sample[18]];
      record[18][0] = call;
      record[18][7] = grid;
      record[18][8] = derived;
      record[18][9] = "FN";
      cluster.session.onJsonLine(JSON.stringify(record));
    }, { sample, call, grid, derived });
    return page.getByRole("region", { name: "Spots" }).getByRole("row").filter({ hasText: call });
  };
  const cells = async (row, azimuth, distance) => {
    await row.locator(".c-azimuth .mono").getByText(azimuth, { exact: true }).waitFor();
    await row.locator(".c-distance .mono").getByText(distance, { exact: true }).waitFor();
  };
  // A to M changes latitude by half a degree within the same square.
  await cells(await add("K1FINE", "FN42AM", true), "≈000°", "≈56 km");
  await cells(await add("K1SAME", "FN42AA"), "—", "0 km");
  await cells(await add("K1COARSE", null), "—", "—");
  await cells(await add("K1BAD", "FN42ZZ"), "—", "—");

  await page.evaluate(async () => { window.profileGrid = "FN31"; await cluster.refreshConfig(); });
  await cells(await add("K1OPP", "OE38"), "—", "20015 km");
  await page.evaluate(async () => { window.profileGrid = "RJ90"; await cluster.refreshConfig(); });
  await cells(await add("K1SEAM", "AJ00"), "090°", "222 km");
  await page.evaluate(async () => { window.profileGrid = "RJ"; await cluster.refreshConfig(); });
  await cells(page.getByRole("row").filter({ hasText: "K1SEAM" }), "—", "—");

  await add("K1SEAM", "AJ00");
  await page.setViewportSize({ width: 320, height: 568 });
  const group = page.locator(".repeat-summary").filter({ hasText: "K1SEAM" });
  await group.waitFor();
  assert.equal(await group.evaluate(el => {
    const spotter = el.querySelector(".c-de").getBoundingClientRect();
    const azimuth = el.querySelector(".c-azimuth").getBoundingClientRect();
    return spotter.bottom <= azimuth.top;
  }), true, "the path metrics must not overlap the spotter on grouped phone rows");
});

async function inViewport(locator) {
  assert.equal(await locator.evaluate(el => {
    const r = el.getBoundingClientRect();
    return el.contains(document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2));
  }), true, "control must be hit-testable in the viewport");
}

function contrastRatio(text, background) {
  const luminance = color => color.map(channel => channel / 255)
    .map(channel => channel <= 0.04045 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4)
    .reduce((sum, channel, i) => sum + channel * [0.2126, 0.7152, 0.0722][i], 0);
  const [darker, lighter] = [luminance(text), luminance(background)].sort((a, b) => a - b);
  return (lighter + 0.05) / (darker + 0.05);
}

async function textContrast(locator) {
  // These checks use solid surfaces and badge fills. Composite any ancestor opacity over them.
  const read = el => {
    if (!el.isConnected) return null;
    const channels = color => {
      const normalized = color.startsWith("color(srgb ");
      if (!normalized && !/^rgba?\(/.test(color)) throw new Error(`Unexpected computed color ${color}`);
      const [r, g, b, alpha = 1] = color.match(/-?(?:\d*\.)?\d+(?:e[+-]?\d+)?/gi).map(Number);
      const rgb = [r, g, b].map(channel => normalized ? channel * 255 : channel);
      return { rgb, alpha };
    };
    const layers = [];
    for (let node = el; node; node = node.parentElement) {
      const style = getComputedStyle(node);
      const color = channels(style.backgroundColor);
      layers.unshift({ ...color, opacity: Number(style.opacity) });
      if (color.alpha === 1 && style.opacity === "1" && layers.length > 1) break;
    }
    const mix = (fg, bg, alpha) => fg.map((channel, i) => channel * alpha + bg[i] * (1 - alpha));
    let background = [255, 255, 255];
    const opacity = [];
    for (const layer of layers) {
      if (layer.opacity < 1) opacity.push([background, layer.opacity]);
      background = mix(layer.rgb, background, layer.alpha);
    }
    const ink = channels(getComputedStyle(el).color);
    let foreground = mix(ink.rgb, background, ink.alpha);
    for (const [under, alpha] of opacity.reverse()) {
      foreground = mix(foreground, under, alpha);
      background = mix(background, under, alpha);
    }
    return [foreground, background];
  };
  // Closing a docked drawer can replace the measured cell as columns reflow.
  const sample = (await locator.evaluate(read)) ?? (await locator.evaluate(read));
  assert(sample, "badge or text must be attached when its contrast is measured");
  const [foreground, background] = sample;
  return contrastRatio(foreground, background);
}

test("filter-hidden text retains contrast in light and dark", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await simulatedNode(page, 1);
  await page.waitForFunction(() => S.snap.conn.configLoaded);
  await page.evaluate(sample => {
    const record = [...sample];
    record[1] = 2;
    record[2] = String(BigInt(Date.now()) * 1000000n);
    record[6] = "CW";
    record[11] = ["POTA"];
    cluster.session.onJsonLine(JSON.stringify(record));
    editDraft(d => { d.cards = [RULES.cardFromRule({ slot: 1, action: "pass", expr: "BAND=20m AND MODE=CW" })]; });
  }, capture.filter(record => record[0] === "s")[1]);
  await page.mouse.move(0, 0);
  const row = page.locator(".stream .row.hidden");
  await row.waitFor();
  const call = row.locator(".c-dx b");
  assert.match(await call.evaluate(el => getComputedStyle(el).textDecorationLine), /line-through/);
  await row.locator(".why").filter({ hasText: "no Show" }).waitFor();
  for (const theme of ["light", "dark"]) {
    for (const contrast of ["standard", "high"]) {
      await page.evaluate(prefs => setPrefs(prefs), { theme, contrast });
      const minimum = contrast === "high" ? 7 : 4.5;
      for (const selector of [".c-time", ".c-dx b", ".why", ".mode", ".conf", ".ev"]) {
        const ratio = await textContrast(row.locator(selector));
        assert(ratio >= minimum, `${theme} ${contrast} ${selector}: ${ratio.toFixed(2)} < ${minimum}`);
      }
    }
  }
});

test("maximum-contrast confidence badges retain legible text in the list and details", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await simulatedNode(page, 1);
  await page.evaluate(sample => {
    for (const [i, confidence] of ["C", "?", "B"].entries()) {
      const record = [...sample];
      record[1] = i + 2;
      record[2] = String(BigInt(Date.now()) * 1000000n);
      record[16] = confidence;
      record[18] = [`K1ZZ${i}`, ...sample[18].slice(1)];
      cluster.session.onJsonLine(JSON.stringify(record));
    }
  }, capture.find(record => record[0] === "s"));
  const badge = (scope, letter) => scope.locator(".conf").getByText(letter, { exact: true });
  for (const theme of ["light", "dark"]) {
    await page.evaluate(theme => setPrefs({ theme, contrast: "high" }), theme);
    for (const [i, letter] of ["C", "?", "B"].entries()) {
      const row = page.getByRole("row").filter({ hasText: `K1ZZ${i}` });
      const listBadge = badge(row, letter);
      await listBadge.waitFor();
      const ratio = await textContrast(listBadge);
      assert(ratio >= 7, `${theme} ${letter}: ${ratio.toFixed(2)} < 7`);
      await row.click();
      const details = page.getByRole("dialog", { name: `Spot details for K1ZZ${i}` });
      const detailBadge = badge(details, letter);
      await detailBadge.waitFor();
      assert(await textContrast(detailBadge) >= 7, `${theme} ${letter} in spot details`);
      await button(details, "Close").click();
      await details.waitFor({ state: "detached" });
    }
  }
});

test("keyboard focus has a visible toolbar outline including search", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await simulatedNode(page, 1);
  for (const width of [1920, 320]) {
    await page.setViewportSize({ width, height: 900 });
    for (const theme of ["light", "dark"]) {
      for (const contrast of ["high", "standard"]) {
        const expected = await page.evaluate(prefs => {
          setPrefs(prefs);
          const toolbar = document.querySelector(".topbar");
          toolbar.tabIndex = -1;
          toolbar.focus();
          return [...toolbar.querySelectorAll("a[href], button, input")]
            .filter(el => el.getClientRects().length && !el.disabled).length;
        }, { theme, contrast });
        for (let i = 0; i < expected; i++) {
          await page.keyboard.press("Tab");
          const [name, style, thickness, ink, deck] = await page.evaluate(() => {
            const el = document.activeElement;
            const toolbar = el.closest(".topbar");
            if (!toolbar || !el.matches(":focus-visible")) return [];
            const cue = getComputedStyle(el.closest(".search") || el);
            return [el.getAttribute("aria-label") || el.textContent.trim(), cue.outlineStyle, parseFloat(cue.outlineWidth),
              cue.outlineColor, getComputedStyle(toolbar).backgroundColor];
          });
          assert(name, `Tab ${i + 1} at ${width}px must reach the toolbar`);
          assert(style === "solid" && thickness >= 2, `${width}px ${theme} ${contrast}: ${name} needs a visible ring`);
          // The maximum-contrast deck is solid. Standard mode has a gradient and is checked visually.
          if (contrast === "high") {
            const rgb = color => color.match(/\d+/g).slice(0, 3).map(Number);
            assert(contrastRatio(rgb(ink), rgb(deck)) >= 3, `${width}px ${theme} ${contrast}: ${name} focus contrast`);
          }
        }
      }
    }
  }
});

test("the desktop icon toolbar fits one row and keeps navigation and spot controls usable", async t => {
  const page = await openPage(t, { width: 1280, height: 900 }, false);
  await simulatedNode(page, 1);
  await page.evaluate(() => {
    Object.assign(cluster, { buildVersion: "261124-long-review-identifier", visitorIP: "203.255.255.254",
      nodeCall: "VE3LONG-15", loginCall: "VE3LONG-15" });
    cluster.changed();
    setPrefs({ textSize: "normal", contrast: "high" });
  });
  await page.locator(".bsub-ip").getByText("203.255.255.254", { exact: true }).waitFor();
  await page.evaluate(() => document.fonts.ready);
  const controls = ["Spots", "History", "Openings", "Filters (1 rule)", "Group repeats", "Pause live spots"];
  for (const width of [1280, 1320, 1321, 1400, 1401, 1440, 1700, 1701, 1920]) {
    await page.setViewportSize({ width, height: 900 });
    const layout = await page.locator(".topbar").evaluate(header => {
      const groups = Array.from(header.children, el => el.getBoundingClientRect());
      const centers = groups.map(rect => rect.y + rect.height / 2);
      const sizes = Array.from(header.querySelectorAll(".tool-btn"), el => [el.getAttribute("aria-label"), el.offsetWidth, el.offsetHeight]);
      return { spread: Math.max(...centers) - Math.min(...centers), sizes, overflow: document.documentElement.scrollWidth - innerWidth };
    });
    assert(layout.spread < 2, `toolbar wrapped at ${width}px`);
    assert.deepEqual(layout.sizes, controls.map(name => [name, 38, 38]));
    assert.equal(layout.overflow, 0);
  }
  await page.keyboard.press("Tab");
  const history = view(page, "History");
  await history.focus();
  await history.locator(".tool-tip").waitFor();
  await history.press("Enter");
  await page.locator('.views a[href="#history"][aria-current=page]').waitFor();
  await view(page, "Spots").click();

  const grouping = page.getByRole("switch", { name: "Group repeats", exact: true });
  const grouped = await grouping.getAttribute("aria-checked");
  await grouping.click();
  await page.locator(`.spot-tools [role="switch"][aria-checked="${grouped === "true" ? "false" : "true"}"]`).waitFor();
  await button(page, "Pause live spots").click();
  const resume = button(page, "Resume live spots");
  await resume.hover();
  assert.match(await resume.locator(".tool-tip").textContent(), /[0-9]+s$/);
  await resume.click();
  await button(page, "Pause live spots").waitFor();
  assert.deepEqual(await page.evaluate(() => window.commands.filter(c => /^(PAUSE|RESUME)/.test(c))), ["PAUSE 60", "RESUME"]);
});

test("Tight fits an extra spot row and keeps the desktop header controls usable", async t => {
  const page = await openPage(t, { width: 1065, height: 900 }, false);
  await simulatedNode(page);
  await page.evaluate(() => setPrefs({ showFilterSummary: false, density: "compact" }));
  const spot = page.locator(".stream .row").first();
  const all = page.locator(".bandstrip .bt.all");
  const band = page.locator(".bandstrip .bt").filter({ has: page.getByText("20m", { exact: true }) });
  const chart = band.locator(".bt-bars");
  const settings = page.getByRole("dialog", { name: "Settings", exact: true });
  const spacing = settings.getByRole("radiogroup", { name: "Spots header spacing", exact: true });
  const standard = spacing.getByRole("radio", { name: "Standard", exact: true });
  const tight = spacing.getByRole("radio", { name: "Tight", exact: true });

  await page.locator(".status-line").waitFor({ state: "detached" });
  await chart.waitFor();
  await page.evaluate(() => document.fonts.ready);
  const standardTop = (await spot.boundingBox()).y;
  const standardRow = (await spot.boundingBox()).height;
  const heading = page.locator(".stream .thead");
  const standardHeading = (await heading.boundingBox()).height;
  const count = await all.locator(".bc").textContent();
  assert.equal(count, "70");

  await button(page, "Settings").click();
  assert.equal(await standard.getAttribute("aria-checked"), "true");
  await tight.click();
  await button(settings, "Close settings").click();
  await chart.waitFor({ state: "hidden" });
  assert(standardTop - (await spot.boundingBox()).y >= 32);
  assert.equal((await spot.boundingBox()).height, standardRow);
  assert.equal((await heading.boundingBox()).height, standardHeading);
  assert.equal(await page.locator(".tool-btn").first().evaluate(el => el.offsetHeight), 38);
  assert.equal(await all.locator(".bc").textContent(), count);
  assert.equal(await all.locator(".bt-sub").count(), 0);
  assert.match(await all.locator(".bt-rate").textContent(), /^\d+\/m$/);

  await band.click();
  await band.and(page.locator('[aria-selected="true"]')).waitFor();
  await page.keyboard.press("Tab");
  await all.focus();
  await all.press("Enter");
  await all.and(page.locator('[aria-selected="true"]')).waitFor();
  assert.deepEqual(await all.evaluate(el => {
    const style = getComputedStyle(el);
    return [el.matches(":focus-visible"), style.outlineStyle, style.outlineOffset];
  }), [true, "solid", "-4px"]);
  await button(page, "Pause live spots").click();
  await all.getByText("paused", { exact: true }).waitFor();
  await button(page, "Resume live spots").click();
  await page.evaluate(() => editDraft(d => {
    d.cards = [RULES.cardFromRule({ slot: 1, action: "pass", expr: "BAND=40m AND MODE=CW" })];
  }));
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await page.locator(".stream .row.hidden").first().waitFor();
  await page.evaluate(() => discardDraft());
  await page.locator(".status-line").waitFor({ state: "detached" });

  const frequency = heading.locator('[data-column="freq"]');
  assert.equal(await frequency.getByRole("separator").count(), 0);
  const dx = heading.locator('[data-column="dx"]');
  const dxWidth = (await dx.boundingBox()).width;
  const grip = dx.getByRole("separator", { name: "Resize DX" });
  const { x, y, width, height } = await grip.boundingBox();
  const frequencyWidth = (await frequency.boundingBox()).width;
  await page.mouse.move(x + width - 1, y + height / 2);
  await page.mouse.down();
  await page.mouse.move(x + width + 23, y + height / 2, { steps: 8 });
  await page.mouse.up();
  await page.waitForFunction(expected => Math.round(document.querySelector('.stream .thead [data-column="dx"]').getBoundingClientRect().width) === expected,
    Math.round(dxWidth) + 24);
  assert.equal((await frequency.boundingBox()).width, frequencyWidth);

  for (const name of ["History", "Openings"]) {
    await view(page, name).click();
    await chart.waitFor();
  }
  await view(page, "Spots").click();
  await chart.waitFor({ state: "hidden" });
  await page.reload();
  await simulatedNode(page);
  await chart.waitFor({ state: "hidden" });
  await button(page, "Settings").click();
  assert.equal(await tight.getAttribute("aria-checked"), "true");
  await button(settings, "Close settings").click();

  for (const width of [761, 760, 320]) {
    await page.setViewportSize({ width, height: 900 });
    assert.equal((await all.boundingBox()).height, width > 760 ? 32 : 48);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width);
  }
  await page.setViewportSize({ width: 1065, height: 900 });
  await page.evaluate(() => setPrefs({ textSize: "xl" }));
  await page.locator('html[data-text="xl"]').waitFor();
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 1065);
  await inViewport(all.locator(".bt-rate"));
  await button(page, "Settings").click();
  await standard.click();
  await button(settings, "Close settings").click();
  await chart.waitFor();
});

test("Tight keeps the standard band strip on a wide touch screen", async t => {
  const page = await openPage(t, { width: 1065, height: 900 });
  await simulatedNode(page);
  const all = page.locator(".bandstrip .bt.all");
  const band = page.locator(".bandstrip .bt").filter({ has: page.getByText("20m", { exact: true }) });
  const standardHeight = (await all.boundingBox()).height;
  await page.evaluate(() => setPrefs({ tightSpotsHeader: true }));
  await page.locator(".app.tight-spots-header").waitFor();
  assert.equal(await page.evaluate(() => matchMedia("(pointer: coarse)").matches), true);
  assert.equal((await all.boundingBox()).height, standardHeight);
  assert.equal(await band.locator(".bt-bars").isVisible(), true);
  // Equal band widths belong to the desktop Tight header only (ADR-0432).
  assert.deepEqual(await page.locator(".bt-group").evaluate(g => [g.hasAttribute("data-eq"), g.style.getPropertyValue("--bt-w")]), [false, ""]);
});

for (const [density, height] of [["Comfortable", 44], ["Compact", 32]]) {
  test(`Small uses 28px spot rows without changing ${density} History rows`, async t => {
    const page = await openPage(t, { width: 1065, height: 900 }, false);
    await simulatedNode(page, 2);
    const spot = page.getByRole("region", { name: "Spots", exact: true }).locator(".row").first();
    const toolbarButton = page.locator(".topbar .tool-btn").first();
    const settings = page.getByRole("dialog", { name: "Settings", exact: true });
    const choices = settings.getByRole("radiogroup", { name: "Density", exact: true });
    const select = async name => {
      await button(page, "Settings").click();
      await choices.getByRole("radio", { name, exact: true }).click();
      await choices.getByRole("radio", { name, exact: true, checked: true }).waitFor();
      await button(settings, "Close settings").click();
      await settings.waitFor({ state: "hidden" });
    };
    const ink = () => spot.evaluate(el => {
      const bounds = el.getBoundingClientRect();
      const height = s => el.querySelector(s).getBoundingClientRect().height;
      return {
        call: getComputedStyle(el.querySelector(".c-dx b")).fontSize,
        confidence: height(".conf"), timestamp: height(".c-time"),
        cellsFit: Array.from(el.children, cell => cell.getBoundingClientRect())
          .every(cell => !cell.height || (cell.top >= bounds.top && cell.bottom <= bounds.bottom)),
      };
    });

    await page.evaluate(() => document.fonts.ready);
    await select(density);
    assert.equal((await spot.boundingBox()).height, height);
    const before = await ink();
    assert.equal(before.cellsFit, true);
    const buttonHeight = (await toolbarButton.boundingBox()).height;
    await page.setViewportSize({ width: 320, height: 600 });
    const narrowHeight = (await spot.boundingBox()).height;
    await select("Small");
    assert.equal((await spot.boundingBox()).height, narrowHeight);
    await page.setViewportSize({ width: 1065, height: 900 });
    assert.equal((await spot.boundingBox()).height, 28);
    assert.deepEqual(await ink(), before);
    assert.equal((await toolbarButton.boundingBox()).height, buttonHeight);

    await view(page, "History").click();
    const history = page.getByRole("region", { name: "History", exact: true });
    await button(history, "Search").click();
    const historyRow = history.locator(".row").first();
    await historyRow.waitFor();
    assert.equal((await historyRow.boundingBox()).height, height);

    await view(page, "Spots").click();
    await page.reload();
    await simulatedNode(page, 2);
    assert.equal((await spot.boundingBox()).height, 28);
    await button(page, "Settings").click();
    await choices.getByRole("radio", { name: "Small", exact: true, checked: true }).waitFor();
    await button(settings, "Close settings").click();
    await settings.waitFor({ state: "hidden" });
    await select(density);
    assert.equal((await spot.boundingBox()).height, height);
  });
}

test("Small applies to desktop Replay and keeps the base density on touch", async t => {
  for (const touch of [false, true]) {
    const page = await openPage(t, { width: 1065, height: 900 }, touch);
    await page.evaluate(records => {
      setPrefs({ density: "compact", smallSpotRows: true });
      cluster.startReplay(records.map(record => JSON.stringify(record)).join("\n"), "Local fixture");
      showView("stream", { connectOpen: false });
    }, capture);
    const spot = page.getByRole("region", { name: "Spots", exact: true }).locator(".row").first();
    await spot.waitFor();
    assert.equal(await page.evaluate(() => matchMedia("(pointer: coarse)").matches), touch);
    assert.equal((await spot.boundingBox()).height, touch ? 32 : 28);
  }
});

test("Spots uses the available height across the short-window breakpoint", async t => {
  const viewport = { width: 960, height: 681 };
  const page = await openPage(t, viewport, false);
  await simulatedNode(page);
  await page.evaluate(() => setPrefs({ smallSpotRows: true, tightSpotsHeader: true }));
  const spots = page.getByRole("region", { name: "Spots", exact: true });
  await page.locator(".tight-spots-header .small-spot-rows").waitFor();
  await page.evaluate(() => document.fonts.ready);

  const layout = () => spots.evaluate(section => {
    const table = section.querySelector(".spot-scroll");
    const tableBounds = table.getBoundingClientRect();
    const tableBottom = Math.min(tableBounds.bottom, innerHeight);
    // Without a notice the Spots footer is absent, so measure the list's own bottom.
    const footerBottom = (section.querySelector(".tfoot") || table).getBoundingClientRect().bottom;
    const panelBottom = section.closest(".main").getBoundingClientRect().bottom;
    const dockBottom = document.querySelector(".console").getBoundingClientRect().bottom;
    const visibleRows = Array.from(table.querySelectorAll(".row")).filter(row => {
      const { top, bottom } = row.getBoundingClientRect();
      return top >= tableBounds.top && bottom <= tableBottom;
    }).length;
    return { footerGap: panelBottom - footerBottom, dockBottom, visibleRows };
  });

  const before = await layout();
  assert.ok(before.visibleRows > 0, "the loaded Spots list must show rows");
  await page.setViewportSize({ ...viewport, height: 680 });
  const shorter = await layout();
  assert.ok(shorter.footerGap <= 2, `${shorter.footerGap}px of unused space below the Spots list`);
  assert.ok(shorter.dockBottom <= 680, "the collapsed command console must fit on screen");
  assert.ok(shorter.visibleRows >= before.visibleRows - 1,
    `a one-pixel resize reduced the visible rows from ${before.visibleRows} to ${shorter.visibleRows}`);
  await page.setViewportSize(viewport);
  assert.deepEqual(await layout(), before);
});

test("retired Band Map bookmarks follow unknown-route behavior", async t => {
  const page = await openPage(t, { width: 1280, height: 900 }, false);
  await page.goto(index + "#bandmap");
  await page.reload();
  await page.getByRole("dialog", { name: "Connect to GoCluster" }).waitFor();
  await simulatedNode(page, 1);
  await page.getByRole("region", { name: "Spots", exact: true }).waitFor();
  assert.deepEqual(await page.locator(".views a").evaluateAll(links => links.map(a => a.hash)),
    ["#stream", "#history", "#openings"]);
  await view(page, "History").click();
  const history = page.getByRole("region", { name: "History", exact: true });
  await history.waitFor();
  await page.evaluate(() => new Promise(resolve => {
    window.addEventListener("hashchange", () => resolve(), { once: true });
    location.hash = "bandmap";
  }));
  // The route changes state synchronously, before the scheduled render.
  assert.equal(await page.evaluate(() => S.view), "history");
  assert.equal(await history.isVisible(), true);
  assert.equal(await page.locator(".bandmap").count(), 0);
  await page.goBack();
  await page.waitForURL(index + "#history");
  await history.waitFor();
  await view(page, "Openings").click();
  await page.locator(".op-table").waitFor();
});

test("short landscape scrolls the page and keeps the three views operable", async t => {
  const page = await openPage(t, short);
  await simulatedNode(page);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), short.width);
  await page.mouse.move(short.width - 3, short.height - 3);
  await page.mouse.wheel(0, 1000);
  await page.waitForFunction(() => scrollY > 0);
  await inViewport(button(page, "Expand console"));
  await button(page, "Expand console").click();
  const cmd = page.getByRole("textbox", { name: "Cluster command" });
  await cmd.fill("SHOW HOLD");
  await cmd.press("Enter");
  await page.waitForFunction(() => window.commands.includes("SHOW HOLD"));
  assert.ok((await page.locator(".spot-scroll").boundingBox()).height >= 100);

  await view(page, "History").click();
  await page.getByLabel("Call, prefix or country", { exact: true }).fill("W1AW");
  await button(page, "Search").click();
  await page.locator(".hist .row").first().waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("region", { name: "History" }).waitFor();
  assert.equal(await page.getByLabel("Call, prefix or country", { exact: true }).inputValue(), "W1AW");
  assert.equal(await page.locator(".hist .row").count(), 2);

  await view(page, "Spots").click();
  await page.locator(".bandstrip .bt").filter({ has: page.getByText("20m", { exact: true }) }).click();
  // Phones show one band pane at a time (ADR-0442).
  await page.getByRole("radio", { name: "Bandmap", exact: true }).click();
  await page.locator(".bm-vspot").first().click();
  const details = page.getByRole("dialog", { name: /Spot details for/ });
  await details.waitFor();
  await button(details, "Close").click();
  await view(page, "Openings").click();
  await button(page, "20m to North America: 70 stations. 70 not rated").click();
  await page.getByRole("region", { name: "Spots" }).waitFor();
});

test("rotation keeps the Spots scrollport paused until the operator resumes", async t => {
  const page = await openPage(t, { width: 390, height: 844 });
  await simulatedNode(page);
  const spots = page.locator(".spot-scroll");
  await spots.evaluate(el => { el.scrollTop = 480; });
  await page.waitForFunction(() => S.freezeId === 70);
  await page.setViewportSize(short);
  await page.evaluate(() => window.feedSpots(71, 72));
  const newer = button(page, "2 newer spots");
  await newer.waitFor();
  assert.ok(await spots.evaluate(el => el.scrollTop > 60));
  assert.equal(await page.locator(".stream .row").first().getByText("W1A70").count(), 1);
  await newer.click();
  await page.waitForFunction(() => S.freezeId === 0);
  await page.locator(".stream .row").first().getByText("W1A72").waitFor();
});

test("a taller viewport can fit the paused list without resuming it", async t => {
  const page = await openPage(t, short);
  await simulatedNode(page, 5);
  await page.locator(".spot-scroll").evaluate(el => { el.scrollTop = el.scrollHeight; });
  await page.waitForFunction(() => S.freezeId === 5);
  await page.setViewportSize({ width: 390, height: 1100 });
  await page.waitForFunction(() => document.querySelector(".spot-scroll").scrollTop === 0);
  await page.evaluate(() => window.feedSpots(6, 6));
  await button(page, "1 newer spot").click();
  await page.waitForFunction(() => S.freezeId === 0);
  await page.locator(".stream .row").first().getByText("W1A06").waitFor();
});

test("PATHSAMPLES explains the live minimum without promising better accuracy", async t => {
  const page = await openPage(t, { width: 320, height: 568 });
  await simulatedNode(page);
  await button(page, "Settings").click();
  const minimum = page.getByLabel("Path ratings from live reports alone", { exact: true });
  await minimum.scrollIntoViewIfNeeded();
  await inViewport(minimum);
  assert.deepEqual(await minimum.locator("option").evaluateAll(list => list.map(o => o.value)), ["0", "25", "30", "40", "60"]);
  const hint = await minimum.locator("xpath=../..").locator(".hint").innerText();
  assert.match(hint, /may blend reports with SondaML or leave the path unrated/);
  assert.match(hint, /up or down and does not guarantee better accuracy/);
});

test("320 CSS-pixel reflow retains toolbar actions, filter edits and keyboard focus", async t => {
  const page = await openPage(t, { width: 320, height: 568 }, false);
  await simulatedNode(page);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  const filters = page.getByRole("button", { name: /^Filters/ });
  await filters.focus();
  await filters.press("Enter");
  const drawer = page.getByRole("dialog", { name: "Filters" });
  await drawer.waitFor();
  assert.equal(await drawer.getAttribute("aria-modal"), "true");
  assert.equal(await button(drawer, "Close filters").evaluate(el => el === document.activeElement), true);
  await button(drawer, "Rule actions").click();
  await drawer.getByRole("menuitem", { name: "Edit as expression" }).click();
  const expr = drawer.getByLabel("Expression", { exact: true });
  await expr.fill("MODE=RTTY");
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.waitForFunction(() => !document.querySelector(".drawer").hasAttribute("aria-modal"));
  assert.equal(await expr.evaluate(el => el === document.activeElement), true);
  await page.setViewportSize(short);
  await page.waitForFunction(() => document.querySelector(".drawer").hasAttribute("aria-modal"));
  assert.equal(await expr.inputValue(), "MODE=RTTY");
  assert.equal(await expr.evaluate(el => el === document.activeElement), true);
  await button(drawer, "Apply").scrollIntoViewIfNeeded();
  await inViewport(button(drawer, "Apply"));
  await page.keyboard.press("Escape");
  await drawer.waitFor({ state: "hidden" });
  assert.equal(await filters.evaluate(el => el === document.activeElement), true);
  await page.setViewportSize({ width: 320, height: 568 });
  await button(page, "Activity and bulletins").click();
  await button(page.getByRole("dialog", { name: "Activity" }), "Close").click();
  await button(page, "Settings").click();
  await button(page.getByRole("dialog", { name: "Settings" }), "Close settings").click();
  await button(page, "Cluster login and connection").click();
  const connect = page.getByRole("dialog", { name: "Connect to GoCluster" });
  await page.setViewportSize(short);
  await button(connect, "Replay the pilot capture").scrollIntoViewIfNeeded();
  await inViewport(button(connect, "Replay the pilot capture"));
  await button(connect, "Close").click();
});

test("Post a spot can be completed after the visible viewport contracts", async t => {
  const page = await openPage(t, { width: 390, height: 844 });
  await simulatedNode(page);
  const post = button(page, "Post a spot");
  await post.focus();
  await post.press("Enter");
  const dialog = page.getByRole("dialog", { name: "Post a spot" });
  await dialog.getByLabel("Frequency (kHz)").fill("14025");
  await dialog.getByLabel("Callsign heard").fill("W1AW");
  const comment = dialog.getByLabel("Comment");
  await comment.fill("UP 2");
  await page.setViewportSize(short);
  // Model a keyboard reducing the visual viewport without changing the layout viewport.
  await page.evaluate(() => {
    Object.defineProperties(visualViewport, {
      height: { configurable: true, value: 130 },
      offsetTop: { configurable: true, value: 24 },
    });
    visualViewport.dispatchEvent(new Event("resize"));
  });
  await page.waitForFunction(() => {
    const panel = document.querySelector("dialog[open]").getBoundingClientRect();
    const input = document.getElementById("pt").getBoundingClientRect();
    return Math.abs(panel.y - 24) < 1 && Math.abs(panel.height - 130) < 1 && input.top >= 24 && input.bottom <= 154;
  });
  assert.equal(await comment.inputValue(), "UP 2");
  await inViewport(comment);
  await dialog.evaluate(el => el.scrollTop = el.scrollHeight);
  await inViewport(button(dialog, "Post spot"));
  await button(dialog, "Post spot").click();
  await dialog.waitFor({ state: "hidden" });
  assert.equal(await page.evaluate(() => window.commands.filter(cmd => cmd.startsWith("DX ")).join()), "DX 14025.00 W1AW UP 2");
  assert.equal(await post.evaluate(el => el === document.activeElement), true);
});

test("desktop keeps a docked console and nonmodal side panel", async t => {
  const page = await openPage(t, { width: 1440, height: 1000 }, false);
  await simulatedNode(page);
  await button(page, "Expand console").click();
  await page.getByRole("button", { name: /^Filters/ }).click();
  const drawer = page.getByRole("dialog", { name: "Filters" });
  await drawer.waitFor();
  assert.equal(await drawer.getAttribute("aria-modal"), null);
  assert.equal(await page.evaluate(() => document.documentElement.scrollHeight), 1000);
  await inViewport(button(page, "Collapse console"));
  await view(page, "History").click();
  await page.getByRole("region", { name: "History" }).waitFor();
});

// Who spots me (ADR-0428): the chip, ears and both rail sections at the four
// layouts. The simulated node answers with the shared Go golden record.
async function whoSpotsMeNode(page, count = 12) {
  await simulatedNode(page, count);
  const golden = readFileSync(path.resolve(__dirname, "../../../telnet/testdata/whospotsme_record.golden.json"), "utf8");
  await page.evaluate(golden => {
    cluster.session.hello = { whospotsme: true };
    cluster.hello = cluster.session.hello;
    cluster.whoStart();
    const id = window.commands.findLast(c => c.startsWith("WHOSPOTSME ID ")).split(" ").at(-1);
    const record = JSON.parse(golden);
    record[1] = id;
    cluster.session.onJsonLine(JSON.stringify(record));
  }, golden);
  await page.waitForFunction(() => !!cluster.whoView());
  await page.locator(".who-chip").waitFor();
}
const noOverflow = (page, selector) => page.locator(selector).evaluateAll(list => list.filter(el => el.scrollWidth > el.clientWidth + 1).map(el => el.className));

test("the Who spots me chip keeps the desktop toolbar on one row", async t => {
  const page = await openPage(t, { width: 1280, height: 900 }, false);
  await whoSpotsMeNode(page, 1);
  await page.evaluate(() => {
    Object.assign(cluster, { buildVersion: "261124-long-review-identifier", visitorIP: "203.255.255.254", nodeCall: "VE3LONG-15", loginCall: "VE3LONG-15" });
    cluster.changed();
  });
  await page.evaluate(() => document.fonts.ready);
  for (const width of [1280, 1320, 1400, 1440, 1700, 1920]) {
    await page.setViewportSize({ width, height: 900 });
    const layout = await page.locator(".topbar").evaluate(header => {
      const centers = Array.from(header.children, el => { const r = el.getBoundingClientRect(); return r.y + r.height / 2; });
      const chip = header.querySelector(".who-chip").getBoundingClientRect();
      return { spread: Math.max(...centers) - Math.min(...centers), overflow: document.documentElement.scrollWidth - innerWidth, chip: chip.width > 0 && chip.right <= innerWidth };
    });
    assert(layout.spread < 2, `toolbar wrapped at ${width}px`);
    assert.equal(layout.overflow, 0, `page overflows at ${width}px`);
    assert(layout.chip, `chip not visible at ${width}px`);
  }
  await button(page, "Heard in 7 countries · 2 bands in the last 10 minutes").click();
  const pop = page.getByRole("region", { name: "Who spots you" });
  await pop.waitFor();
  await inViewport(pop);
});

for (const [name, viewport, touch] of [["desktop", { width: 1440, height: 900 }, false], ["1080", { width: 1080, height: 800 }, false], ["narrow portrait", { width: 390, height: 844 }, true], ["320", { width: 320, height: 568 }, false]]) {
  test(`Who spots me ears and rail sections fit the ${name} layout`, async t => {
    const page = await openPage(t, viewport, touch);
    await whoSpotsMeNode(page);
    await page.locator(".stream .row .ear-mark").first().waitFor();
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), 0);
    assert.deepEqual(await noOverflow(page, ".stream .row .c-dx"), []);
    await page.evaluate(() => { location.hash = "stream"; showView("stream", { focusBand: "20m", focusCont: "", openingFocus: null }); });
    // Phones show the rail as the Openings pane (ADR-0442).
    const narrow = viewport.width <= 760;
    const openings = page.getByRole("radio", { name: "Openings, heard on 20m", exact: true });
    if (narrow) await openings.click();
    const block = page.locator(".op-rail .rail-scroll > .heard-me");
    await block.waitFor();
    await block.scrollIntoViewIfNeeded();
    assert.deepEqual(await noOverflow(page, ".op-rail .heard-me, .op-rail .heard-me .hm-head, .op-rail .rail-title > span:first-child, .op-rail .hm-title"), []);
    await button(page, "Hide Heard me section").click();
    await button(page, "Hide Openings section").click();
    await page.locator(".op-hidden-row").waitFor();
    await page.locator(".heard-me.hidden-row").waitFor();
    // The longest folded label: a three-digit band and an active focus cue.
    await page.evaluate(() => set({ focusBand: "160m", focusCont: "EU", openingFocus: { band: "160m", cont: "EU", rail: true } }));
    await page.locator(".op-hidden-row .op-active-dot").waitFor();
    assert.deepEqual(await noOverflow(page, ".op-rail .rail-title, .op-rail .heard-me .hm-head, .op-hidden-label, .op-rail .hm-title"), []);
    await page.evaluate(() => set({ focusBand: "20m", focusCont: "", openingFocus: null }));
    await page.locator(".op-hidden-row .op-active-dot").waitFor({ state: "detached" });
    assert.deepEqual(await noOverflow(page, ".op-rail .rail-title, .op-rail .heard-me .hm-head, .op-hidden-label, .op-rail .hm-title"), []);
    await inViewport(button(page, "Show Openings section"));
    await inViewport(button(page, "Show Heard me section"));
    if (narrow) {
      // The Openings segment carries the ear; the rail has no collapse button.
      assert.equal(await button(page, "Collapse Openings rail").count(), 0);
      await inViewport(openings.locator(".pane-ear"));
    } else {
      await button(page, "Collapse Openings rail").click();
      const strip = button(page, "Expand Openings rail, heard on 20m");
      await strip.waitFor();
      await strip.locator(".op-strip-ear").waitFor();
      await inViewport(strip.locator(".op-strip-ear"));
    }
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), 0);
  });
}

// Phone band panes (ADR-0442): with a band focused at 760px and narrower, a
// switch under the band strip shows Spots, Bandmap or Openings one at a time.
// Hidden panes stay laid out under visibility: hidden, so "shown" here means
// visible to Playwright, a non-zero box and not visibility: hidden.
const phone = { width: 375, height: 812 };
const pane = (page, name) => page.getByRole("radio", { name, exact: true });
const shownPanes = page => page.locator(".band-panes > *").evaluateAll(list => list.filter(el => {
  const r = el.getBoundingClientRect();
  return r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== "hidden";
}).map(el => el.classList[0]));
async function expectPane(page, cls) {
  await page.waitForFunction(cls => {
    const shown = [...document.querySelectorAll(".band-panes > *")].filter(el => getComputedStyle(el).visibility !== "hidden" && el.getBoundingClientRect().height > 0);
    return shown.length === 1 && shown[0].classList.contains(cls);
  }, cls);
  assert.deepEqual(await shownPanes(page), [cls]);
  assert.ok(await page.locator(".band-panes > ." + cls).isVisible());
}
const focus20m = page => page.evaluate(() => { location.hash = "stream"; showView("stream", { focusBand: "20m", focusCont: "", openingFocus: null }); });
const checkedPane = page => page.evaluate(() => {
  const el = document.activeElement;
  return el?.closest(".pane-switch") && el.getAttribute("aria-checked") === "true" ? el.textContent.trim() : null;
});
// Stations on a band: [band, first kHz, step kHz, count, call prefix].
async function feedStations(page, plan, firstId = 1000) {
  await page.evaluate(({ records, plan, firstId }) => {
    const sample = records.find(record => record[0] === "s");
    let id = firstId;
    for (const [band, lo, step, n, prefix] of plan) for (let i = 0; i < n; i++) {
      const record = [...sample];
      record[1] = id++;
      record[2] = String(BigInt(Date.now() - 1000) * 1000000n);
      record[3] = lo + i * step;
      record[5] = band;
      record[6] = "CW";
      record[18] = [prefix + i, ...sample[18].slice(1)];
      cluster.session.onJsonLine(JSON.stringify(record));
    }
  }, { records: capture, plan, firstId });
}
// Wait for the fed rows, then for the map to settle as the reproductions did.
async function settledMap(page, rows) {
  await page.waitForFunction(rows => document.querySelectorAll(".bm-vspot").length >= rows, rows);
  await page.waitForTimeout(400);
}
const topMapRow = page => page.evaluate(() => {
  const port = document.querySelector(".bm-vscroll").getBoundingClientRect();
  return [...document.querySelectorAll(".bm-vspot")].map(el => [el.dataset.call || el.textContent.trim().split(/\s/)[0], Math.round(el.getBoundingClientRect().top - port.top)])
    .filter(([, top]) => top >= -1).sort((a, b) => a[1] - b[1])[0];
});
const mapRowsInView = page => page.evaluate(() => {
  const port = document.querySelector(".bm-vscroll").getBoundingClientRect();
  return [...document.querySelectorAll(".bm-vspot")].filter(el => { const r = el.getBoundingClientRect(); return r.bottom > port.top && r.top < port.bottom; }).length;
});

test("phone band focus shows one pane at a time", async t => {
  const page = await openPage(t, phone);
  await simulatedNode(page);
  await focus20m(page);
  await expectPane(page, "stream");
  const first = await page.locator(".stream .row").first().boundingBox();
  assert.ok(first.y <= 300, `first spot at ${first.y}`);
  assert.equal(await pane(page, "Spots").getAttribute("aria-checked"), "true");

  await pane(page, "Bandmap").click();
  await expectPane(page, "bm-rail");
  assert.equal(await page.evaluate(() => S.prefs.phonePane), "bandmap");
  await page.locator(".bm-vspot").first().click();
  const details = page.getByRole("dialog", { name: /Spot details for/ });
  await details.waitFor();
  await button(details, "Close").click();

  await page.evaluate(() => setPrefs({ opCollapsed: true }));
  await pane(page, "Openings").click();
  await expectPane(page, "op-rail");
  assert.equal(await page.locator(".op-rail.collapsed").count(), 0);
  assert.equal(await button(page, "Collapse Openings rail").count(), 0);
  assert.equal(await page.evaluate(() => S.prefs.opCollapsed), true);

  // Selecting a continent shows its spots and moves focus to the switch.
  await page.locator(".op-card").filter({ hasText: "North America" }).click();
  await expectPane(page, "stream");
  assert.deepEqual(await page.evaluate(() => [S.focusCont, S.prefs.phonePane]), ["NA", "spots"]);
  assert.equal(await checkedPane(page), "Spots");
  // Clearing the active continent stays on Openings.
  await pane(page, "Openings").click();
  await page.locator(".op-card.on").click();
  await expectPane(page, "op-rail");
  assert.equal(await page.evaluate(() => S.focusCont), "");

  // Band strip taps and ] keep the saved pane.
  await pane(page, "Bandmap").click();
  await page.locator(".bandstrip .bt").filter({ has: page.getByText("40m", { exact: true }) }).click();
  await expectPane(page, "bm-rail");
  assert.equal(await page.evaluate(() => S.focusBand), "40m");
  await page.evaluate(() => document.activeElement.blur());
  await page.keyboard.press("]");
  await page.waitForFunction(() => S.focusBand !== "40m");
  await expectPane(page, "bm-rail");

  // Openings-view controls show the pane they name.
  await view(page, "Openings").click();
  await page.locator(".op-table").waitFor();
  await button(page, "20m to North America: 70 stations. 70 not rated").click();
  await expectPane(page, "stream");
  assert.equal(await page.evaluate(() => S.prefs.phonePane), "spots");
  await page.waitForFunction(() => document.activeElement?.closest(".pane-switch"));
  assert.equal(await checkedPane(page), "Spots");
  await view(page, "Openings").click();
  await page.locator('.op-band-btn[title="Open 20m bandmap"]').click();
  await expectPane(page, "bm-rail");

  // The saved pane survives a reload; an unknown value means Spots.
  assert.equal(await page.evaluate(() => JSON.parse(localStorage.getItem("gcui.prefs")).phonePane), "bandmap");
  await page.reload();
  await page.getByRole("dialog", { name: "Connect to GoCluster" }).waitFor();
  await simulatedNode(page);
  await focus20m(page);
  await expectPane(page, "bm-rail");
  await page.evaluate(() => setPrefs({ phonePane: "x" }));
  await expectPane(page, "stream");
  assert.equal(await pane(page, "Spots").getAttribute("aria-checked"), "true");

  // Forget clears it.
  await page.evaluate(() => setPrefs({ phonePane: "openings" }));
  await button(page, "Settings").click();
  const forget = button(page, "Forget this browser's display settings");
  await forget.scrollIntoViewIfNeeded();
  await Promise.all([page.waitForEvent("load"), forget.click()]);
  assert.equal(await page.evaluate(() => [localStorage.getItem("gcui.prefs"), S.prefs.phonePane].join()), ",spots");
});

test("phone band panes keep the list, bandmap and rail state while hidden", async t => {
  const page = await openPage(t, phone);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await simulatedNode(page);
  await focus20m(page);
  await expectPane(page, "stream");

  // A paused list keeps its pause and offset, and the switch says so.
  const spots = page.locator(".spot-scroll");
  await spots.evaluate(el => { el.scrollTop = 480; });
  await page.waitForFunction(() => S.freezeId === 70);
  await pane(page, "Spots, paused").waitFor();
  assert.equal(await pane(page, "Spots, paused").locator(".pane-dot").count(), 1);
  await pane(page, "Bandmap").click();
  await expectPane(page, "bm-rail");
  await page.evaluate(() => window.feedSpots(71, 72));
  await pane(page, "Spots, paused").click();
  await expectPane(page, "stream");
  assert.equal(await spots.evaluate(el => el.scrollTop), 480);
  assert.equal(await page.evaluate(() => S.freezeId), 70);
  await button(page, "2 newer spots").click();
  await pane(page, "Spots").waitFor();
  assert.equal(await page.locator(".pane-dot").count(), 0);

  // A rebuilt list is live: pause at 20m, then All, then 20m (review V1).
  await spots.evaluate(el => { el.scrollTop = 480; });
  await pane(page, "Spots, paused").waitFor();
  await page.locator(".bandstrip .bt.all").click();
  await page.locator(".bandstrip .bt").filter({ has: page.getByText("20m", { exact: true }) }).click();
  await pane(page, "Spots").waitFor();
  assert.ok(await page.evaluate(() => S.freezeId !== 0), "the global freeze outlives the rebuilt list");

  // A data reset unpauses the list without a scroll event (review R1).
  await page.locator(".spot-scroll").evaluate(el => { el.scrollTop = 480; });
  await pane(page, "Spots, paused").waitFor();
  await page.evaluate(records => cluster.startReplay(records.map(record => JSON.stringify(record)).join("\n"), "Local fixture"), capture);
  await pane(page, "Spots").waitFor();

  // The bandmap keeps its zoom across a round trip.
  await page.reload();
  await page.getByRole("dialog", { name: "Connect to GoCluster" }).waitFor();
  await simulatedNode(page);
  await focus20m(page);
  await pane(page, "Bandmap").click();
  await button(page, "Zoom in").click();
  await page.waitForFunction(() => document.querySelector(".bm-zoom span").textContent !== "2×");
  const zoom = await page.locator(".bm-zoom span").innerText();
  await pane(page, "Spots").click();
  await expectPane(page, "stream");
  await pane(page, "Bandmap").click();
  await expectPane(page, "bm-rail");
  assert.equal(await page.locator(".bm-zoom span").innerText(), zoom);

  // So does the 10m range.
  await feedStations(page, [["10m", 28010, 5, 4, "K10A"], ["10m", 28800, 5, 4, "K10U"]]);
  await page.evaluate(() => set({ focusBand: "10m" }));
  await expectPane(page, "bm-rail");
  await button(page, "Upper").click();
  await pane(page, "Openings").click();
  await expectPane(page, "op-rail");
  await pane(page, "Bandmap").click();
  await expectPane(page, "bm-rail");
  assert.match(await button(page, "Upper").getAttribute("class"), /\bon\b/);
});

for (const [name, run] of [
  // (a) A band change while Spots shows lands the map once it is shown.
  ["lands at the first row after a band change", async page => {
    await feedStations(page, [["20m", 14005, 7, 45, "K20A"], ["40m", 7020, 4, 40, "K40A"]]);
    await settledMap(page, 46);
    await page.locator(".bm-vscroll").evaluate(el => { el.scrollTop = 1500; });
    await page.waitForTimeout(200);
    await pane(page, "Spots").click();
    await page.locator(".bandstrip .bt").filter({ has: page.getByText("40m", { exact: true }) }).click();
    await page.waitForTimeout(400);
    await pane(page, "Bandmap").click();
    await expectPane(page, "bm-rail");
    const landed = await page.evaluate(() => {
      const port = document.querySelector(".bm-vscroll");
      const first = Math.min(...[...document.querySelectorAll(".bm-vspot")].map(el => el.getBoundingClientRect().top - port.getBoundingClientRect().top + port.scrollTop));
      return { top: port.scrollTop, first: Math.round(first) };
    });
    assert.equal(landed.top, landed.first - 24, JSON.stringify(landed));
  }],
  // (b) Rows that arrive while Spots shows keep the top row in place.
  ["keeps the top row as rows arrive", async page => {
    await feedStations(page, [["20m", 14005, 7, 45, "K20A"]]);
    await settledMap(page, 46);
    await page.locator(".bm-vscroll").evaluate(el => { el.scrollTop = 900; });
    await page.waitForTimeout(300);
    const before = await topMapRow(page);
    await pane(page, "Spots").click();
    await feedStations(page, [["20m", 14006, 0.3, 12, "N0NEW"]], 2000);
    await page.waitForTimeout(1500);
    await pane(page, "Bandmap").click();
    await expectPane(page, "bm-rail");
    await page.waitForTimeout(300);
    // Anchoring settles within half a pixel, so the offset may round by 1.
    const after = await topMapRow(page);
    assert.equal(after[0], before[0]);
    assert.ok(Math.abs(after[1] - before[1]) <= 1, JSON.stringify({ before, after }));
  }],
  // (c) A crowded band scrolled to its end still pages rows into view.
  ["pages a crowded band", async page => {
    await feedStations(page, [["20m", 14001, 1.1, 300, "K20C"]]);
    await settledMap(page, 1);
    await page.locator(".bm-vscroll").evaluate(el => { el.scrollTop = el.scrollHeight; });
    await page.waitForTimeout(300);
    await pane(page, "Spots").click();
    await page.waitForTimeout(1500);
    await pane(page, "Bandmap").click();
    await expectPane(page, "bm-rail");
    await page.waitForTimeout(300);
    assert.ok(await mapRowsInView(page) > 0);
  }],
]) {
  test(`phone Bandmap pane ${name} while hidden`, async t => {
    const page = await openPage(t, phone);
    await page.emulateMedia({ reducedMotion: "reduce" });
    await simulatedNode(page, 1);
    await page.evaluate(() => setPrefs({ phonePane: "bandmap" }));
    await focus20m(page);
    await expectPane(page, "bm-rail");
    await run(page);
  });
}

test("phone band panes move focus, show the ear and leave wide screens alone", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await whoSpotsMeNode(page);
  await page.evaluate(() => setPrefs({ opCollapsed: true }));
  await focus20m(page);
  await page.locator(".bm-rail").waitFor();
  // Wide: no switch, three panes side by side, and the saved collapse applies.
  assert.equal(await page.locator(".pane-switch").isVisible(), false);
  assert.deepEqual((await shownPanes(page)).sort(), ["bm-rail", "op-rail", "stream"]);
  await page.locator(".op-rail.collapsed").waitFor();

  // Focus in a pane that hides on the way to a phone moves to the switch.
  await button(page, "Zoom in").focus();
  await page.setViewportSize(phone);
  await expectPane(page, "stream");
  await page.waitForFunction(() => document.activeElement?.closest(".pane-switch") && document.activeElement.getAttribute("aria-checked") === "true");
  assert.equal(await checkedPane(page), "Spots");

  // Heard on the focused band: the Openings segment carries the ear.
  const openings = pane(page, "Openings, heard on 20m");
  await openings.locator(".pane-ear").waitFor();
  await openings.click();
  await expectPane(page, "op-rail");
  assert.equal(await page.locator(".op-rail.collapsed").count(), 0);

  // A Heard-in row opens the Bandmap pane.
  await page.locator(".who-chip").click();
  await page.getByRole("button", { name: /Open the 20m band map$/ }).click();
  await expectPane(page, "bm-rail");

  // Forced colours: the checked segment keeps a visible border.
  await page.emulateMedia({ forcedColors: "active" });
  const borders = await page.locator(".pane-switch button").evaluateAll(list => {
    const probe = document.createElement("i");
    probe.style.color = "Canvas";
    document.body.append(probe);
    const canvas = getComputedStyle(probe).color;
    probe.remove();
    return list.map(el => ({ on: el.getAttribute("aria-checked") === "true", visible: getComputedStyle(el).borderTopColor !== canvas && getComputedStyle(el).borderTopStyle !== "none" }));
  });
  assert.deepEqual(borders.map(b => b.visible), borders.map(b => b.on));
  await page.emulateMedia({ forcedColors: "none" });

  // Back on a wide screen the saved pane is kept for the next phone visit.
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.locator(".op-rail.collapsed").waitFor();
  assert.deepEqual((await shownPanes(page)).sort(), ["bm-rail", "op-rail", "stream"]);
  await page.setViewportSize(phone);
  await expectPane(page, "bm-rail");

  // Phones remove the Openings collapse controls; focus on them moves to the switch too.
  for (const [control, saved, checked] of [["Expand Openings rail, heard on 20m", "bandmap", "Bandmap"], ["Collapse Openings rail", "openings", "Openings"]]) {
    await page.evaluate(([collapsed, saved]) => setPrefs({ opCollapsed: collapsed, phonePane: saved }), [control.startsWith("Expand"), saved]);
    await page.setViewportSize({ width: 1440, height: 900 });
    await button(page, control).focus();
    await page.setViewportSize(phone);
    await page.waitForFunction(() => document.activeElement?.closest(".pane-switch"));
    assert.equal(await checkedPane(page), checked, control);
  }
});

// The phone header puts search beside the view buttons (ADR-0442). Heights
// are the measured layouts with the Heard-in chip at each country count.
test("phone header puts search beside the view buttons", async t => {
  const page = await openPage(t, phone);
  await whoSpotsMeNode(page);
  await page.evaluate(() => document.fonts.ready);
  const limits = { 320: { 7: 202, 25: 202, 123: 202 }, 360: { 7: 116, 25: 116, 123: 156 }, 375: { 7: 116, 25: 116, 123: 116 } };
  for (const countries of [7, 25, 123]) {
    await page.evaluate(n => {
      const original = cluster.whoView;
      cluster.whoView = now => ({ ...original.call(cluster, now), countries: n });
      cluster.changed?.();
      notify(true);
    }, countries);
    await page.locator(".who-chip .wc-short").getByText(String(countries), { exact: true }).waitFor();
    for (const width of [320, 360, 375]) {
      await page.setViewportSize({ width, height: 812 });
      const m = await page.evaluate(() => {
        const box = el => el.getBoundingClientRect();
        const header = box(document.querySelector(".topbar"));
        const search = box(document.querySelector(".topbar .search"));
        const views = box(document.querySelector(".topbar .views"));
        return { height: Math.round(header.height), search: search.y + search.height / 2, views: views.y + views.height / 2, last: search.bottom >= Math.max(...[...document.querySelector(".topbar").children].map(el => box(el).bottom)) - 1, overflow: document.documentElement.scrollWidth - innerWidth };
      });
      assert.ok(m.height <= limits[width][countries], `${width}px, ${countries} countries: ${m.height}`);
      assert.equal(m.overflow, 0, `${width}px overflows`);
      if (width === 375 || (width === 360 && countries === 25)) {
        assert.ok(Math.abs(m.search - m.views) <= 4, `${width}px: search is not beside the view buttons`);
        assert.ok(m.height <= 120, `${width}px: ${m.height}`);
      }
      if (width === 320) assert.ok(m.last, "search is not on the last row at 320px");
    }
  }
});

test("Heard-in chip shows its count at 1100px and narrower", async t => {
  const page = await openPage(t, { width: 1000, height: 800 }, false);
  await whoSpotsMeNode(page);
  const chip = page.locator(".who-chip");
  for (const [width, short] of [[1000, true], [390, true], [1440, false]]) {
    await page.setViewportSize({ width, height: 800 });
    assert.equal(await chip.locator(".wc-short").isVisible(), short, `${width}px short`);
    assert.equal(await chip.locator(".wc-long").isVisible(), !short, `${width}px long`);
    if (short) assert.equal(await chip.locator(".wc-short").innerText(), "7");
  }
  await page.setViewportSize({ width: 1000, height: 800 });
  await page.evaluate(() => { cluster.whoView = () => null; notify(true); });
  await chip.locator(".wc-short").getByText("—").waitFor();
  assert.ok(await chip.locator(".wc-short").isVisible());
  await page.evaluate(() => { cluster.whoView = now => ({ call: "TEST", windowMin: 10, countries: 0, bands: new Map() }); notify(true); });
  await page.locator(".who-chip.zero").waitFor();
  assert.equal(await chip.locator(".wc-short, .wc-long").count(), 0);
});

// Columns that fit the list (ADR-0449). Playwright hides scrollbars unless told
// not to, and a scrollbar takes width from the list.
let barBrowser;
after(async () => { await (await barBrowser)?.close(); });
async function fitPage(t, width, { touch = false, height = 900, count = 70 } = {}) {
  barBrowser ??= chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || undefined, ignoreDefaultArgs: ["--hide-scrollbars"] });
  const page = await (await barBrowser).newPage({ viewport: { width, height }, isMobile: touch, hasTouch: touch, reducedMotion: "reduce" });
  page.setDefaultTimeout(5000);
  t.after(() => page.close());
  await page.goto(index);
  await page.getByRole("dialog", { name: "Connect to GoCluster" }).waitFor();
  await simulatedNode(page, count);
  return page;
}
const sampleBand = capture.find(record => record[0] === "s")[5];
const HIDE_ORDER = ["cmt", "distance", "clubRank", "via", "azimuth", "de", "rep", "time", "where", "conf", "mode", "path"];
const MIN_WIDTHS = { time: 62, mode: 58, dx: 104, freq: 88, rep: 56, conf: 48, path: 44, azimuth: 52, de: 96, via: 66, where: 180, clubRank: 46, cmt: 100, distance: 96 };
const setMinimum = cols => 35 + 12 * (cols.length - 1) + cols.reduce((sum, k) => sum + MIN_WIDTHS[k], 0);
const listState = page => page.evaluate(() => {
  const list = document.querySelector(".stream .spot-scroll");
  return {
    cols: [...document.querySelectorAll(".stream .thead > .th")].map(el => el.dataset.column),
    over: list.scrollWidth - list.clientWidth, bar: list.offsetWidth - list.clientWidth,
  };
});
// Waits until the list's columns and widths have stopped changing for 100 ms, with no redraw queued.
const settle = page => page.evaluate(() => new Promise(done => {
  let last = "", since = performance.now();
  const tick = () => {
    const list = document.querySelector(".spot-scroll"), rail = document.querySelector(".op-rail");
    const now = [innerWidth, list.clientWidth, list.clientHeight, rail?.offsetWidth, ...[...document.querySelectorAll(".thead > .th")].map(el => el.dataset.column + el.offsetWidth)].join();
    if (renderQueued || now !== last) { last = now; since = performance.now(); }
    if (performance.now() - since > 100) done(); else requestAnimationFrame(tick);
  };
  requestAnimationFrame(tick);
}));
async function showList(page, { width, band = "ALL", drawer = null }) {
  if (width) await page.setViewportSize({ width, height: page.viewportSize().height });
  await page.evaluate(({ band, drawer }) => set({ focusBand: band, drawer, selSpot: drawer === "spot" ? cluster.sample.at(-1) : null }), { band, drawer });
  await settle(page);
  return listState(page);
}
async function dragEdge(page, k, dx, { release = true } = {}) {
  const grip = await page.locator(`.stream .th-${k} .resize-grip`).boundingBox();
  const x = grip.x + grip.width / 2, y = grip.y + grip.height / 2;
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + dx, y, { steps: 4 });
  if (release) await page.mouse.up();
  await settle(page);
}

test("Spots shows the columns that fit, with no sideways scroll", async t => {
  const page = await fitPage(t, 1440);
  const cases = {
    1440: ["time mode dx freq rep conf path azimuth de where clubRank", "time mode dx freq rep conf path azimuth de where", "time mode dx freq rep conf path where",
      "time mode dx freq rep conf path de where", "mode dx freq conf path where", "mode dx freq conf path"],
    1280: ["time mode dx freq rep conf path azimuth de where clubRank", "time mode dx freq rep conf path where", "mode dx freq conf path where",
      "time mode dx freq conf path where", "mode dx freq conf path", "dx freq path"],
    1024: ["time mode dx freq rep conf path azimuth de where", "time mode dx freq rep conf path azimuth de where", "time mode dx freq rep conf path azimuth de where",
      "mode dx freq conf path", "mode dx freq conf path where", "mode dx freq conf path where"],
    900: ["time mode dx freq rep conf path where", "time mode dx freq rep conf path where", "time mode dx freq rep conf path where",
      "mode dx freq path", "mode dx freq conf path", "mode dx freq conf path"],
    768: ["time mode dx freq conf path where", "time mode dx freq conf path where", "time mode dx freq conf path where",
      "dx freq", "mode dx freq path", "mode dx freq path"],
  };
  for (const [width, sets] of Object.entries(cases)) {
    let i = 0;
    for (const band of ["ALL", sampleBand]) for (const drawer of [null, "spot", "filters"]) {
      const state = await showList(page, { width: Number(width), band, drawer });
      const label = `${width}px ${band} ${drawer}`;
      assert.ok(state.bar > 0, `${label}: the list has no scrollbar, so the case proves less`);
      assert.equal(state.cols.join(" "), sets[i++], label);
      assert.equal(state.over, 0, `${label} scrolls sideways`);
    }
  }
  // Columns return as soon as there is room.
  assert.equal((await showList(page, { width: 1440, band: sampleBand, drawer: "spot" })).cols.length, 6);
  assert.equal((await showList(page, { band: sampleBand })).cols.length, 9);
  assert.equal((await showList(page, { width: 1920 })).cols.length, 11);
});

test("Extra large text fits columns by layout width", async t => {
  const page = await fitPage(t, 1440);
  await page.evaluate(() => setPrefs({ textSize: "xl" }));
  for (const [width, cols] of [[1440, "mode dx freq conf path"], [1280, "mode dx freq path"]]) {
    const state = await showList(page, { width, band: sampleBand });
    assert.equal(state.cols.join(" "), cols, `${width}px`);
    assert.equal(state.over, 0, `${width}px`);
  }
});

test("Columns step aside in one order, and History follows it", async t => {
  const page = await fitPage(t, 1600);
  assert.deepEqual(await page.evaluate(() => Object.keys(COLUMNS).sort()), [...HIDE_ORDER, "dx", "freq"].sort());
  await page.evaluate(() => setPrefs({ colShow: { cmt: true, via: true, distance: true } }));
  let left = (await showList(page, { width: 1600 })).cols;
  assert.equal(left.length, 14);
  const hidden = [];
  for (let width = 1600; width > 760; width -= 20) {
    const { cols, over } = await showList(page, { width });
    hidden.push(...HIDE_ORDER.filter(k => left.includes(k) && !cols.includes(k)));
    assert.equal(over, 0, `${width}px`);
    const room = await page.locator(".stream .spot-scroll").evaluate(el => el.clientWidth);
    assert.ok(setMinimum(cols) <= room, `${width}px: too many columns`);
    const next = HIDE_ORDER.filter(k => !cols.includes(k)).at(-1);
    if (next) assert.ok(setMinimum([...cols, next]) > room, `${width}px: ${next} would fit`);
    left = cols;
  }
  assert.deepEqual(hidden, HIDE_ORDER.slice(0, hidden.length));
  assert.ok(hidden.length >= 7);
  // The rest leave with a band focused.
  for (const k of HIDE_ORDER.slice(hidden.length)) assert.ok(left.includes(k), k);
  assert.deepEqual((await showList(page, { width: 768, band: sampleBand })).cols, ["dx", "freq"]);
  // Stacked phone rows keep every chosen column.
  assert.equal((await showList(page, { width: 760 })).cols.length, 14);

  await page.setViewportSize({ width: 1600, height: 900 });
  await view(page, "History").click();
  await button(page, "Search").click();
  await page.locator(".hist .row").first().waitFor();
  for (const width of [1100, 900]) {
    await page.setViewportSize({ width, height: 900 });
    await settle(page);
    const { cols, over } = await listState(page);
    const room = await page.locator(".hist .spot-scroll").evaluate(el => el.clientWidth);
    let expected = Object.keys(MIN_WIDTHS);
    for (const k of HIDE_ORDER) if (setMinimum(expected) > room) expected = expected.filter(c => c !== k);
    assert.deepEqual([...cols].sort(), expected.sort(), `History at ${width}px`);
    assert.equal(over, 0);
  }
});

test("Saved widths shrink before a column hides and return with room", async t => {
  const page = await fitPage(t, 1920);
  const saved = { where: 500, de: 132 };
  await page.evaluate(widths => setPrefs({ colWidths: widths }), saved);
  const size = k => page.locator(`.stream .th-${k}`).evaluate(el => el.offsetWidth);
  const wide = await showList(page, { width: 1920 });
  assert.deepEqual([await size("where"), await size("de")], [500, 132]);
  const narrow = await showList(page, { width: 1100 });
  assert.deepEqual(narrow.cols, wide.cols);
  assert.equal(narrow.over, 0);
  assert.equal(await size("de"), 96);
  assert.ok(await size("where") >= 180 && await size("where") < 500);
  assert.deepEqual(await page.evaluate(() => S.prefs.colWidths), saved);
  await showList(page, { width: 1920 });
  assert.deepEqual([await size("where"), await size("de")], [500, 132]);
});

test("Dragging a column edge follows the pointer and saves that column only", async t => {
  // 1090px leaves room for a wider DX beside all 11 columns.
  const page = await fitPage(t, 1090);
  assert.equal((await listState(page)).cols.length, 11);
  const width = () => page.locator(".stream .th-dx").evaluate(el => el.getBoundingClientRect().width);
  const start = await width();
  await dragEdge(page, "dx", 24);
  assert.ok(Math.abs(await width() - start - 24) <= 1, `${start} to ${await width()}`);
  assert.deepEqual(await page.evaluate(() => Object.keys(S.prefs.colWidths)), ["dx"]);
  // Text size is page zoom; the edge still moves with the pointer.
  await page.evaluate(() => setPrefs({ colWidths: {}, textSize: "xl" }));
  await showList(page, { width: 1920 });
  const large = await width();
  await dragEdge(page, "dx", 20, { release: false });
  assert.ok(Math.abs(await width() - large - 20) <= 1.5, `${large} to ${await width()} while dragging`);
  await page.mouse.up();
  await settle(page);
  assert.ok(Math.abs(await width() - large - 20) <= 1.5, `${large} to ${await width()}`);
});

test("A drag stops when the columns change under it", async t => {
  const page = await fitPage(t, 1440);
  const check = async (k, label) => {
    await page.setViewportSize({ width: 1440, height: 900 });
    await settle(page);
    await dragEdge(page, k, 30, { release: false });
    const inline = () => page.locator(".stream .spot-grid").evaluate(el => el.style.getPropertyValue("--cols") + el.style.minWidth);
    assert.notEqual(await inline(), "", `${label}: the drag did not start`);
    await page.setViewportSize({ width: 850, height: 900 });
    await settle(page);
    // Before release: releasing would clean up most cases by itself.
    assert.equal(await inline(), "", label);
    // Even with the old columns back, the drag does not resume.
    await page.setViewportSize({ width: 1440, height: 900 });
    await settle(page);
    await page.mouse.move(700, 400, { steps: 3 });
    await settle(page);
    assert.equal(await inline(), "", `${label} after moving again`);
    assert.equal((await listState(page)).over, 0, label);
    await page.mouse.up();
    await settle(page);
    assert.deepEqual(await page.evaluate(() => S.prefs.colWidths || {}), {}, `${label} saved a width`);
  };
  await check("dx", "Spots, DX");
  await check("de", "Spots, Spotter");
  await page.setViewportSize({ width: 1440, height: 900 });
  await view(page, "History").click();
  await button(page, "Search").click();
  await page.locator(".hist .row").first().waitFor();
  await check("dx", "History, DX");
  await check("de", "History, Spotter");
});

test("An interrupted drag leaves the list as it was", async t => {
  const page = await fitPage(t, 1440);
  const state = () => page.evaluate(() => {
    const grid = document.querySelector(".stream .spot-grid");
    return [grid.style.getPropertyValue("--cols") + grid.style.minWidth, document.querySelector(".stream .th-dx").offsetWidth, JSON.stringify(S.prefs.colWidths || {})];
  });
  const before = await state();
  await page.evaluate(() => document.addEventListener("pointerdown", e => { window.pressed = e.pointerId; }, true));
  await dragEdge(page, "dx", 30, { release: false });
  assert.notDeepEqual(await state(), before);
  // What the browser does when it takes over a touch.
  await page.locator(".stream .th-dx .resize-grip").evaluate(el => el.releasePointerCapture(window.pressed));
  const grip = await page.locator(".stream .th-dx .resize-grip").boundingBox();
  await page.mouse.move(grip.x + 2, grip.y + 5, { steps: 3 });
  await settle(page);
  assert.deepEqual(await state(), before);
  await page.mouse.up();
  await settle(page);
  assert.deepEqual(await state(), before);
});

test("Comment cells line up with their headings on small windows", async t => {
  const page = await fitPage(t, 800);
  await page.evaluate(() => setPrefs({ colShow: Object.fromEntries(Object.keys(COLUMNS).map(k => [k, ["mode", "dx", "freq", "cmt"].includes(k)])) }));
  const { cols } = await showList(page, {});
  assert.deepEqual([...cols].sort(), ["cmt", "dx", "freq", "mode"]);
  const lefts = await page.evaluate(() => {
    const x = el => Math.round(el.getBoundingClientRect().left);
    return [[...document.querySelectorAll(".stream .thead > .th")].map(x), [...document.querySelector(".stream .row").children].filter(el => el.offsetWidth).map(x)];
  });
  assert.equal(lefts[1].length, 4);
  lefts[0].forEach((left, i) => assert.ok(Math.abs(left - lefts[1][i]) <= 1, `${cols[i]}: ${left} and ${lefts[1][i]}`));
});

test("A focused band keeps the list's height on touch screens", async t => {
  for (const [width, height] of [[768, 1024], [1024, 768], [844, 390]]) {
    const page = await fitPage(t, width, { touch: true, height });
    const box = sel => page.locator(sel).evaluate(el => Math.round(el.getBoundingClientRect().height));
    await showList(page, {});
    const all = await box(".stream");
    for (const collapsed of [false, true]) {
      await page.evaluate(opCollapsed => setPrefs({ opCollapsed }), collapsed);
      await showList(page, { band: sampleBand });
      const label = `${width}x${height} folded=${collapsed}`;
      for (const sel of [".stream", ".op-rail", ".bm-rail"]) assert.ok(Math.abs(await box(sel) - all) <= 1, `${label} ${sel}: ${await box(sel)}, All ${all}`);
      assert.ok(await page.locator(".bm-vscroll").evaluate(el => el.clientHeight > 0 && el.scrollHeight > el.clientHeight), `${label}: the map does not scroll`);
      if (!collapsed && height < 500) assert.ok(await page.locator(".op-rail .rail-scroll").evaluate(el => el.clientHeight > 0 && el.scrollHeight > el.clientHeight), `${label}: Openings does not scroll`);
    }
  }
});

test("A watched group shows each spotter when Spotter steps aside", async t => {
  const page = await fitPage(t, 1366);
  await page.evaluate(sample => {
    setPrefs({ watch: ["K1ABC"] });
    ["W3LPL", "K9XYZ", "N2IC"].forEach((spotter, n) => {
      const record = [...sample];
      record[1] = 1000 + n;
      record[2] = String(BigInt(Date.now() - n * 10) * 1000000n);
      record[18] = ["K1ABC", ...sample[18].slice(1)];
      record[19] = [spotter, ...sample[19].slice(1)];
      cluster.session.onJsonLine(JSON.stringify(record));
    });
  }, capture.find(record => record[0] === "s"));
  const { cols } = await showList(page, { band: sampleBand });
  assert.ok(!cols.includes("de"));
  await page.locator(".repeat-count").first().click();
  await page.locator(".repeat-member").nth(2).waitFor();
  const calls = await page.locator(".repeat-member .repeat-member-call").evaluateAll(items => items.map(el => [el.textContent.trim(), el.clientWidth > 0 && el.scrollWidth <= el.clientWidth]));
  assert.deepEqual(calls.sort(), [["K9XYZ", true], ["N2IC", true], ["W3LPL", true]]);
  assert.equal(await page.locator(".repeat-group .wtag").count(), 1);
});

test("Opening details keeps a paused list where it was", async t => {
  const page = await fitPage(t, 1440);
  await page.locator(".stream .spot-scroll").evaluate(el => { el.scrollTop = 400; });
  await page.waitForFunction(() => S.listPaused);
  const top = () => page.evaluate(() => {
    const list = document.querySelector(".stream .spot-scroll"), edge = list.getBoundingClientRect().top + document.querySelector(".stream .thead").offsetHeight;
    return [...list.querySelectorAll(".row")].find(row => row.getBoundingClientRect().bottom > edge + 2).querySelector(".c-dx b").textContent;
  });
  const [before, cols] = [await top(), (await listState(page)).cols.length];
  await showList(page, { drawer: "spot" });
  await page.evaluate(() => window.feedSpots(71, 80));
  await page.waitForFunction(() => !cluster.spotTimer);
  await settle(page);
  assert.ok((await listState(page)).cols.length < cols);
  assert.equal(await page.evaluate(() => S.listPaused), true);
  assert.equal(await top(), before);
});

// Spot ages and History band search (ADR-0450).
async function agePage(t, { grouped = true } = {}) {
  const page = await browser.newPage({ viewport: { width: 1600, height: 900 }, reducedMotion: "reduce" });
  page.setDefaultTimeout(5000);
  t.after(() => page.close());
  await page.clock.setFixedTime(AGE_START);
  await page.goto(index);
  await page.getByRole("dialog", { name: "Connect to GoCluster" }).waitFor();
  await page.evaluate(groupRepeats => setPrefs({ groupRepeats }), grouped);
  await simulatedNode(page, 1);
  await page.evaluate(sample => {
    // Reported time and arrival are set separately.
    window.report = (id, call, reported, freq = 14000 + id) => {
      const record = [...sample];
      record[1] = id;
      record[2] = String(BigInt(reported) * 1000000n);
      record[3] = freq;
      record[18] = [call, ...sample[18].slice(1)];
      cluster.session.onJsonLine(JSON.stringify(record));
    };
  }, capture.find(record => record[0] === "s"));
  return page;
}
const AGE_START = Date.parse("2026-12-20T12:34:05Z");
const at = async (page, ms) => {
  await page.clock.setFixedTime(ms);
  await page.evaluate(() => { S.now = Date.now(); notify(true); });
  await page.waitForFunction(now => !renderQueued && !cluster.spotTimer && S.now === now, ms);
};
const timeOf = (page, call) => page.locator(`.stream .row[data-call="${call}"] .c-time`).first();

test("Spots shows ages for ten minutes, then the clock time", async t => {
  for (const grouped of [true, false]) {
    const page = await agePage(t, { grouped });
    await page.evaluate(now => { report(10, "K1NOW", now); report(11, "K1LATE", now - 180000); report(12, "K1FAST", now + 90000); }, AGE_START);
    await at(page, AGE_START);
    // A grouping row keeps its arrival time; otherwise the report's own time counts.
    assert.equal(await timeOf(page, "K1LATE").innerText(), grouped ? "0s" : "3m");
    assert.equal(await timeOf(page, "K1FAST").innerText(), "0s");
    for (const [seconds, text] of [[0, "0s"], [59.9, "59s"], [60, "1m"], [119, "1m"], [599.9, "9m"], [600, "12:34Z"]]) {
      await at(page, AGE_START + seconds * 1000);
      assert.equal(await timeOf(page, "K1NOW").innerText(), text, `${seconds} s, grouped ${grouped}`);
    }
    assert.equal(await timeOf(page, "K1NOW").getAttribute("title"), "Sun, 20 Dec 2026 12:34:05 GMT");
    await page.evaluate(() => setPrefs({ timeMode: "local" }));
    await page.waitForFunction(() => !renderQueued);
    assert.match(await timeOf(page, "K1NOW").innerText(), /^\d\d:\d\d$/);
    await view(page, "History").click();
    await button(page, "Search").click();
    await page.locator(".hist .row").first().waitFor();
    // Even a spot from a moment ago shows the clock time here.
    await page.evaluate(() => { for (const p of cluster.history.pages) for (const s of p.rows) s.t = s.receivedAt = Date.now(); notify(true); });
    await page.waitForFunction(() => !renderQueued);
    assert.match(await page.locator(".hist .c-time").first().innerText(), /^\d\d:\d\d$/);
  }
});

test("A group's row shows arrival and its reports show their own time", async t => {
  const page = await agePage(t);
  await page.evaluate(now => { report(20, "K1GRP", now - 180000, 14020); report(21, "K1GRP", now - 120000, 14020); }, AGE_START);
  await at(page, AGE_START + 4000);
  await page.locator('.repeat-summary[data-call="K1GRP"] .repeat-count').click();
  assert.equal(await page.locator('.repeat-summary[data-call="K1GRP"] .c-time').innerText(), "4s");
  await page.locator(".repeat-member").nth(1).waitFor();
  assert.deepEqual(await page.locator(".repeat-member .c-time").allInnerTexts(), ["2m", "3m"]);
});

test("Ages advance without traffic", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await simulatedNode(page, 1);
  const first = await page.locator(".c-time").first().innerText();
  await page.waitForFunction(first => parseInt(document.querySelector(".c-time").innerText) >= parseInt(first) + 2, first, { timeout: 4500 });
});

test("Ticking ages leave a paused list and a pressed row alone", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await simulatedNode(page, 70);
  const list = page.locator(".stream .spot-scroll");
  const text = () => page.locator(".stream .row").evaluateAll(rows => rows.map(row => row.dataset.call).join());
  await list.evaluate(el => { el.scrollTop = 300; });
  await page.waitForFunction(() => S.listPaused);
  await page.evaluate(() => window.feedSpots(71, 75));
  const paused = [await text(), await list.evaluate(el => el.scrollTop)];
  await page.waitForTimeout(2300);
  assert.deepEqual([await text(), await list.evaluate(el => el.scrollTop)], paused);
  assert.equal(await page.evaluate(() => S.listPaused), true);
  await list.evaluate(el => { el.scrollTop = 0; });
  await page.waitForFunction(() => !S.listPaused && !renderQueued);
  // Without motion, only the held list keeps the row in place.
  await page.emulateMedia({ reducedMotion: "reduce" });
  const row = page.locator(".stream .row").nth(3), box = await row.boundingBox(), call = await row.getAttribute("data-call");
  await page.mouse.move(box.x + 300, box.y + 15);
  await page.mouse.down();
  await page.evaluate(() => window.feedSpots(76, 80));
  await page.waitForTimeout(2300);
  assert.equal(await page.evaluate(([x, y]) => document.elementFromPoint(x, y).closest(".row").dataset.call, [box.x + 300, box.y + 15]), call);
  await page.mouse.up();
});

test("History searches the selected band and names it", async t => {
  const page = await openPage(t, { width: 1440, height: 900 }, false);
  await simulatedNode(page, 5);
  const band = capture.find(record => record[0] === "s")[5];
  const sent = () => page.evaluate(() => window.commands.filter(c => c.startsWith("SH DX")));
  const status = page.locator(".hist-status");
  await page.locator(`.bandstrip .bt[data-band="${band}"]`).click();
  await view(page, "History").click();
  await button(page, `Search ${band}`).click();
  await status.getByText(`· ${band} ·`).waitFor();
  assert.deepEqual(await sent(), [`SH DX 25 BAND ${band}`]);
  await page.locator("#hsel").fill("k1abc");
  await button(page, `Search ${band}`).click();
  await page.waitForFunction(() => window.commands.at(-1) === "SH DX K1ABC 25 BAND 20m" && cluster.history.status === "done");
  // Older pages keep the search, and so does its label.
  await page.evaluate(() => { cluster.session.hist.token = cluster.history.token = cluster.history.pages.at(-1).token = "HTOKEN"; notify(true); });
  await button(page, "Older spots").click();
  await status.getByText("across 2 pages").waitFor();
  assert.equal((await sent()).at(-1), "SH DX NEXT HTOKEN");
  assert.match(await status.innerText(), new RegExp(`· ${band} ·`));
  // A band button opens Spots; the results keep their own label until the next search.
  await page.locator(".bandstrip .bt.all").click();
  await page.locator('.stream[aria-label="Spots"]').waitFor();
  await view(page, "History").click();
  assert.match(await status.innerText(), new RegExp(`· ${band} ·`));
  await button(page, "Search").click();
  await status.getByText("· all bands ·").waitFor();
  assert.equal((await sent()).at(-1), "SH DX 25");
  // A failed search keeps the old results, their label and their older pages.
  await page.evaluate(() => {
    const session = cluster.session;
    session.hist.token = session.hist.lastCompleted.token = cluster.history.token = cluster.history.pages.at(-1).token = "HTOKEN";
    const pending = session.hist.pending = { command: "SH DX 25 BAND 40m", kind: "fresh", fresh: "SH DX 25 BAND 40m", attempt: 0, restarts: 0 };
    session.emit("history-request", { ...pending });
    session.onJsonLine(JSON.stringify(["he", "failed", ""]));
  });
  await status.getByText("could not finish").waitFor();
  await button(page, "Older spots").click();
  await status.getByText("across 2 pages · all bands ·").waitFor();
  // Leaving an Openings cell clears its band.
  await view(page, "Openings").click();
  await page.locator(".cell:not([disabled])").first().click();
  await page.waitForFunction(() => S.focusBand !== "ALL" && S.openingFocus);
  await view(page, "History").click();
  await button(page, "Search").waitFor();
  assert.equal(await page.evaluate(() => S.focusBand), "ALL");
});
