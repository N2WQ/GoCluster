// Takes the console pictures used by the guide and the home page.
//
//   $env:NODE_PATH = "<folder with playwright-core>\node_modules"
//   node scripts/guide-pictures.cjs [output folder]
//
// Drives the console in ../site with made-up traffic from generate-replay.mjs
// and a simulated node. It opens a local file in a fresh browser profile and
// blocks every network request, so no login, address or real spot can appear.
// Look at every picture before committing it.
const { mkdirSync, readdirSync, writeFileSync } = require("node:fs");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

const site = pathToFileURL(path.resolve(__dirname, "../site/index.html")).href;
const out = path.resolve(process.argv[2] || path.join(__dirname, "../../gocluster-site/site/assets/guide"));
const NOW = Date.UTC(2026, 11, 20, 14, 2, 20);
// The rule a new login starts with. It leaves out FT8, so the node sends none.
const SHOW = "MODE=CW,LSB,USB,UNKNOWN,RTTY,MSK144,PSK31,SSTV AND SOURCE=HUMAN,SKIMMER";

(async () => {
  const { traffic } = await import(pathToFileURL(path.join(__dirname, "generate-replay.mjs")));
  const browser = await chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || "msedge" });
  mkdirSync(out, { recursive: true });

  // One console, logged in to a simulated node with `count` spots already received.
  async function open({ width, height, scale, theme = "light", count = 1500, stepMs = 360, prefs = {}, rules = [{ slot: 0, action: "pass", expr: SHOW }], live = true, ft8 = false }) {
    const page = await browser.newPage({ viewport: { width, height }, deviceScaleFactor: scale, colorScheme: theme, reducedMotion: "reduce", locale: "en-US", timezoneId: "UTC" });
    page.setDefaultTimeout(8000);
    page.on("pageerror", error => { throw error; });
    await page.route(/^https?:/, route => route.abort());
    await page.clock.setFixedTime(NOW);
    await page.addInitScript(p => localStorage.setItem("gcui.prefs", p), JSON.stringify(prefs));
    await page.goto(site);
    await page.evaluate(() => document.fonts.ready);
    if (!live) return page;
    const records = traffic({ count, stepMs, start: NOW - count * stepMs - 900, history: 0 }).filter(r => ft8 || r[0] !== "s" || r[6] !== "FT8");
    const old = traffic({ seed: 7, count: 1, history: 1, start: NOW - 60000 }).filter(r => ["hb", "h", "he"].includes(r[0]) && r[6] !== "FT8");
    old[0][1].count = old.filter(r => r[0] === "h").length;
    await page.evaluate(async ({ records, old, rules }) => {
      const feed = record => session.onJsonLine(JSON.stringify(record));
      // Illustrative two-way ratings, indexed by UTC hour from midnight.
      const outlook = {
        "160m": "UULLLUUCCCCCCCCCCCCCCCUU",
        "80m":  "LLMMMMMLUCCCCCCCCCCCUULL",
        "60m":  "MMMHHHMMUCCCCCCCCCCULLMM",
        "40m":  "MHHHHHHMLUCCCCCCCCULLMMM",
        "30m":  "LMMHHMMLLUUULLMMLLLLMMMM",
        "20m":  "ULLLUUCCCCULMMHHHHHHMMLL",
        "17m":  "CCCCCCCCCCULMHHHHHMMMLUC",
        "15m":  "CCCCCCCCCCULMHHHHHMMLUCC",
        "12m":  "CCCCCCCCCCCULMMHHMLLUCCC",
        "10m":  "CCCCCCCCCCCCULLMMLUCCCCC",
      };
      const session = new GCP.Session({
        emit(event, data) { cluster.onSession(session, event, data); },
        parseYaml: JSON.parse,
        send(command) {
          queueMicrotask(() => {
            if (command.startsWith("SH DX")) old.forEach(feed);
            else if (command.startsWith("SHOW PROP ")) {
              const start = String(BigInt(Math.floor(Date.now() / 3600000)) * 3600000000000n);
              const bands = Object.entries(outlook).map(([band, eff]) => ({
                band, status: "ready", eff, rx: eff, tx: eff,
              }));
              feed(["prop", command.split(" ").at(-1), { v: 1, start, horizon: 24, bands }]);
            }
            else if (command.startsWith("GET YAML")) session.onYaml(JSON.stringify({
              schema_version: 7, request_id: command.split(" ").at(-1), revision: "1",
              configuration: { settings: { dialect: "go", grid: "FN31", noise_class: "SUBURBAN", dedupe_policy: "MED", path_min_observation_count: 5, solar_summary_minutes: 60, cw_speed: true }, filters: { go: {
                include_beacons: "DEFAULT", allow_wwv: "DEFAULT", allow_wcy: "DEFAULT", allow_announce: "DEFAULT",
                allow_self: "DEFAULT", allow_toxic: "DEFAULT", rules,
              } } },
              status: { effective: { grid: "FN31", grid_derived: false }, presets: { go: { associated: true, name: "EVERYDAY", modified: false } } },
            }));
          });
        },
      });
      session.state = cluster.mode = cluster.phase = "live";
      session.mode = "json";
      cluster.session = session;
      cluster.loginCall = "K1ABC-9";
      cluster.presets = ["CONTEST", "EVERYDAY", "LOWBANDS"].map(name => ({ name, dialect: "go" })); cluster.presetsLoaded = true;
      set({ connectOpen: false });
      for (const r of records) {
        if (r[0] === "hello") Object.assign(r[2], { prop: true, propClock: { v: 1, bands: Object.keys(outlook) } });
        if (r[0] !== "s") feed(r);
      }
      cluster.refreshConfig();
      // Each spot arrives at its own time, so ages are real.
      const clock = Date.now;
      for (const record of records) if (record[0] === "s") { const t = Number(BigInt(record[2]) / 1000000n); Date.now = () => t; feed(record); }
      Date.now = clock;
      cluster.flushSpots();
      S.now = Date.now(); notify(true);
    }, { records, old, rules });
    await settle(page);
    // The arrival rate runs on another clock; state the rate these spots came at.
    await page.evaluate(() => {
      const now = performance.now(), lastMinute = S.spots.filter(s => Date.now() - s.receivedAt < 60000).length;
      cluster.liveSince = now - 600000;
      S.rate = { v: lastMinute / (60000 * RATE_LAMBDA), t: now, t0: now - 600000, epoch: { attempt: cluster.connectionAttempt, since: cluster.liveSince }, held: 0 };
      notify(true);
    });
    await settle(page);
    return page;
  }
  const settle = async page => { await page.waitForFunction(() => !renderQueued && !cluster.spotTimer); await page.waitForTimeout(400); };
  const save = async (name, shot) => { writeFileSync(path.join(out, name + ".png"), await shot); console.log(name); };

  // Playwright writes PNG; the browser converts it to WebP.
  async function convert() {
    const page = await browser.newPage();
    for (const file of readdirSync(out).filter(name => /^(console|hero)-.*\.png$/.test(name))) {
      const { readFileSync, unlinkSync } = require("node:fs"), png = path.join(out, file);
      const webp = await page.evaluate(async data => {
        const image = new Image(); image.src = "data:image/png;base64," + data; await image.decode();
        const canvas = new OffscreenCanvas(image.width, image.height); canvas.getContext("2d").drawImage(image, 0, 0);
        const bytes = new Uint8Array(await (await canvas.convertToBlob({ type: "image/webp", quality: 0.9 })).arrayBuffer());
        let text = ""; for (let i = 0; i < bytes.length; i += 8192) text += String.fromCharCode(...bytes.subarray(i, i + 8192));
        return btoa(text);
      }, readFileSync(png).toString("base64"));
      writeFileSync(png.replace(/png$/, "webp"), Buffer.from(webp, "base64")); unlinkSync(png);
    }
  }
  const wide = { width: 1440, height: 855, scale: 1.25 };
  // A drawer cut to a fixed size: grow the window until the drawer is `height` tall.
  async function drawer(name, height, state, prepare) {
    const page = await open({ width: 1440, height: 900, scale: 2 });
    await page.evaluate(state => set(state), state);
    if (prepare) await prepare(page);
    await settle(page);
    const panel = page.locator(".drawer"), box = await panel.boundingBox();
    await page.setViewportSize({ width: 1440, height: Math.round(900 + height - box.height) });
    await settle(page);
    return { page, panel, shoot: async () => { const b = await panel.boundingBox(); await save(name, page.screenshot({ clip: { x: b.x, y: b.y, width: b.width, height } })); } };
  }
  const cut = async (name, page, target, width, height) => {
    const b = await target.boundingBox();
    await save(name, page.screenshot({ clip: { x: b.x - (width - b.width) / 2, y: b.y, width, height } }));
  };

  const pictures = {
    async connect() {
      const page = await open({ width: 900, height: 700, scale: 2, live: false });
      const box = page.getByRole("dialog", { name: "Connect to GoCluster" });
      await box.getByRole("textbox").first().fill("K1ABC-9");
      await cut("console-connect", page, box.locator(".modal"), 540, 147);
    },
    async overview() { const page = await open(wide); await save("console-overview", page.screenshot()); },
    async tour() {
      const page = await open(wide);
      // Marker n sits at the bottom edge of item n in the guide's list.
      const missing = await page.evaluate(() => [
        [".brand-btn"], [".views"], [".search"], ['.actions [aria-label*="roup"]'], [".spot-btn"], ['.actions [aria-label^="Activity"]'], ['.actions [aria-label^="Settings"]'], [".account"],
        [".summary", "end"], ['.bandstrip .bt[data-band="20m"]'], [".stream .row:nth-child(10) .c-where", "middle"], [".console", "end"],
      ].flatMap(([selector, extra], i) => {
        const el = document.querySelector(selector);
        if (!el) return [selector];
        const r = el.getBoundingClientRect(), mark = document.createElement("b");
        mark.textContent = i + 1;
        const x = extra === "end" ? r.right - (i === 11 ? 90 : -14) : r.left + r.width / 2, y = extra ? r.top + r.height / 2 : r.bottom - 3;
        mark.style.cssText = `position:fixed;left:${x - 12}px;top:${y - 12}px;width:24px;height:24px;border-radius:50%;background:#d9202e;color:#fff;border:2px solid #fff;font:700 13px/20px sans-serif;text-align:center;z-index:99;box-sizing:border-box`;
        document.body.append(mark);
        return [];
      }));
      if (missing.length) throw new Error("No element for " + missing);
      await save("console-tour", page.screenshot());
    },
    async mobile() { const page = await open({ width: 390, height: 630, scale: 2 }); await save("console-mobile", page.screenshot()); },
    async settingsTop() { await (await drawer("console-settings-top", 850, { drawer: "settings" })).shoot(); },
    async settingsStation() {
      const d = await drawer("console-settings-station", 754, { drawer: "settings" });
      await d.page.getByText("Your station", { exact: true }).evaluate(el => el.scrollIntoView({ block: "start" }));
      await settle(d.page); await d.shoot();
    },
    async spotDetails() {
      const d = await drawer("console-spot-drawer", 1540, {}, page => page.evaluate(() => {
        // A skimmer spot of a rated path with other reports to list.
        const count = new Map(); for (const s of S.spots) count.set(s.dxCall, (count.get(s.dxCall) || 0) + 1);
        const s = S.spots.filter(s => s.automated && s.mode === "CW" && s.path === "MEDIUM" && s.conf === "P" && s.dxCont !== "NA").sort((a, b) => count.get(b.dxCall) - count.get(a.dxCall))[0];
        set({ selSpot: s, drawer: "spot" });
      }));
      await d.panel.locator(".pc-face").waitFor();
      await d.shoot();
      await save("console-propagation-clock", d.panel.locator(".prop-clock").screenshot());
    },
    async filters() { await (await drawer("console-filters", 734, { drawer: "filters", filterTab: "rules" })).shoot(); },
    async applyReview() {
      const d = await drawer("console-apply-review", 754, { drawer: "filters", filterTab: "rules" }, async page => {
        await page.locator(".howto-head").first().click();
        await page.evaluate(() => { startDraft(); const [card] = workingCards(); set({ editing: card.id }); });
        await page.locator(".drawer").getByRole("button", { name: "FT8", exact: true }).click();
        await page.locator(".drawer").getByRole("button", { name: /unapplied change/ }).click();
      });
      await d.shoot();
    },
    async recipes() {
      const d = await drawer("console-recipes", 1700, { drawer: "filters", filterTab: "rules" }, page => page.getByRole("button", { name: "Start from a recipe" }).click());
      await cut("console-recipes", d.page, d.page.locator(".recipes"), 522, 954);
    },
    async eitherOr() {
      const d = await drawer("console-either-or-rule", 1900, { drawer: "filters", filterTab: "rules" }, page => page.evaluate(() => {
        editDraft(d => { d.cards = []; });
        addCard("pass", "(BAND=160M AND DXDXCC=344) OR (BAND=80M AND DXDXCC=150,170,212)");
        set({ editing: workingCards()[0].id });
      }));
      await cut("console-either-or-rule", d.page, d.page.locator(".drawer .rcard, .drawer .rule-card").first(), 522, 1079);
    },
    async presets() { await (await drawer("console-presets", 754, { drawer: "filters", filterTab: "presets" })).shoot(); },
    async history() {
      const page = await open(wide);
      await page.getByRole("link", { name: "History", exact: true }).click();
      await page.getByRole("button", { name: "Search", exact: true }).click();
      await page.locator(".hist .row").first().waitFor(); await settle(page);
      await save("console-history", page.screenshot());
    },
    async openings() { const page = await open({ width: 1440, height: 900, scale: 1 }); await page.evaluate(() => showView("openings")); await settle(page); await save("console-openings", page.screenshot()); },
    async postSpot() {
      const page = await open({ width: 900, height: 700, scale: 2 });
      await page.evaluate(() => set({ postOpen: true })); await settle(page);
      const box = page.getByRole("dialog", { name: "Post a spot" });
      const [freq, call, comment] = await box.getByRole("textbox").all();
      await freq.fill("14025.00"); await call.fill("K1ABC"); await comment.fill("UP 2");
      await settle(page);
      await cut("console-post-spot", page, box.locator(".modal"), 460, 328);
    },
    async dock() {
      const page = await open(wide);
      await page.evaluate(() => { cluster.lines = []; S.lines = []; set({ consoleOpen: true }); });
      await page.locator(".console input").fill("SHOW FILTER"); await settle(page);
      await save("console-dock", page.screenshot({ clip: { x: 0, y: 855 - 149, width: 1440, height: 149 } }));
    },
    async heroDesktop() { await hero("hero-console-annotated-desktop", 1000, 430, 1.504); },
    async heroPhone() { await hero("hero-console-annotated-phone", 376, 365, 2); },
  };
  // The home page shows the band strip and the first few spots.
  async function hero(name, width, height, scale) {
    const page = await open({ width, height: 900, scale, theme: "dark", prefs: { showFilterSummary: false } });
    // At a fractional scale the browser needs a whole CSS pixel to start on.
    const top = Math.floor((await page.locator(".bandstrip").boundingBox()).y - 4);
    await save(name, page.screenshot({ clip: { x: 0, y: top, width, height } }));
    // Marker positions for homepage.css, in percent of the width.
    console.log(name, JSON.stringify(await page.evaluate(width => Object.fromEntries([["band", '.bandstrip .bt[data-band="80m"]'], ["path", ".stream .row .c-path"], ["conf", ".stream .row .c-conf"]].map(([key, selector]) => {
      const r = document.querySelector(selector).getBoundingClientRect(); return [key, Math.round((r.left + r.width / 2) / width * 1000) / 10]; })), width)));
  }
  const wanted = (process.env.ONLY || "").split(",").filter(Boolean);
  await Promise.all(Object.entries(pictures).filter(([name]) => !wanted.length || wanted.includes(name)).map(async ([name, take]) => { try { await take(); } catch (error) { console.error(name, error.message.split("\n").slice(0, 3).join(" ")); process.exitCode = 1; } }));
  await convert();
  await browser.close();
})();
