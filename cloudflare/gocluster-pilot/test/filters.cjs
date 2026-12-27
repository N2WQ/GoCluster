const assert = require("node:assert/strict");
const { before, after, test } = require("node:test");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

const site = pathToFileURL(path.resolve(__dirname, "../site/index.html")).href;
const lab = pathToFileURL(path.resolve(__dirname, "../../gocluster-site/site/filter-lab/index.html")).href;
const capture = readFileSync(path.join(__dirname, "fixtures/session.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
const rule = (slot, expr, action = "pass") => ({ slot, action, expr });
const cw = rule(1, "MODE=CW");
const rtty = rule(1, "MODE=RTTY");
const ft8 = rule(1, "MODE=FT8");
const second = rule(2, "MODE=FT4", "reject");
let browser;

before(async () => {
  browser = await chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || undefined });
});
after(async () => { await browser?.close(); });

// Only the negotiated network peer is simulated. Load the shipped index and
// vendor files, then drive the real editor, revision guard and YAML session.
async function editor(t, filters = { rules: [cw], include_beacons: false }, advertisedSlot, beforeLoad, advertisedClubLog) {
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  if (beforeLoad) await beforeLoad(page);
  await page.goto(site);
  await page.evaluate(async ({ initial, advertisedSlot, advertisedClubLog }) => {
    const peer = window.peer = { filters: initial, revision: 1, patches: [], reads: 0 };
    const session = new GCP.Session({
      emit(event, data) { cluster.onSession(session, event, data); },
      parseYaml: JSON.parse,
      send(text) {
        let reply = { schema_version: 7, revision: String(peer.revision) };
        if (text.startsWith("GET YAML CONFIG SCHEMA 7 ID ")) {
          peer.reads++;
          reply.request_id = text.split(" ").at(-1);
          if (peer.busyReads > 0) {
            peer.busyReads--;
            reply.error = { code: "configuration_busy", message: "Configuration transfer is busy" };
          } else if (peer.failGet) reply.error = { code: "read_failed", message: "Profile read failed" };
          else {
            const go = {
              include_beacons: "DEFAULT", allow_wwv: "DEFAULT", allow_wcy: "DEFAULT",
              allow_announce: "DEFAULT", allow_self: "DEFAULT", allow_toxic: "DEFAULT",
              ...peer.filters,
            };
            if (peer.omitField) delete go[peer.omitField];
            reply.configuration = { settings: { dialect: peer.dialect || "go" }, filters: { go } };
          }
          if (peer.pauseGet) {
            peer.finishGet = () => session.onYaml(JSON.stringify(reply));
            return;
          }
        } else {
          const [header, ...document] = text.split("\n");
          if (header !== "PATCH YAML FILTER SCHEMA 7") throw new Error("Unexpected command: " + header);
          const patch = jsyaml.load(document.join("\n"));
          peer.patches.push(patch);
          reply.request_id = patch.request_id;
          if (patch.if_revision !== String(peer.revision)) {
            reply.error = { code: "revision_conflict", message: "Stale revision" };
          } else {
            Object.assign(peer.filters, patch.configuration.filters, peer.afterPatch);
            reply.revision = String(++peer.revision);
            reply.result = { valid: true, applied: true };
          }
        }
        session.onYaml(JSON.stringify(reply));
      },
    });
    session.state = cluster.mode = cluster.phase = "live";
    session.mode = "json";
    cluster.session = session;
    cluster.loginCall = "TEST-1";
    session.onHello(["hello", 1, { login: "TEST-1", goRuleMaxSlot: advertisedSlot, clubLog: advertisedClubLog }]);
    await cluster.refreshConfig();
    set({ connectOpen: false, drawer: "filters" });
  }, { initial: filters, advertisedSlot, advertisedClubLog });
  await page.getByRole("dialog", { name: "Filters", exact: true }).waitFor();
  return page;
}

const button = (page, name) => page.getByRole("button", { name, exact: true });
const card = (page, slot) => page.locator(".rcard").filter({ has: page.getByText("#" + slot, { exact: true }) });

test("Club Log spot layouts and rule matching agree in the console and Filter Lab", async t => {
  const page = await browser.newPage();
  t.after(() => page.close());
  const vectors = [
    ["CLUBLOG=10,15", true, false], ["CLUBLOG<>10", false, false],
    ["CLUBLOG<>15", true, false], ["CLUBLOG<=10", true, false],
    ["CLUBLOG>9", true, false], ["NOT CLUBLOG>9", false, true],
    ["CLUBLOG=ALL", true, true], ["CLUBLOG<>ALL", false, false],
    ["CLUBLOG=10,ALL", true, true], ["CLUBLOG<>10,ALL", false, false],
  ];
  const expected = vectors.map(([, known, unknown]) => [known, unknown]);
  for (const target of [site, lab]) {
    await page.goto(target);
    const actual = await page.evaluate(({ vectors, capture }) => {
      const legacy = capture.find(r => r[0] === "schema" && r[1] === "s")[3];
      const stations = GCP.indexOf(capture.find(r => r[0] === "schema" && r[1] === "station")[3]);
      const record = capture.find(r => r[0] === "s");
      const newIndex = GCP.indexOf([...legacy, "clubRank", "clubScope"]);
      const current = GCP.decodeSpot([...record, 10, "band_mode"], newIndex, stations, 1);
      const history = GCP.decodeSpot(["h", ...record.slice(1), 12, "world"], newIndex, stations, 2);
      const unranked = GCP.decodeSpot(record, GCP.indexOf(legacy), stations, 3);
      const decisions = vectors.map(([expr]) => [current, unranked].map(spot => GC.matches(GC.withRule(null, { slot: 0, action: "pass", expr }), spot)));
      const invalid = ["CLUBLOG=ALL,0", "CLUBLOG>ALL", "CLUBLOG=65536"].map(expr => {
        try { GC.compileRule(expr); return false; }
        catch { return true; }
      });
      return { decisions, invalid, current: [current.clubRank, current.clubScope],
        history: [history.clubRank, history.clubScope], unranked: [unranked.clubRank, unranked.clubScope] };
    }, { vectors, capture });
    assert.deepEqual(actual, {
      decisions: expected, invalid: [true,true,true], current: [10, "band_mode"],
      history: [12, "world"], unranked: [null, null],
    });
  }
});

test("Club Log live acknowledgement precedes config and old nodes have no rank editor", async t => {
  const old = await editor(t);
  const newer = await editor(t, { rules: [cw] }, 15, undefined, true);
  const oldResult = await old.evaluate(async () => {
    const sent = [];
    for (const clubLog of [false, true]) {
      const commands = [];
      const session = new GCP.Session({
        ackClubLog: true,
        send: line => commands.push(line),
        emit(event, detail) {
          if (event === "state" && detail.state === "live") session.send("GET YAML CONFIG SCHEMA 7");
        },
      });
      session.startInJson();
      session.onHello(["hello", 1, { clubLog }]);
      session.onSchema(["schema", "s", 1, []]);
      session.onSchema(["schema", "station", 1, []]);
      sent.push(commands);
    }
    let refusal;
    try { await cluster.patchFilter({ rules: [{ slot: 1, action: "pass", expr: "CLUBLOG=ALL" }], switches: {} }, cluster.cfg.revision); }
    catch (error) { refusal = error.message; }
    return { sent, capability: cluster.clubLogRules, writes: peer.patches.length, refusal };
  });
  assert.deepEqual(oldResult.sent, [["GET YAML CONFIG SCHEMA 7"], ["SET CLIENT CLUBLOG", "GET YAML CONFIG SCHEMA 7"]]);
  assert.equal(oldResult.capability, false);
  assert.equal(oldResult.writes, 0);
  assert.match(oldResult.refusal, /has not announced support/);
  assert.equal(await newer.evaluate(() => cluster.clubLogRules), true);

  for (const target of [old, newer]) {
    await button(target, "Add a Show rule").click();
    const row = card(target, 0);
    await button(row, "Add a condition").click();
    const rank = row.getByRole("menuitem", { name: "Club Log rank" });
    assert.equal(await rank.count(), target === newer ? 1 : 0);
  }
  await card(newer, 0).getByRole("menuitem", { name: "Club Log rank" }).click();
  const input = card(newer, 0).getByRole("textbox", { name: "Add rank" });
  await input.fill("10,ALL");
  await input.press("Enter");
  assert.equal(await newer.evaluate(() => S.draft.cards.map(cardRule).find(r => r.slot === 0).expr), "CLUBLOG=10,ALL");
});

test("expanded console keeps old numbering and allocates all six higher slots", async t => {
  const page = await editor(t, { rules: Array.from({ length: 10 }, (_, slot) => rule(slot, "MODE=CW")) }, 15);
  await button(page, "Add a Show rule").click();
  await card(page, 10).waitFor();
  await button(page, "Add a Hide rule").click();
  await card(page, 15).waitFor();
  await card(page, 0).getByRole("button", { name: "Rule actions" }).click();
  await card(page, 0).getByRole("menuitem", { name: "Duplicate" }).click();
  await card(page, 11).waitFor();
  await page.evaluate(() => hideFromSpot("DXCALL", "G0CLTR"));
  await card(page, 14).waitFor();
  await button(page, "Add a Show rule").click();
  await button(page, "Add a Show rule").click();
  await card(page, 13).waitFor();
  await button(page, "Add a Show rule").click();
  await page.getByText("All 16 available rule numbers are in use.", { exact: false }).waitFor();
  assert.deepEqual(await page.evaluate(() => S.draft.cards.map(row => row.slot)), Array.from({ length: 16 }, (_, slot) => slot));
  await card(page, 12).getByRole("button", { name: "Rule actions" }).click();
  await card(page, 12).getByRole("menuitem", { name: "Delete rule" }).click();
  await button(page, "Add a Hide rule").click();
  await card(page, 12).waitFor();
  assert.equal(await page.evaluate(() => S.draft.cards.find(row => row.slot === 12).action), "reject");
});

test("a new greeting and fresh profile govern creation but never truncate observed rules", async t => {
  const low = Array.from({ length: 10 }, (_, slot) => rule(slot, "MODE=CW"));
  const page = await editor(t, { rules: low }, 15);
  const actual = await page.evaluate(async () => {
    const session = cluster.session;
    addCard("reject", "MODE=FT8");
    const proposed = S.draft.cards.map(cardRule);
    const before = cluster.ruleSlotCapacity;
    // Renegotiation changes the hello identity even on the same socket.
    session.onHello(["hello", 1, { login: "TEST-1", goRuleMaxSlot: 15 }]);
    const retainedProfileCapacity = cluster.ruleSlotCapacity;
    session.onHello(["hello", 1, { login: "TEST-1" }]);
    await cluster.refreshConfig();
    let refusal;
    try { await cluster.patchFilter({ rules: proposed, switches: {} }, cluster.cfg.revision); }
    catch (error) { refusal = error.message; }
    const writesBeforeObservation = peer.patches.length;
    const high = { slot: 15, action: "reject", expr: 'COMMENT="Mixed # tag"' };
    peer.filters.rules.push(high);
    peer.revision++;
    await cluster.refreshConfig();
    const rules = cluster.cfg.rules.map(r => r.slot === 0 ? { ...r, expr: "MODE=RTTY" } : r);
    await cluster.patchFilter({ rules, switches: {} }, cluster.cfg.revision);
    return { before, retainedProfileCapacity, refusal, writesBeforeObservation,
      latest: peer.patches.at(-1).configuration.filters.rules.find(r => r.slot === 15) };
  });
  assert.equal(actual.before, 16);
  assert.equal(actual.retainedProfileCapacity, 10);
  assert.match(actual.refusal, /not confirmed support/);
  assert.equal(actual.writesBeforeObservation, 0);
  assert.deepEqual(actual.latest, rule(15, 'COMMENT="Mixed # tag"', "reject"));
});
async function editRule(page, slot, expression) {
  const row = card(page, slot);
  await row.getByRole("button", { name: "Rule actions" }).click();
  await row.getByRole("menuitem", { name: "Edit as expression" }).click();
  await row.getByLabel("Expression", { exact: true }).fill(expression);
}
async function openRule(page, slot) {
  const row = card(page, slot);
  await row.locator('.rc-title[aria-expanded="false"]').click();
  await row.locator('.rc-title[aria-expanded="true"]').waitFor();
  return row;
}
async function pickField(row, control, label, scope = row) {
  await button(scope, control).click();
  await row.getByRole("menuitem", { name: label, exact: true }).click();
}
async function addBandCountryGroup(row) {
  await button(row, "Either/or group").click();
  const group = row.locator(".anygroup");
  for (const [index, band, prefixes] of [[0, "160m", ["P5"]], [1, "80m", ["VK", "ZL", "LZ"]]]) {
    await pickField(row, "Add an alternative", "Band", group);
    const branch = group.locator(".rule-alternative").nth(index);
    await button(branch, band).click();
    await pickField(row, "Add AND condition", "DX country", branch);
    const search = branch.getByRole("textbox", { name: "Search countries" });
    for (const prefix of prefixes) {
      await search.fill(prefix);
      await branch.getByRole("option", { name: new RegExp(`^${prefix}\\b`) }).waitFor();
      await search.press("Enter");
      await branch.locator(".tag").getByText(prefix, { exact: true }).waitFor();
    }
  }
  return group;
}
async function revise(page, fields, refresh = true) {
  await page.evaluate(async ({ fields, refresh }) => {
    Object.assign(peer.filters, fields);
    peer.revision++;
    if (refresh) await cluster.refreshConfig();
  }, { fields, refresh });
}
async function keep(page) {
  await button(page, "Keep my edits").click();
  await button(page, "Keep my edits").waitFor({ state: "hidden" });
}
async function apply(page) {
  await button(page, "Apply").click();
  await page.waitForFunction(() => !S.draft);
  await page.evaluate(() => cluster.refreshConfig());
  return page.evaluate(() => ({ patches: peer.patches, filters: peer.filters, loaded: S.snap.rules }));
}
async function resolveRule(page, slot, expression) {
  await page.getByLabel("Re-enter rule " + slot, { exact: true }).fill(expression);
  await button(page, "Set rule " + slot).click();
}

async function feedReports(page, reports, afterScrollPast) {
  await page.evaluate(({ records, reports, afterScrollPast }) => {
   const run = () => {
    const feed = record => cluster.session.feed(JSON.stringify(record) + "\n");
    records.filter(record => record[0] === "schema").forEach(feed);
    const sample = records.find(record => record[0] === "s");
    for (const [index, [call, band, mode, age, beacon = false, dx = [], options = {}]] of reports.entries()) {
      const record = [...sample];
      record[1] = index + 1;
      record[2] = options.timeNs === undefined ? String(BigInt(Date.now() - age) * 1_000_000n) : options.timeNs;
      record[3] = options.freq ?? ({ "160m": 1825, "80m": 3525, "20m": 14025 }[band] ?? 7025);
      record[5] = band;
      record[6] = mode;
      if (options.comment !== undefined) record[9] = options.comment;
      if (options.snr !== undefined) record[8] = options.snr;
      if (options.human !== undefined) record[14] = options.human;
      record[15] = beacon;
      if (options.conf !== undefined) record[16] = options.conf;
      if (options.spotter) record[19] = [options.spotter, ...sample[19].slice(1)];
      record[18] = [call, ...dx, ...sample[18].slice(1 + dx.length)];
      if (options.path !== undefined) record[21] = options.path;
      // Vary receipt independently of wire time, even within a single flush.
      const now = Date.now;
      if (options.receivedAt != null) Date.now = () => options.receivedAt;
      try { feed(record); } finally { Date.now = now; }
    }
   };
    // Optionally feed on the first map scroll past a position, mid-glide.
    if (afterScrollPast == null) return run();
    const port = document.querySelector(".bm-vscroll");
    const on = () => {
      if (port.scrollTop <= afterScrollPast) return;
      port.removeEventListener("scroll", on);
      window.fedAtScroll = port.scrollTop;
      run();
    };
    port.addEventListener("scroll", on);
  }, { records: capture, reports, afterScrollPast });
  await page.waitForFunction(() => !cluster.spotTimer);
}

const bandNames = page => page.locator(".bandstrip .bl").allTextContents();
// By data-band, not text: a ranked badge adds hidden Club Log text to its label.
const bandTile = (page, band) => page.locator(band === "All" ? ".bandstrip .bt.all" : `.bandstrip .bt[data-band="${band}"]`);

const mapReport = (call, band, freq, { mode = "USB", age = 1000, timeNs } = {}) =>
  [call, band, mode, age, false, [], { freq, timeNs }];

const groupedExpr = "BAND=160M AND DXDXCC=344 OR BAND=80M AND DXDXCC=150,170,212";
const northKorea = [344, "DPR of Korea", "AS"];
const australia = [150, "Australia", "OC"];
const groupedHits = ["P5ONE", "VK2ONE", "ZL1ONE", "LZ1ONE"];
const groupedMisses = ["VK2TWO", "P5TWO", "P5OFF", "P5UNK"];

function groupedReports(mode = "CW") {
  return [
    ["P5ONE", "160m", mode, 1000, false, northKorea],
    ["VK2ONE", "80m", mode, 1000, false, australia],
    ["ZL1ONE", "80m", mode, 1000, false, [170, "New Zealand", "OC"]],
    ["LZ1ONE", "80m", mode, 1000, false, [212, "Bulgaria", "EU"]],
    ["VK2TWO", "160m", mode, 1000, false, australia],
    ["P5TWO", "80m", mode, 1000, false, northKorea],
    ["P5OFF", "40m", mode, 1000, false, northKorea],
    ["P5UNK", "160m", mode, 1000, false, [null, null, null]],
  ];
}

async function expectDecisions(page, shown, hidden) {
  for (const [calls, selector] of [[shown, ".row:not(.hidden)"], [hidden, ".row.hidden"]]) {
    const spots = page.locator(`.stream ${selector} .c-dx b`);
    for (const call of calls) await spots.getByText(call, { exact: true }).waitFor();
  }
}

async function waitForAllCount(page, count) {
  await bandTile(page, "All").locator(".bc").getByText(String(count), { exact: true }).waitFor();
}

test("grouped rule controls work with the keyboard in the 320px drawer", async t => {
  const page = await editor(t, { rules: [] });
  await page.setViewportSize({ width: 320, height: 640 });
  const enter = async control => {
    assert(await control.evaluate(el => el.tabIndex >= 0), "control must participate in keyboard navigation");
    await control.focus();
    await page.keyboard.press("Enter");
  };
  await enter(button(page, "Add a Show rule"));
  const row = card(page, 0);
  await enter(button(row, "Either/or group"));
  const group = row.locator(".anygroup");
  await enter(button(group, "Add an alternative"));
  await enter(group.getByRole("menuitem", { name: "Near me", exact: true }));
  const first = group.locator(".rule-alternative").first();
  await enter(button(first, "Add AND condition"));
  await enter(first.getByRole("menuitem", { name: "Mode", exact: true }));
  await enter(button(first, "CW"));
  await enter(button(group, "Add an alternative"));
  await enter(group.getByRole("menuitem", { name: "Band", exact: true }));
  await enter(button(group.locator(".rule-alternative").last(), "80m"));
  await row.getByText("PASS RULE 0 NEARBY AND MODE=CW OR BAND=80M", { exact: true }).waitFor();
  const fits = await group.evaluate(el => el.scrollWidth <= el.clientWidth + 1);
  assert(fits, "the group must fit inside the narrow drawer");
});

test("grouped Show uses one free slot and confirms canonical readback for the exact band-country pairs", async t => {
  const untouched = Array.from({ length: 9 }, (_, slot) => rule(slot, "MODE=FT4", "reject"));
  untouched[1] = rule(1, "NOT (BAND=160M OR MODE=CW)", "reject");
  untouched[2] = rule(2, 'BAND=ALL AND COMMENT="maintain  spacing"', "reject");
  const expected = [...untouched, rule(9, groupedExpr)];
  const page = await editor(t, { rules: untouched, include_beacons: true, allow_self: false });
  await feedReports(page, groupedReports());
  await button(page, "Add a Show rule").click();
  const row = card(page, 9);
  await addBandCountryGroup(row);
  assert.equal(await row.locator(".cmdline code").textContent(), `PASS RULE 9 ${groupedExpr}`);
  assert.equal(await button(row, "Merge them").count(), 0);
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await waitForAllCount(page, 4);
  await expectDecisions(page, groupedHits, groupedMisses);

  await page.getByRole("button", { name: "1 unapplied change" }).click();
  assert.equal(await page.locator(".review .chlist li").count(), 1);
  assert.equal(await page.locator(".review .sends").textContent(), `PASS RULE 9 ${groupedExpr}`);
  await page.evaluate(rules => { peer.afterPatch = { rules }; }, expected);
  const { patches, filters, loaded } = await apply(page);
  assert.equal(patches.length, 1);
  assert.equal(patches[0].if_revision, "1");
  assert.deepEqual(patches[0].configuration, { dialect: "go", filters: { rules: expected } });
  assert.deepEqual(loaded, expected);
  assert.equal(filters.include_beacons, true);
  assert.equal(filters.allow_self, false);

  await openRule(page, 9);
  const branches = row.locator(".rule-alternative");
  assert.equal(await branches.count(), 2);
  const firstBand = button(branches.nth(0), "160m");
  assert.equal(await firstBand.getAttribute("aria-pressed"), "true");
  assert.equal(await button(branches.nth(1), "80m").getAttribute("aria-pressed"), "true");
  await branches.nth(0).getByText("DPR of Korea", { exact: false }).waitFor();
  for (const country of ["Australia", "New Zealand", "Bulgaria"]) {
    await branches.nth(1).getByText(country, { exact: false }).waitFor();
  }
  await firstBand.click();
  await branches.nth(0).getByRole("button", { name: "160m", pressed: false }).waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
});

test("grouped Hide vetoes only matching alternatives and an outer condition applies to both", async t => {
  const baseline = rule(0, "MODE=CW,FT8");
  const page = await editor(t, { rules: [baseline], allow_self: false });
  const ft8Reports = groupedReports("FT8").map(([call, ...fields]) => [`${call}FT`, ...fields]);
  const ft8Hits = groupedHits.map(call => `${call}FT`);
  const ft8Misses = groupedMisses.map(call => `${call}FT`);
  await feedReports(page, [...groupedReports(), ...ft8Reports]);
  await button(page, "Add a Hide rule").click();
  const row = card(page, 9);
  await addBandCountryGroup(row);
  assert.equal(await row.locator(".cmdline code").textContent(), `REJECT RULE 9 ${groupedExpr}`);
  await expectDecisions(page, [...groupedMisses, ...ft8Misses], [...groupedHits, ...ft8Hits]);

  await pickField(row, "And also…", "Mode");
  await button(row, "CW").click();
  await expectDecisions(page, [...groupedMisses, ...ft8Hits, ...ft8Misses], groupedHits);
  const grouped = rule(9, `(${groupedExpr}) AND MODE=CW`, "reject");
  const { loaded } = await apply(page);
  assert.deepEqual(loaded, [baseline, grouped]);

  await button(page, "Close filters").click();
  await page.getByRole("row").filter({ has: page.getByText("VK2TWO", { exact: true }) }).click();
  const details = page.getByRole("dialog", { name: "Spot details for VK2TWO" });
  await button(details, "Hide Australia").click();
  const withShortcut = await apply(page);
  assert.deepEqual(withShortcut.loaded, [baseline, rule(8, "DXDXCC=150", "reject"), grouped]);
});

test("grouped draft preview and mode switch preserve incomplete edits within one clock tick", async t => {
  const page = await editor(t, { rules: [rule(1, groupedExpr)] });
  await page.clock.setFixedTime(new Date("2026-11-29T12:00:00Z"));
  await feedReports(page, groupedReports());
  const row = await openRule(page, 1);
  const firstGroup = row.locator(".anygroup").first();
  await button(firstGroup.locator(".rule-alternative").nth(1), "40m").click();
  const status = page.getByText("Previewing unapplied rules", { exact: true });
  const meter = page.getByLabel("Rule preview", { exact: true });
  await status.waitFor();
  assert.match(await meter.locator(".big").textContent(), /^4 of 8$/);
  await button(row, "Either/or group").click();
  await status.waitFor({ state: "hidden" });
  await meter.locator(".lint.error").waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);

  await row.getByRole("button", { name: "Rule actions" }).click();
  const convert = row.getByRole("menuitem", { name: "Edit as expression" });
  assert.equal(await convert.count() > 0 && await convert.isEnabled(), false);
  assert.equal(await row.locator(".anygroup").count(), 2);
  await button(row.locator(".anygroup").nth(1), "Remove group").click();
  await status.waitFor();
  await meter.locator(".lint.error").waitFor({ state: "hidden" });
  assert.match(await meter.locator(".big").textContent(), /^4 of 8$/);
  assert.equal(await page.evaluate(() => peer.patches.length), 0);
});

test("grouped branch deletion keeps the other branch's country input and subsequent edits", async t => {
  const page = await editor(t, { rules: [rule(3, groupedExpr)] });
  const row = await openRule(page, 3);
  const branches = row.locator(".rule-alternative");
  const countrySearch = branch => branch.getByRole("textbox", { name: "Search countries" });
  await countrySearch(branches.nth(0)).fill("DL");
  await countrySearch(branches.nth(1)).fill("JA");
  await button(branches.nth(0), "Remove alternative").click();
  await branches.nth(1).waitFor({ state: "detached" });
  const search = countrySearch(branches.first());
  assert.equal(await search.inputValue(), "JA");
  await search.press("Enter");
  const { loaded } = await apply(page);
  assert.deepEqual(loaded, [rule(3, "BAND=80M AND DXDXCC=150,170,212,339")]);
});

test("grouped projection keeps literals and leaves unrepresentable rules in expression mode", async t => {
  const simple = rule(0, "MODE=CW AND (DXCONT=EU OR NEARBY)");
  const textOnly = [
    rule(1, "NOT (BAND=160M OR MODE=CW)"),
    rule(2, "BAND=ALL AND DXDXCC=344 OR BAND=80M AND DXDXCC=150"),
    rule(3, "DXZONE=ALL OR DEZONE=ALL AND MODE=CW"),
  ];
  const literal = 'COMMENT="CQ ""DX""  !;=()[]" AND NEARBY OR BAND=80M AND NOT NEARBY';
  const page = await editor(t, { rules: [simple, ...textOnly, rule(4, literal)] });
  const old = await openRule(page, 0);
  assert.equal(await old.locator(".rule-alternative").count(), 2);
  for (const { slot, expr } of textOnly) {
    const expert = await openRule(page, slot);
    assert.equal(await expert.getByLabel("Expression", { exact: true }).inputValue(), expr);
    assert.equal(await expert.locator(".rule-alternative").count(), 0);
  }

  const row = card(page, 4);
  const actions = row.getByRole("button", { name: "Rule actions" });
  await actions.click();
  await row.getByRole("menuitem", { name: "Edit as expression" }).click();
  const expr = row.getByLabel("Expression", { exact: true });
  assert.equal(await expr.inputValue(), literal);
  await expr.fill('BAND="ALL" AND DXDXCC=344 OR BAND=80M AND DXDXCC=150');
  await row.locator(".rc-foot .lint.error").waitFor();
  await actions.click();
  await row.getByRole("button", { name: "Rule actions", expanded: true }).waitFor();
  const visually = row.getByRole("menuitem", { name: "Edit visually" });
  assert.equal(await visually.count() > 0 && await visually.isEnabled(), false);
  await actions.click();
  await row.getByRole("button", { name: "Rule actions", expanded: false }).waitFor();
  await expr.fill(literal);
  await row.locator(".rc-foot .lint.error").waitFor({ state: "hidden" });
  await actions.click();
  await visually.click();

  await pickField(row, "And also…", "Mode");
  await button(row, "CW").click();
  const expected = [simple, ...textOnly, rule(4, `(${literal}) AND MODE=CW`)];
  const { patches, loaded } = await apply(page);
  assert.deepEqual(patches[0].configuration.filters.rules, expected);
  assert.deepEqual(loaded, expected);
});

test("grouped projection admits exactly 1,024 bytes and refuses an overlong draft", async t => {
  const comments = Array.from({ length: 12 }, (_, i) => `COMMENT="${i % 10}${"x".repeat(63)}"`);
  comments.push(`COMMENT="${"z".repeat(39)}"`);
  const exact = `${comments.join(" AND ")} OR BAND=80M AND DXDXCC=150`;
  assert.equal(Buffer.byteLength(exact), 1024);
  const page = await editor(t, { rules: [rule(1, exact)] });
  const row = await openRule(page, 1);
  assert.equal(await row.locator(".rule-alternative").count(), 2);
  const command = row.locator(".cmdline code");
  assert.equal(await command.textContent(), `PASS RULE 1 ${exact}`);
  const text = row.getByRole("textbox", { name: "Add text" }).first();
  await text.fill("x");
  await text.press("Enter");
  await row.getByText("expression exceeds byte limit", { exact: true }).waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await button(row, "Remove x").click();
  await button(page, "Close draft").waitFor();
  assert.equal(await command.textContent(), `PASS RULE 1 ${exact}`);
  assert.equal(await page.evaluate(() => peer.patches.length), 0);
});

test("grouped rules respect the entire bank's atom budget", async t => {
  const full = Array.from({ length: 31 }, () => "SNR>=0").join(" AND ");
  const untouched = Array.from({ length: 4 }, (_, index) => rule(index + 1, full, "reject"));
  const page = await editor(t, { rules: untouched });
  await button(page, "Add a Show rule").click();
  const row = card(page, 0);
  await addBandCountryGroup(row);
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await pickField(row, "And also…", "Mode");
  await button(row, "CW").click();
  await page.getByLabel("Rule preview", { exact: true }).getByText("rules exceed total atom limit 128", { exact: true }).waitFor();
  const applyButton = button(page, "Apply");
  if (await applyButton.isEnabled()) await applyButton.click();
  assert.equal(await page.evaluate(() => peer.patches.length), 0);
  await button(row.locator(".cond").filter({ hasText: "Mode" }), "Remove condition").click();
  const { patches, loaded } = await apply(page);
  assert.equal(patches.length, 1);
  assert.deepEqual(loaded, [rule(0, groupedExpr), ...untouched]);
});

test("grouped readback with a different alternative retains the draft and needs re-entry", async t => {
  const page = await editor(t, { rules: [rule(1, groupedExpr)] });
  const row = await openRule(page, 1);
  const secondBranch = row.locator(".rule-alternative").nth(1);
  await button(secondBranch, "40m").click();
  await secondBranch.getByRole("button", { name: "40m", pressed: true }).waitFor();
  const intended = "BAND=160M AND DXDXCC=344 OR BAND=80M,40M AND DXDXCC=150,170,212";
  const other = "BAND=160M AND DXDXCC=344 OR BAND=80M AND DXDXCC=170,212";
  await page.evaluate(rules => { peer.afterPatch = { rules }; }, [rule(1, other)]);
  await button(page, "Apply").click();
  await page.getByText("The node accepted the change, but the readback differs.", { exact: false }).waitFor();
  await keep(page);
  await page.getByLabel("Re-enter rule 1", { exact: true }).waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  assert.deepEqual(await page.evaluate(() => peer.patches.map(patch => patch.configuration.filters.rules)), [[rule(1, intended)]]);
});

test("grouped Filter Lab uses the same controls and local save with no WebSocket", async t => {
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  const sockets = [];
  page.on("websocket", socket => sockets.push(socket.url()));
  await page.goto(lab);
  await page.getByRole("dialog", { name: "Filters" }).waitFor();
  await button(page, "Add a Show rule").click();
  await addBandCountryGroup(card(page, 1));
  await page.getByRole("button", { name: "1 unapplied change" }).click();
  assert.equal(await page.locator(".review .sends").textContent(), `PASS RULE 1 ${groupedExpr}`);
  await button(page, "Apply").click();
  await page.waitForFunction(() => !S.draft);
  const reopened = await openRule(page, 1);
  assert.equal(await reopened.locator(".rule-alternative").count(), 2);
  assert.deepEqual(await page.evaluate(() => S.snap.rules.find(rule => rule.slot === 1)), rule(1, groupedExpr));
  assert.deepEqual(sockets, []);
});

test("Filter Lab recipes validate raw higher-slot edits as a complete bank", async t => {
  const page = await browser.newPage();
  t.after(() => page.close());
  const many = Array(32).fill("MODE=CW").join(" OR ");
  const recipe = [
    "RESET FILTER", 'PASS RULE 9 COMMENT="POTA #123"', "REJECT RULE 15 MODE=RTTY",
    ...[0, 1, 2, 10].map(slot => `PASS RULE ${slot} ${many}`),
    "PASS RULE 14 MODE=FT8" + " ".repeat(1017),
    "RESET FILTER RULE 2", "PASS RULE 11 MODE=FT8   # optional note",
  ].join("\n");
  await page.goto(lab + "#try=" + encodeURIComponent(recipe));
  await page.getByRole("dialog", { name: "Filters" }).waitFor();
  const result = await page.evaluate(() => ({
    report: cluster.tryReport,
    rules: S.snap.rules,
    match: ["CW", "FT8", "RTTY", "USB"].map(mode =>
      GC.decideRules(cluster.appliedSet(), { mode }, {}).pass),
  }));
  assert.equal(result.report.ok, 8);
  assert.equal(result.report.errors.length, 2);
  assert.match(result.report.errors[0], /total atom limit 128/);
  assert.match(result.report.errors[1], /col 1025: expression exceeds byte limit/);
  assert.deepEqual(result.rules.map(r => r.slot), [0, 1, 9, 11, 15]);
  assert.deepEqual(result.rules.find(r => r.slot === 9), rule(9, 'COMMENT="POTA #123"'));
  assert.deepEqual(result.match, [true, true, false, false]);
});

test("band badges follow a valid draft and count ordinary matches, including on a quiet feed", async t => {
  const page = await editor(t);
  await feedReports(page, [["K1CW", "20m", "CW", 1000], ["K2CW", "40m", "CW", 1000], ["TEST", "40m", "FT8", 1000]]);
  await waitForAllCount(page, 2);
  await bandTile(page, "40m").click();
  await page.locator(".bandstrip .bt[aria-selected=true]").getByText("40m", { exact: true }).waitFor();

  await editRule(page, 1, "BAND=20m AND MODE=CW");
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await waitForAllCount(page, 1);
  assert.deepEqual(await bandNames(page), ["All", "20m"]);
  assert.equal(await bandTile(page, "All").getAttribute("aria-selected"), "true");
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "1");
  await page.locator(".summary").getByText("BAND=20m AND MODE=CW", { exact: true }).waitFor();
  await page.locator(".stream .row .c-dx b").getByText("TEST", { exact: true }).waitFor();

  const dimmed = page.locator(".stream .row.hidden");
  const rejected = dimmed.filter({ has: page.getByText("K2CW", { exact: true }) });
  await rejected.getByText("no Show", { exact: true }).waitFor();
  await waitForAllCount(page, 1);
  assert.deepEqual(await bandNames(page), ["All", "20m"]);

  await card(page, 1).getByLabel("Expression", { exact: true }).fill("BAND=");
  await page.getByText("Showing applied rules", { exact: true }).waitFor();
  await dimmed.first().waitFor({ state: "detached" });
  await page.locator(".stream .row").getByText("K2CW", { exact: true }).waitFor();
  await waitForAllCount(page, 2);
  assert(await bandTile(page, "40m").isVisible());
  await page.locator(".summary").getByText("CW", { exact: true }).waitFor();

  await card(page, 1).getByLabel("Expression", { exact: true }).fill("BAND=20m");
  await dimmed.first().waitFor();
  await revise(page, { rules: [rule(1, "BAND=40m AND MODE=CW")] });
  await dimmed.first().waitFor({ state: "detached" });
  await keep(page);
  await page.getByText("Showing applied rules", { exact: true }).waitFor();
  assert.deepEqual(await bandNames(page), ["All", "40m"]);
  assert.equal(await button(page, "Apply").isDisabled(), true);
});

test("band eligibility respects Boolean band predicates and keeps unproven exclusions quiet", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=40m AND MODE=FT8", "reject")] });
  await feedReports(page, [["K1FT", "40m", "FT8", 1000], ["K1CW", "40m", "CW", 1000]]);
  await waitForAllCount(page, 1);
  assert.equal(await bandTile(page, "40m").locator(".bc").textContent(), "1");
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "");
  const known = ["160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m", "6m", "2m"];
  for (const [rules, expected] of [
    [[rule(1, "BAND=40m OR MODE=FT8", "reject")], known.filter(b => b !== "40m")],
    [[rule(1, "BAND=20m OR MODE=CW")], known],
    [[rule(1, "NOT (BAND=20m OR MODE=CW)")], known.filter(b => b !== "20m")],
    [[rule(1, "BAND=HFCONTEST AND BAND<>40m")], ["160m", "80m", "20m", "15m", "10m"]],
    [[rule(1, "MODE=CW"), rule(2, "MODE=CW", "reject")], known],
    [[rule(1, "BAND<>ALL")], []],
  ]) {
    await revise(page, { rules });
    await page.waitForFunction(bands => {
      const shown = [...document.querySelectorAll(".bandstrip .bl")].map(el => el.textContent);
      return JSON.stringify(shown) === JSON.stringify(bands);
    }, ["All", ...expected]);
  }
  await waitForAllCount(page, 0);
});

test("the 15-minute band window handles out-of-order reports, future reports, and idle expiry", async t => {
  const page = await editor(t, { rules: [] });
  const now = new Date("2026-11-25T12:00:00Z");
  await page.clock.setFixedTime(now);
  await feedReports(page, [["TEST", "20m", "CW", 899_000], ["K1OLD", "40m", "CW", 900_000],
    ["K1FAST", "40m", "CW", -3_600_000], ["K1NOW", "40m", "CW", 1000]]);
  await waitForAllCount(page, 2);
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "1");
  assert.equal(await bandTile(page, "40m").locator(".bc").textContent(), "1");
  await page.clock.setFixedTime(new Date(Number(now) + 1000));
  await waitForAllCount(page, 1);
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "");
});

test("native CC leaves band counts unavailable and labels a valid GO draft as a preview", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=20m")] });
  await feedReports(page, [["K1CW", "20m", "CW", 1000]]);
  await waitForAllCount(page, 1);
  await page.evaluate(async () => { peer.dialect = "cc"; peer.revision++; await cluster.refreshConfig(); });
  await page.getByText("GO rules inactive · band counts unavailable", { exact: true }).waitFor();
  assert.equal(await page.locator(".stream .row.hidden").count(), 0);
  assert(await bandTile(page, "40m").isVisible());
  assert.equal(await bandTile(page, "All").locator(".bc").textContent(), "");
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "");
  await editRule(page, 1, "BAND=40m");
  await page.getByText("Previewing unapplied GO rules", { exact: true }).waitFor();
  await page.locator(".stream .row.hidden").getByText("K1CW", { exact: true }).waitFor();
  await waitForAllCount(page, 0);
  assert.deepEqual(await bandNames(page), ["All", "40m"]);
});

const openOpenings = page => page.getByRole("link", { name: "Openings", exact: true }).click();
const openingsCell = (page, label) => page.getByRole("region", { name: "Openings", exact: true })
  .getByRole("button", { name: label, exact: true });
const tagsSwitch = page => page.getByRole("region", { name: "Openings", exact: true })
  .getByRole("radiogroup", { name: "Openings tags", exact: true });
const tagMode = (page, name) => tagsSwitch(page).getByRole("radio", { name, exact: true });
const opNote = page => page.locator(".op-note");
// Waits for the cell's exact accessible name, then reads its tags.
const cellTags = async cell => { await cell.waitFor(); return cell.locator(".op-tags > .op-tag").allTextContents(); };

async function waitForOpeningsBands(page, expected) {
  await page.waitForFunction(bands => {
    const rows = [...document.querySelectorAll(".op-table tbody th")].map(el => el.textContent);
    return JSON.stringify(rows) === JSON.stringify(bands);
  }, expected);
  assert.deepEqual(await bandNames(page), ["All", ...expected]);
}

test("Openings rows follow the band strip, including quiet bands and filter previews", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=20m OR BAND=2m")] });
  await feedReports(page, [["W1AW", "20m", "CW", 1000]]);
  await openOpenings(page);
  await waitForOpeningsBands(page, ["20m", "2m"]);
  assert.equal(await openingsCell(page, "2m to North America: 0 stations").isDisabled(), true);

  await editRule(page, 1, "BAND=40m");
  await waitForOpeningsBands(page, ["40m"]);
  const expression = card(page, 1).getByLabel("Expression", { exact: true });
  await expression.fill("BAND=");
  await waitForOpeningsBands(page, ["20m", "2m"]);

  await expression.fill("BAND<>ALL");
  await waitForOpeningsBands(page, []);
  await page.getByText("No bands match your filters.", { exact: true }).waitFor();
  // The switch row and the draft cue stay above the message.
  await tagsSwitch(page).waitFor();
  // The cue follows the grid's own rules, which wait for typing to settle.
  await page.locator(".op-cue").getByText("Using your edited filters", { exact: true }).waitFor();
  assert.equal(await page.locator(".op-head + .op-scroll").getByText("No bands match your filters.", { exact: true }).count(), 1);
});

test("Openings ranks up to five rated DXCC entities while keeping the station count and drill-down", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=20m AND MODE=CW")] });
  const italy = [248, "Italy", "EU"], sicily = [248, "Sicily", "EU"];
  const germany = [230, "Fed. Rep. of Germany", "EU"], france = [227, "France", "EU"], england = [223, "England", "EU"];
  const report = (call, country, path = "MEDIUM", mode = "CW", band = "20m") =>
    [call, band, mode, 1000, false, country, { path }];
  await feedReports(page, [
    report("G1AA", england, "LOW"), report("G2AA", england, "LOW"),
    report("I1AA", italy, "MEDIUM"), report("I1AA", italy, "MEDIUM"), report("IT9AA", sicily, "MEDIUM"), report("IT9AA", sicily, "MEDIUM"),
    report("DL1AA", germany, "HIGH"), report("DL2AA", germany, "HIGH"), report("DL3AA", germany, "LOW"),
    report("F1AA", france, "MEDIUM"), report("F2AA", france, "MEDIUM"), report("ZZ1AA", [null, null, "EU"], "INSUFFICIENT"),
    report("PA1AA", [263, "Netherlands", "EU"], "UNLIKELY"), report("ON1AA", [209, "Belgium", "EU"], "CLOSED"),
    report("M1AA", england, "HIGH", "FT8"), report("M1AA", england, "HIGH", "CW", "40m"),
    report("IG9AA", [248, "African Italy", "AF"], "HIGH"),
    report("3D2C", [489, "Conway Reef", "OC"], "HIGH"), report("E51AAA", [191, "North Cook Islands", "OC"], "MEDIUM"),
    report("E51BBB", [234, "South Cook Islands", "OC"], "LOW"),
    report("KH8S", [515, "Swains Island", "OC"], "UNLIKELY"), report("VK9W", [303, "Willis Island", "OC"], "CLOSED"),
  ]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  const europe = openingsCell(page, "20m to Europe: 12 stations. DL: Favorable, 3 stations; F: Workable, 2 stations; I: Workable, 2 stations; G: Weak, 2 stations; PA: Poor, 1 station; +1 more. 1 not rated");
  await europe.waitFor();
  assert.deepEqual(await europe.locator(".op-tags > .op-tag").allTextContents(), ["DL 3", "F 2", "I 2", "G 2", "PA 1"]);
  assert.equal(await europe.locator(".op-more").textContent(), "+1");
  assert.equal(await europe.locator(".op-unrated").textContent(), "1 not rated");
  assert.equal(await europe.locator(".bar").count(), 0);
  const africa = openingsCell(page, "20m to Africa: 1 station. IG9: Favorable, 1 station");
  await africa.waitFor();
  assert.deepEqual(await africa.locator(".op-tags > .op-tag").allTextContents(), ["IG9 1"]);

  const oceania = openingsCell(page, "20m to Oceania: 5 stations. 3D2/C: Favorable, 1 station; E5/N: Workable, 1 station; E5/S: Weak, 1 station; KH8/S: Poor, 1 station; VK9W: Closed, 1 station");
  for (const width of [1400, 320]) {
    await page.setViewportSize({ width, height: 920 });
    await oceania.scrollIntoViewIfNeeded();
    const boxes = await oceania.evaluate(cell => {
      const bounds = cell.getBoundingClientRect();
      return [...cell.querySelectorAll(".op-tags > .op-tag")].map(tag => {
        const { left, right, top, bottom } = tag.getBoundingClientRect();
        return { top, fits: left >= bounds.left && right <= bounds.right && bottom <= bounds.bottom };
      });
    });
    assert.equal(boxes.length, 5);
    assert(boxes.every(box => box.fits), `Tags fit inside the cell at ${width}px`);
    if (width === 320) assert(boxes.at(-1).top > boxes[0].top, "Long tags wrap in the narrow grid");
  }

  await europe.click();
  await page.getByRole("region", { name: "Spots", exact: true }).waitFor();
  await page.getByRole("button", { name: "DX in Europe", exact: true }).waitFor();
  assert.equal(await bandTile(page, "20m").getAttribute("aria-selected"), "true");
});

test("leaving an Openings cell returns Spots to All and restores the full grid", async t => {
  const page = await editor(t);
  const europe = [230, "Fed. Rep. of Germany", "EU"], northAmerica = [291, "United States", "NA", 5];
  await feedReports(page, [
    ["DL1AA", "20m", "CW", 1000, false, europe, { path: "HIGH" }],
    ["K1AA", "20m", "CW", 1000, false, northAmerica, { path: "MEDIUM" }],
    ["DL2AA", "40m", "CW", 1000, false, europe, { path: "HIGH" }],
    ["K3ZZ", "40m", "CW", 1000, false, northAmerica, { path: "MEDIUM" }],
  ]);
  await button(page, "Close filters").click();

  const spots = page.getByRole("link", { name: "Spots", exact: true });
  const search = page.getByRole("searchbox", { name: "Find a call, prefix or country", exact: true });
  const rows = page.locator(".stream .row .c-dx b");
  const continent = button(page, "DX in Europe");
  const cell = openingsCell(page, "20m to Europe: 1 station. DL: Favorable, 1 station");
  async function expectCalls(band, ...calls) {
    await bandTile(page, band).and(page.locator('[aria-selected="true"]')).waitFor();
    for (const call of calls) await rows.getByText(call, { exact: true }).waitFor();
    assert.deepEqual((await rows.allTextContents()).sort(), calls.sort());
  }

  await search.fill("AA");
  await bandTile(page, "40m").click();
  await openOpenings(page);
  await page.goBack();
  await expectCalls("40m", "DL2AA");
  await openOpenings(page);
  await spots.click();
  await expectCalls("40m", "DL2AA");

  await openOpenings(page);
  await cell.click();
  await continent.waitFor();
  await expectCalls("20m", "DL1AA");
  await continent.click();
  await expectCalls("20m", "DL1AA", "K1AA");
  await spots.click();
  await expectCalls("All", "DL1AA", "K1AA", "DL2AA");
  assert.equal(await search.inputValue(), "AA");

  await openOpenings(page);
  await cell.click();
  await continent.waitFor();
  await expectCalls("20m", "DL1AA");
  await page.goBack();
  const otherCell = openingsCell(page, "20m to North America: 1 station. K·5: Workable, 1 station");
  await otherCell.waitFor();
  assert.equal(await otherCell.isEnabled(), true);
  await continent.waitFor({ state: "hidden" });
  await page.goForward();
  await expectCalls("All", "DL1AA", "K1AA", "DL2AA");
});

// The drill-down from an Openings cell lists exactly the stations it counted.
const germanyDX = [230, "Fed. Rep. of Germany", "EU"], usaDX = [291, "United States", "NA", 5];
const tenEU = (call, age, freq, options = {}) => [call, "10m", "CW", age, false, germanyDX, { freq, path: "HIGH", ...options }];
const spotCalls = page => page.locator(".stream .row .c-dx b").allTextContents();
const spotsFooter = page => page.locator(".stream .tfoot span").first();
async function expectSpotRow(page, call, freq) {
  await page.locator(".stream .row").filter({ has: page.locator(".c-dx b").getByText(call, { exact: true }) })
    .locator(".c-freq").getByText(freq, { exact: true }).waitFor();
}
async function waitForSpotCalls(page, calls) {
  await page.waitForFunction(calls => JSON.stringify([...document.querySelectorAll(".stream .row .c-dx b")].map(el => el.textContent)) === JSON.stringify(calls), calls);
}

test("an Openings cell lists its counted station after 1,500 newer reports elsewhere", async t => {
  const page = await editor(t);
  await feedReports(page, [tenEU("DL1AA", 120_000, 28055.6)]);
  await feedReports(page, Array.from({ length: 1500 }, () => ["K1AA", "20m", "CW", 1000, false, usaDX, { path: "MEDIUM" }]));
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").click();
  await expectSpotRow(page, "DL1AA", "28055.60");
  assert.deepEqual(await spotCalls(page), ["DL1AA"]);
  assert.equal(await spotsFooter(page).textContent(), "1 station in the last 15 minutes on 10m to Europe · latest spot per station · newest first");
});

test("an Openings drill-down under a draft hides rejected reports and survives 1,800 newer reports", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW OR MODE=FT8")] });
  await feedReports(page, [tenEU("DL1AA", 120_000, 28055.6)]);
  await feedReports(page, Array.from({ length: 1800 }, () => ["K1AA", "20m", "CW", 1000, false, usaDX, { path: "MEDIUM" }]));
  await feedReports(page, [["DL9FT", "10m", "FT8", 1000, false, germanyDX, { freq: 28074, path: "HIGH" }]]);
  await editRule(page, 1, "MODE=CW");
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").click();
  await expectSpotRow(page, "DL1AA", "28055.60");
  assert.deepEqual(await spotCalls(page), ["DL1AA"]);
  assert.equal(await page.locator(".stream .row.hidden").count(), 0);
  assert.match(await spotsFooter(page).textContent(), / · using your edited rules · newest first$/);
});

test("an Openings drill-down shows each counted station once at its latest report, beyond the row cap", async t => {
  const page = await editor(t);
  await feedReports(page, [tenEU("EARLY1", 800_000, 28001)]);
  // The latest report by time arrives first.
  await feedReports(page, [tenEU("DL1AA", 1000, 28030), tenEU("DL1AA", 5000, 28010), tenEU("DL1AA", 3000, 28020)]);
  await feedReports(page, Array.from({ length: 300 }, (_, i) => tenEU(`DL${2 + i % 9}BB`, 2000, 28040 + (i % 9) * 2)));
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 11 stations. DL: Favorable, 11 stations").click();
  await expectSpotRow(page, "DL1AA", "28030.00");
  await expectSpotRow(page, "EARLY1", "28001.00");
  const calls = await spotCalls(page);
  assert.equal(calls.length, 11);
  assert.equal(new Set(calls).size, 11);
  assert.equal(await page.locator(".stream .repeat-group").count(), 0);
  assert.match(await spotsFooter(page).textContent(), /^11 stations in the last 15 minutes on 10m to Europe · latest spot per station/);
});

test("an Openings drill-down orders stations by arrival and keeps the scroll freeze", async t => {
  const page = await editor(t);
  await page.setViewportSize({ width: 1400, height: 600 });
  const others = Array.from({ length: 40 }, (_, i) => `DL${i}XX`);
  await feedReports(page, [tenEU("DL1AA", 5000, 28010)]);
  await feedReports(page, others.map((call, i) => tenEU(call, 4000, 28020 + i)));
  await feedReports(page, [tenEU("DL1AA", 1000, 28011)]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 41 stations. DL: Favorable, 41 stations").click();
  await expectSpotRow(page, "DL1AA", "28011.00");
  // First seen earliest, but its kept report arrived last, so it is newest.
  assert.deepEqual(await spotCalls(page), ["DL1AA", ...others.slice().reverse()]);

  await page.locator(".spot-scroll").evaluate(el => { el.scrollTop = 300; });
  await page.waitForFunction(() => S.freezeId > 0);
  await feedReports(page, [tenEU("DL9NEW", 500, 28090)]);
  await button(page, "1 newer spot").waitFor();
  assert.equal((await spotCalls(page)).length, 41);
  // A newer report replaces a shown station's row; the replacement waits as newer.
  await feedReports(page, [tenEU("DL5XX", 400, 28091)]);
  await button(page, "2 newer spots").waitFor();
  const frozen = await spotCalls(page);
  assert.equal(frozen.length, 40);
  assert(!frozen.includes("DL5XX") && !frozen.includes("DL9NEW"));
});

test("an Openings drill-down uses the grid's 15-minute window and Show all returns ordinary Spots", async t => {
  const page = await editor(t);
  const now = new Date("2026-11-25T12:00:00Z");
  await page.clock.setFixedTime(now);
  await feedReports(page, [tenEU("DL1AA", 899_000, 28010), tenEU("F1OLD", 900_000, 28020), tenEU("G1FAST", -60_000, 28030)]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").click();
  await waitForSpotCalls(page, ["DL1AA"]);
  await page.clock.setFixedTime(new Date(Number(now) + 1000));
  await waitForSpotCalls(page, []);
  assert.match(await spotsFooter(page).textContent(), /^0 stations in the last 15 minutes on 10m to Europe/);
  await button(page, "Show all").click();
  for (const call of ["DL1AA", "F1OLD", "G1FAST"]) await page.locator(".stream .row .c-dx b").getByText(call, { exact: true }).waitFor();
  assert.equal(await bandTile(page, "All").getAttribute("aria-selected"), "true");
  await openOpenings(page);
  assert.equal(await openingsCell(page, "10m to Europe: 0 stations").isDisabled(), true);
});

test("widening an Openings drill-down returns ordinary Spots and the cell's focus re-enters it", async t => {
  const page = await editor(t);
  await feedReports(page, [
    tenEU("DL1AA", 1000, 28010), tenEU("DL2OLD", 1_200_000, 28020),
    ["K1AA", "10m", "CW", 1000, false, usaDX, { freq: 28030, path: "MEDIUM" }],
    ["DL3AA", "20m", "CW", 1000, false, germanyDX, { path: "HIGH" }],
  ]);
  await button(page, "Close filters").click();
  const cell = openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station");
  const continent = button(page, "DX in Europe");

  await openOpenings(page);
  await cell.click();
  await waitForSpotCalls(page, ["DL1AA"]);
  await bandTile(page, "All").click();
  await waitForSpotCalls(page, ["DL3AA", "DL2OLD", "DL1AA"]);
  await continent.waitFor();
  // Plain Spots carries no routine footer (ADR-0437).
  assert.equal(await page.locator(".stream .tfoot").count(), 0);
  await bandTile(page, "20m").click();
  await waitForSpotCalls(page, ["DL3AA"]);
  await continent.waitFor();
  await bandTile(page, "10m").click();
  await waitForSpotCalls(page, ["DL1AA"]);
  await continent.click();
  await page.locator(".stream .row .c-dx b").getByText("K1AA", { exact: true }).waitFor();
  await page.locator(".stream .row .c-dx b").getByText("DL2OLD", { exact: true }).waitFor();

  // A draft that drops the band falls back to All with the continent still set: ordinary preview with dimming.
  await openOpenings(page);
  await cell.click();
  await waitForSpotCalls(page, ["DL1AA"]);
  await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
  await editRule(page, 1, "BAND=20m AND MODE=CW");
  await bandTile(page, "All").and(page.locator('[aria-selected="true"]')).waitFor();
  await page.locator(".stream .row.hidden .c-dx b").getByText("DL1AA", { exact: true }).waitFor();
  await page.locator(".stream .row:not(.hidden) .c-dx b").getByText("DL3AA", { exact: true }).waitFor();
  assert.match(await spotsFooter(page).textContent(), /^Preview of /);
});

test("band shortcuts and toggles retain Europe and recompute the original cell on return", async t => {
  const page = await repeatPage(t);
  const now = new Date("2026-12-18T12:00:00Z");
  await page.clock.setFixedTime(now);
  await feedReports(page, [
    tenEU("DL1AA", 899_000, 28010), tenEU("DL2BB", 1000, 28020),
    ["K1AA", "10m", "CW", 1000, false, usaDX, { freq: 28030 }],
    ["K2BB", "20m", "CW", 1000, false, usaDX],
    ["DL3CC", "20m", "CW", 1000, false, germanyDX],
  ]);
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 2 stations. DL: Favorable, 2 stations").click();
  await waitForSpotCalls(page, ["DL2BB", "DL1AA"]);
  await page.keyboard.press("[");
  await waitForSpotCalls(page, ["DL3CC"]);
  await button(page, "DX in Europe").waitFor();
  await page.clock.setFixedTime(new Date(+now + 1000));
  await page.keyboard.press("]");
  await waitForSpotCalls(page, ["DL2BB"]);
  assert.match(await spotsFooter(page).textContent(), /latest spot per station/);

  await bandTile(page, "10m").click();
  await bandTile(page, "All").and(page.locator('[aria-selected="true"]')).waitFor();
  await waitForSpotCalls(page, ["DL3CC", "DL2BB", "DL1AA"]);
  await button(page, "DX in Europe").click();
  await bandTile(page, "10m").click();
  await waitForSpotCalls(page, ["K1AA", "DL2BB", "DL1AA"]);
  // A manual choice after clearing Europe must survive the Spots action.
  // Navigate away and back as well so the final check observes fresh rows.
  const spots = page.getByRole("link", { name: "Spots", exact: true });
  await spots.click();
  await openOpenings(page);
  await page.locator(".op-table").waitFor();
  await spots.click();
  await waitForSpotCalls(page, ["K1AA", "DL2BB", "DL1AA"]);
  assert.equal(await bandTile(page, "10m").getAttribute("aria-selected"), "true");
});

test("a continent card follows band changes and returns to the current map range", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [
    tenEU("DL1A", 1000, 28700), tenEU("DL1B", 1000, 28700.1),
    ["K1AA", "10m", "CW", 1000, false, usaDX, { freq: 28030 }],
    ["K2BB", "20m", "CW", 1000, false, usaDX],
  ]);
  await bandTile(page, "10m").click();
  await page.locator(".op-card").filter({ hasText: "Europe" }).click();
  await waitForSpotCalls(page, ["DL1A"]);
  await bandTile(page, "20m").click();
  await page.locator(".stream .empty").waitFor();
  await button(page, "DX in Europe").waitFor();
  await bandTile(page, "20m").locator(".bc").getByText("1", { exact: true }).waitFor();
  // The strip still counts the US report, while both panels follow Europe.
  await checkRail(page, 0);
  assert.equal(await page.locator(".bm-vspot").count(), 0);
  await bandTile(page, "All").click();
  await waitForSpotCalls(page, ["DL1B", "DL1A"]);
  await bandTile(page, "10m").click();
  await waitForSpotCalls(page, ["DL1A"]);
  await page.locator(".bm-chip").getByText("Upper").click();
  await waitForSpotCalls(page, ["DL1B"]);
  await page.locator(".bm-cont-pill").click();
  await waitForSpotCalls(page, ["K1AA", "DL1B", "DL1A"]);
});

test("an Openings drill-down follows the grid for unreadable, stale and native CC rules", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW OR MODE=FT8")] });
  await feedReports(page, [tenEU("DL1AA", 1000, 28010), ["DL9FT", "10m", "FT8", 1000, false, germanyDX, { freq: 28074, path: "HIGH" }]]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 2 stations. DL: Favorable, 2 stations").click();
  await waitForSpotCalls(page, ["DL9FT", "DL1AA"]);

  // Unreadable draft: the grid is empty, and so is the list.
  await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
  await editRule(page, 1, "MODE=");
  await waitForSpotCalls(page, []);
  assert.match(await spotsFooter(page).textContent(), /Draft rules can't be read yet — fix them to see stations · newest first$/);

  // A valid draft on a stale base: the status line shows applied rules, the list follows the draft.
  await card(page, 1).getByLabel("Expression", { exact: true }).fill("MODE=CW");
  await waitForSpotCalls(page, ["DL1AA"]);
  await page.evaluate(async () => { peer.revision++; await cluster.refreshConfig(); });
  await page.getByText("Showing applied rules", { exact: true }).waitFor();
  await waitForSpotCalls(page, ["DL1AA"]);
  assert.match(await spotsFooter(page).textContent(), / · using your edited rules · newest first$/);

  // The CC note needs a loaded profile whose active dialect is not GO.
  const footerFor = conn => page.evaluate(conn => {
    const saved = S.snap;
    S.snap = { ...saved, conn: { ...saved.conn, ...conn } };
    try { return openingCellFooter({ band: "10m", cont: "EU" }, 1); } finally { S.snap = saved; }
  }, conn);
  assert.match(await footerFor({ configLoaded: true, activeDialect: "cc", mode: "live" }), / · GO rules applied locally here$/);
  assert.doesNotMatch(await footerFor({ configLoaded: false, activeDialect: "cc", mode: "live" }), /GO rules applied/);
  assert.doesNotMatch(await footerFor({ configLoaded: true, activeDialect: "go", mode: "live" }), /GO rules applied/);
  assert.doesNotMatch(await footerFor({ configLoaded: true, activeDialect: "cc", mode: "replay" }), /GO rules applied/);
});

test("on a native CC login an Openings drill-down applies the GO rules locally, like its cell", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW")] });
  await feedReports(page, [tenEU("DL1AA", 2000, 28010), ["DL9FT", "10m", "FT8", 1000, false, germanyDX, { freq: 28074, path: "HIGH" }]]);
  await button(page, "Close filters").click();
  await page.evaluate(async () => { peer.dialect = "cc"; peer.revision++; await cluster.refreshConfig(); });
  await page.getByText("GO rules inactive · band counts unavailable", { exact: true }).waitFor();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").click();
  await waitForSpotCalls(page, ["DL1AA"]);
  assert.match(await spotsFooter(page).textContent(), / · GO rules applied locally here · newest first$/);
  // Ordinary Spots shows what the node delivered under CC.
  await button(page, "DX in Europe").click();
  await waitForSpotCalls(page, ["DL9FT", "DL1AA"]);
});

test("Openings picks up new reports at capacity and ages the ranking on a quiet feed", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=20m")] });
  const now = new Date("2026-11-25T12:00:00Z");
  await page.clock.setFixedTime(now);
  await openOpenings(page);
  await feedReports(page, Array.from({ length: 30000 }, () => ["I1AA", "20m", "CW", 899_000, false, [248, "Italy", "EU"], { path: "HIGH" }]));
  await openingsCell(page, "20m to Europe: 1 station. I: Favorable, 1 station").waitFor();
  await feedReports(page, [
    ["DL1AA", "20m", "CW", 1000, false, [230, "Fed. Rep. of Germany", "EU"], { path: "MEDIUM" }],
    ["G1FAST", "20m", "CW", -60_000, false, [223, "England", "EU"], { path: "HIGH" }],
    ["F1OLD", "20m", "CW", 900_000, false, [227, "France", "EU"], { path: "HIGH" }],
  ]);
  assert.equal(await page.evaluate(() => cluster.sample.length), 30000);
  await openingsCell(page, "20m to Europe: 2 stations. I: Favorable, 1 station; DL: Workable, 1 station").waitFor();
  await page.clock.setFixedTime(new Date(Number(now) + 1000));
  await openingsCell(page, "20m to Europe: 1 station. DL: Workable, 1 station").waitFor();
});

test("Openings applies timestamp/cross-mode deduplication, second-best ratings, CQ-zone splits, unrated cells, and grid notes", async t => {
  const page = await editor(t, { rules: [] });
  await button(page, "Close filters").click();
  await openOpenings(page);

  // The note beside the switch reflects explicit grid, derived grid, and missing grid.
  const noteIs = text => page.waitForFunction(text => document.querySelector(".op-note")?.textContent === text, text);
  await page.evaluate(() => {
    set({ snap: { ...S.snap, settings: { ...S.snap.settings, grid: "FN42" }, operatingGrid: "FN42", operatingGridDerived: false } });
  });
  await noteIs("Path ratings from FN42");
  await page.evaluate(() => {
    set({ snap: { ...S.snap, settings: { ...S.snap.settings, grid: "" }, operatingGrid: "EM73", operatingGridDerived: true } });
  });
  await noteIs("Path ratings from your derived grid (EM73)");
  await page.evaluate(() => {
    set({ snap: { ...S.snap, settings: { ...S.snap.settings, grid: "" }, operatingGrid: "", operatingGridDerived: false } });
  });
  await noteIs("Set your grid to see path ratings");
  assert.equal(await page.locator(".op-cue").count(), 0);

  const germany = [230, "Fed. Rep. of Germany", "EU", 14];
  const england = [223, "England", "EU", 14];
  const netherlands = [263, "Netherlands", "EU", 14];
  await feedReports(page, [
    // DL: 1 HIGH + 2 MEDIUM + 4 LOW => Workable (7 stations).
    ["DL1A", "20m", "CW", 4000, false, germany, { path: "HIGH" }],
    ["DL2A", "20m", "CW", 4000, false, germany, { path: "MEDIUM" }],
    ["DL3A", "20m", "CW", 4000, false, germany, { path: "MEDIUM" }],
    ["DL4A", "20m", "CW", 4000, false, germany, { path: "LOW" }],
    ["DL5A", "20m", "CW", 4000, false, germany, { path: "LOW" }],
    ["DL6A", "20m", "CW", 4000, false, germany, { path: "LOW" }],
    ["DL7A", "20m", "CW", 4000, false, germany, { path: "LOW" }],
    // Cross-mode + out-of-order: G1A newer FT8 (HIGH) beats delayed older CW (CLOSED).
    ["G1A", "20m", "FT8", 2000, false, england, { path: "HIGH" }],
    ["G1A", "20m", "CW", 8000, false, england, { path: "CLOSED" }],
    // HIGH -> INSUFFICIENT moves G2A to "not rated" (not counted in G tag).
    ["G2A", "20m", "CW", 6000, false, england, { path: "HIGH" }],
    ["G2A", "20m", "FT8", 1000, false, england, { path: "INSUFFICIENT" }],
    // All-unrated country appears only in footnote, not as a tag.
    ["PA1A", "20m", "CW", 2000, false, netherlands, { path: "INSUFFICIENT" }],
    ["PA2A", "20m", "CW", 2000, false, netherlands, { path: "INSUFFICIENT" }],
    // CQ-zone split + zone 5 -> 0 fallback + other split entities.
    ["K1A", "20m", "CW", 2000, false, [291, "United States", "NA", 5], { path: "HIGH" }],
    ["K2A", "20m", "CW", 5000, false, [291, "United States", "NA", 5], { path: "HIGH" }],
    ["K2A", "20m", "FT8", 1000, false, [291, "United States", "NA", 0], { path: "MEDIUM" }],
    ["VE7A", "20m", "CW", 2000, false, [1, "Canada", "NA", 3], { path: "LOW" }],
    ["UA9A", "20m", "CW", 2000, false, [15, "Asiatic Russia", "AS", 17], { path: "HIGH" }],
    ["VK2A", "20m", "CW", 2000, false, [150, "Australia", "OC", 30], { path: "MEDIUM" }],
    ["PY1A", "20m", "CW", 2000, false, [108, "Brazil", "SA", 11], { path: "UNLIKELY" }],
    // 100%-unrated cell remains clickable.
    ["JA1U", "40m", "CW", 2000, false, [339, "Japan", "AS", 25], { path: "INSUFFICIENT" }],
  ]);

  const eu = openingsCell(page, "20m to Europe: 11 stations. G: Favorable, 1 station; DL: Workable, 7 stations. 3 not rated");
  await eu.waitFor();
  assert.deepEqual(await eu.locator(".op-tags > .op-tag").allTextContents(), ["G 1", "DL 7"]);
  assert.equal(await eu.locator(".op-unrated").textContent(), "3 not rated");

  const na = openingsCell(page, "20m to North America: 3 stations. K·5: Favorable, 1 station; K: Workable, 1 station; VE·3: Weak, 1 station");
  await na.waitFor();
  await openingsCell(page, "20m to Asia: 1 station. UA9·17: Favorable, 1 station").waitFor();
  await openingsCell(page, "20m to Oceania: 1 station. VK·30: Workable, 1 station").waitFor();
  await openingsCell(page, "20m to South America: 1 station. PY·11: Poor, 1 station").waitFor();

  // Check 320px fit for split tag UA9·17 1.
  await page.setViewportSize({ width: 320, height: 920 });
  const asia = openingsCell(page, "20m to Asia: 1 station. UA9·17: Favorable, 1 station");
  await asia.scrollIntoViewIfNeeded();
  assert.equal(await asia.evaluate(cell => {
    const b = cell.getBoundingClientRect();
    const t = cell.querySelector(".op-tag").getBoundingClientRect();
    return t.left >= b.left && t.right <= b.right && t.bottom <= b.bottom;
  }), true);

  // 100%-unrated cell stays enabled and drills down.
  const unratedCell = openingsCell(page, "40m to Asia: 1 station. 1 not rated");
  assert.equal(await unratedCell.isEnabled(), true);
  await unratedCell.click();
  await page.getByRole("region", { name: "Spots", exact: true }).waitFor();
});

// ---------------------------------------------------------------- Openings tags by zone
// Zone fixtures pass explicit CQ and ITU zones; omitted fields inherit the
// capture's W1AW (CQ 5, ITU 8).
const zdx = (adif, country, cont, cq, itu) => [adif, country, cont, cq, itu];
const DLZ = zdx(230, "Fed. Rep. of Germany", "EU", 14, 28), GZ = zdx(223, "England", "EU", 14, 27);
const SMZ = zdx(284, "Sweden", "EU", 14, 18), IZ = zdx(248, "Italy", "EU", 15, 28), OHZ = zdx(224, "Finland", "EU", 15, 18);
const zrep = (call, band, dx, path) => [call, band, "CW", 1000, false, dx, { path }];

test("the Openings tags switch replaces the header and regroups tags by country, CQ zone and ITU zone in place", async t => {
  const page = await editor(t, { rules: [] });
  await feedReports(page, [
    zrep("DL1A", "20m", DLZ, "HIGH"), zrep("DL2A", "20m", DLZ, "MEDIUM"), zrep("G1A", "20m", GZ, "HIGH"),
    zrep("SM1A", "20m", SMZ, "MEDIUM"), zrep("SM2A", "20m", SMZ, "LOW"), zrep("I1A", "20m", IZ, "MEDIUM"), zrep("OH1A", "20m", OHZ, "LOW"),
  ]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await tagsSwitch(page).waitFor();
  const region = page.getByRole("region", { name: "Openings", exact: true });
  assert.equal(await region.getByText("Where the bands are open").count(), 0);
  assert.equal(await region.locator("h2").count(), 0);
  assert.equal(await region.getByText(/^Stations that pass your/).count(), 0);
  assert.deepEqual(await tagsSwitch(page).getByRole("radio").allTextContents(), ["Country", "CQ zone", "ITU zone"]);
  assert.equal(await tagMode(page, "Country").getAttribute("aria-checked"), "true");

  const legend = page.locator(".op-legend > div").last();
  const country = openingsCell(page, "20m to Europe: 7 stations. G: Favorable, 1 station; DL: Workable, 2 stations; I: Workable, 1 station; SM: Weak, 2 stations; OH: Weak, 1 station");
  assert.deepEqual(await cellTags(country), ["G 1", "DL 2", "I 1", "SM 2", "OH 1"]);
  assert.match(await legend.textContent(), /Tags: stations per country or zone, colored/);

  await tagMode(page, "CQ zone").click();
  const cq = openingsCell(page, "20m to Europe: 7 stations. CQ14: Favorable, 5 stations; CQ15: Weak, 2 stations");
  assert.deepEqual(await cellTags(cq), ["CQ14 5", "CQ15 2"]);
  assert.equal(await cq.locator(".op-tag").first().getAttribute("title"), "CQ14: Favorable (5 stations)");
  assert.equal(await tagMode(page, "CQ zone").getAttribute("aria-checked"), "true");
  assert.equal(await tagMode(page, "Country").getAttribute("aria-checked"), "false");
  assert.match(await legend.textContent(), /Tags: stations per CQ zone, colored/);
  assert.equal(await page.evaluate(() => JSON.parse(localStorage.getItem("gcui.prefs")).openingsTags), "cq");

  await tagMode(page, "ITU zone").click();
  const itu = openingsCell(page, "20m to Europe: 7 stations. ITU27: Favorable, 1 station; ITU28: Workable, 3 stations; ITU18: Weak, 3 stations");
  assert.deepEqual(await cellTags(itu), ["ITU27 1", "ITU28 3", "ITU18 3"]);
  assert.match(await legend.textContent(), /Tags: stations per ITU zone, colored/);

  await tagMode(page, "Country").click();
  assert.deepEqual(await cellTags(country), ["G 1", "DL 2", "I 1", "SM 2", "OH 1"]);

  // A zone-mode cell still drills down to every station it counted.
  await tagMode(page, "CQ zone").click();
  await cq.click();
  await waitForSpotCalls(page, ["OH1A", "I1A", "SM2A", "SM1A", "G1A", "DL2A", "DL1A"]);
  assert.match(await spotsFooter(page).textContent(), /^7 stations in the last 15 minutes on 20m to Europe/);
});

test("a zone tag is rated from all of its stations with the two-station rule", async t => {
  const page = await editor(t, { rules: [] });
  await feedReports(page, [
    // Each country is Weak; together CQ14 has two HIGH stations.
    zrep("DL1B", "20m", DLZ, "HIGH"), zrep("DL2B", "20m", DLZ, "LOW"), zrep("SM1B", "20m", SMZ, "HIGH"), zrep("SM2B", "20m", SMZ, "LOW"),
    // One HIGH station alone does not make CQ15 Favorable.
    zrep("I1B", "40m", IZ, "HIGH"), zrep("OH1B", "40m", OHZ, "LOW"), zrep("OH2B", "40m", OHZ, "LOW"),
  ]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "20m to Europe: 4 stations. DL: Weak, 2 stations; SM: Weak, 2 stations").waitFor();
  await openingsCell(page, "40m to Europe: 3 stations. I: Favorable, 1 station; OH: Weak, 2 stations").waitFor();

  await tagMode(page, "CQ zone").click();
  const merged = openingsCell(page, "20m to Europe: 4 stations. CQ14: Favorable, 4 stations");
  assert.deepEqual(await cellTags(merged), ["CQ14 4"]);
  const threshold = openingsCell(page, "40m to Europe: 3 stations. CQ15: Weak, 3 stations");
  assert.deepEqual(await cellTags(threshold), ["CQ15 3"]);
  assert.equal(await threshold.locator(".op-tag.p-low").count(), 1);

  await tagMode(page, "ITU zone").click();
  assert.deepEqual(await cellTags(openingsCell(page, "40m to Europe: 3 stations. ITU28: Favorable, 1 station; ITU18: Weak, 2 stations")), ["ITU28 1", "ITU18 2"]);
});

test("zone tags tie-break by zone number, drop per-country splits, and follow the continent column", async t => {
  const page = await editor(t, { rules: [] });
  await feedReports(page, [
    zrep("K1T", "20m", zdx(291, "United States", "NA", 5, 8), "MEDIUM"),
    zrep("KP4T", "20m", zdx(202, "Puerto Rico", "NA", 8, 11), "MEDIUM"),
    zrep("HK1T", "20m", zdx(116, "Colombia", "SA", 9, 12), "MEDIUM"),
    zrep("PY1T", "20m", zdx(108, "Brazil", "SA", 11, 15), "MEDIUM"),
    zrep("W6S", "40m", zdx(291, "United States", "NA", 3, 6), "HIGH"),
    zrep("K0S", "40m", zdx(291, "United States", "NA", 4, 7), "MEDIUM"),
    zrep("K1S", "40m", zdx(291, "United States", "NA", 5, 8), "MEDIUM"),
    zrep("SV1C", "80m", zdx(236, "Greece", "EU", 20, 28), "MEDIUM"),
    zrep("4X1C", "80m", zdx(336, "Israel", "AS", 20, 39), "MEDIUM"), zrep("4X2C", "80m", zdx(336, "Israel", "AS", 20, 39), "MEDIUM"),
  ]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  const usCountry = openingsCell(page, "40m to North America: 3 stations. K·3: Favorable, 1 station; K·4: Workable, 1 station; K·5: Workable, 1 station");
  assert.deepEqual(await cellTags(usCountry), ["K·3 1", "K·4 1", "K·5 1"]);

  await tagMode(page, "CQ zone").click();
  assert.deepEqual(await cellTags(openingsCell(page, "20m to South America: 2 stations. CQ9: Workable, 1 station; CQ11: Workable, 1 station")), ["CQ9 1", "CQ11 1"]);
  const usCq = openingsCell(page, "40m to North America: 3 stations. CQ3: Favorable, 1 station; CQ4: Workable, 1 station; CQ5: Workable, 1 station");
  assert.deepEqual(await cellTags(usCq), ["CQ3 1", "CQ4 1", "CQ5 1"]);
  assert.equal(await page.locator(".op-tag").filter({ hasText: "K·" }).count(), 0);
  await openingsCell(page, "80m to Europe: 1 station. CQ20: Workable, 1 station").waitFor();
  await openingsCell(page, "80m to Asia: 2 stations. CQ20: Workable, 2 stations").waitFor();

  await tagMode(page, "ITU zone").click();
  assert.deepEqual(await cellTags(openingsCell(page, "20m to North America: 2 stations. ITU8: Workable, 1 station; ITU11: Workable, 1 station")), ["ITU8 1", "ITU11 1"]);

  await tagMode(page, "Country").click();
  assert.deepEqual(await cellTags(usCountry), ["K·3 1", "K·4 1", "K·5 1"]);
});

test("a rated station without a valid zone counts but gets no zone tag", async t => {
  const page = await editor(t, { rules: [] });
  await feedReports(page, [
    zrep("DL1Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", null, null), "HIGH"),
    zrep("DL2Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", 0, 0), "HIGH"),
    zrep("DL3Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", -1, -1), "HIGH"),
    zrep("DL4Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", 41, 91), "HIGH"),
    zrep("DL5Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", 14.5, 28.5), "HIGH"),
    zrep("DL6Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", 14, null), "LOW"),
    zrep("G1Z", "20m", zdx(223, "England", "EU", 40, 90), "MEDIUM"),
    zrep("DL7Z", "20m", zdx(230, "Fed. Rep. of Germany", "EU", 14, 28), "INSUFFICIENT"),
    zrep("ZZ1Z", "20m", zdx(null, null, "EU", 15, 28), "HIGH"),
  ]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "20m to Europe: 9 stations. DL: Favorable, 6 stations; G: Workable, 1 station. 1 not rated").waitFor();
  await tagMode(page, "CQ zone").click();
  const cq = openingsCell(page, "20m to Europe: 9 stations. CQ15: Favorable, 1 station; CQ40: Workable, 1 station; CQ14: Weak, 1 station. 1 not rated");
  assert.deepEqual(await cellTags(cq), ["CQ15 1", "CQ40 1", "CQ14 1"]);
  assert.equal(await cq.locator(".op-unrated").textContent(), "1 not rated");
  await tagMode(page, "ITU zone").click();
  assert.deepEqual(await cellTags(openingsCell(page, "20m to Europe: 9 stations. ITU28: Favorable, 1 station; ITU90: Workable, 1 station. 1 not rated")), ["ITU28 1", "ITU90 1"]);
});

test("the Openings tags choice survives a reload, and a bad stored value shows Country", async t => {
  const page = await editor(t, { rules: [] });
  await button(page, "Close filters").click();
  await openOpenings(page);
  await tagMode(page, "ITU zone").click();
  await page.reload();
  await button(page.getByRole("dialog", { name: "Connect to GoCluster" }), "Close").click();
  await openOpenings(page);
  assert.equal(await tagMode(page, "ITU zone").getAttribute("aria-checked"), "true");
  await button(page, "Settings").click();
  const settings = page.getByRole("dialog", { name: "Settings", exact: true });
  await settings.waitFor();
  assert.equal(await settings.getByRole("radiogroup", { name: "Openings tags" }).count(), 0);
  assert.equal(await settings.getByText("Openings tags").count(), 0);

  for (const stored of ["zones", ["cq"], 2, null]) {
    const bad = await editor(t, { rules: [] }, undefined, p => p.addInitScript(stored => {
      localStorage.setItem("gcui.prefs", JSON.stringify({ openingsTags: stored, distanceUnit: "mi" }));
    }, stored));
    await feedReports(bad, [zrep("DL1S", "20m", DLZ, "HIGH")]);
    await button(bad, "Close filters").click();
    await openOpenings(bad);
    await openingsCell(bad, "20m to Europe: 1 station. DL: Favorable, 1 station").waitFor();
    assert.equal(await tagMode(bad, "Country").getAttribute("aria-checked"), "true", `stored ${JSON.stringify(stored)}`);
    assert.equal(await tagsSwitch(bad).locator('[aria-checked="true"]').count(), 1);
    assert.equal(await bad.evaluate(() => S.prefs.distanceUnit), "mi");
    await bad.close();
  }
});

test("wide zone tags, +N and the switch row fit at desktop and 320px", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=80m")] });
  const zone = (prefix, n, dx) => Array.from({ length: n }, (_, i) => zrep(`${prefix}${i}W`, "80m", dx, "MEDIUM"));
  await feedReports(page, [
    ...zone("DL", 123, DLZ), ...zone("G", 110, GZ), ...zone("SM", 105, SMZ),
    ...zone("LY", 104, zdx(146, "Lithuania", "EU", 15, 29)), ...zone("EA", 103, zdx(281, "Spain", "EU", 14, 37)),
    zrep("TA1W", "80m", zdx(390, "European Turkey", "EU", 20, 39), "MEDIUM"),
    zrep("DL9U", "80m", DLZ, "INSUFFICIENT"), zrep("DL8U", "80m", DLZ, "INSUFFICIENT"),
  ]);
  // The longest note: a derived grid plus the draft cue.
  await editRule(page, 1, "BAND=80m OR BAND=40m");
  await button(page, "Close filters").click();
  await page.evaluate(() => {
    set({ snap: { ...S.snap, settings: { ...S.snap.settings, grid: "" }, operatingGrid: "FN31PR", operatingGridDerived: true } });
  });
  await openOpenings(page);
  await tagMode(page, "ITU zone").click();
  const cell = openingsCell(page, "80m to Europe: 548 stations. ITU28: Workable, 123 stations; ITU27: Workable, 110 stations; ITU18: Workable, 105 stations; ITU29: Workable, 104 stations; ITU37: Workable, 103 stations; +1 more. 2 not rated");
  assert.deepEqual(await cellTags(cell), ["ITU28 123", "ITU27 110", "ITU18 105", "ITU29 104", "ITU37 103"]);
  assert.equal(await cell.locator(".op-more").textContent(), "+1");
  assert.equal(await opNote(page).textContent(), "Path ratings from your derived grid (FN31PR) · Using your edited filters");

  for (const width of [1400, 320]) {
    await page.setViewportSize({ width, height: 920 });
    const row = await page.locator(".op-head").evaluate(head => {
      const vw = document.documentElement.clientWidth;
      return [...head.querySelectorAll('[role="radio"], .op-note')].map(el => {
        const { left, right, width } = el.getBoundingClientRect();
        return width > 0 && left >= 0 && right <= vw;
      });
    });
    assert(row.length === 4 && row.every(Boolean), `Switch and note fit the viewport at ${width}px`);
    await cell.scrollIntoViewIfNeeded();
    const fits = await cell.evaluate(cell => {
      const b = cell.getBoundingClientRect();
      return [...cell.querySelectorAll(".op-tag, .op-more, .op-unrated")].map(el => {
        const { left, right, bottom } = el.getBoundingClientRect();
        return left >= b.left && right <= b.right && bottom <= b.bottom;
      });
    });
    assert(fits.length === 7 && fits.every(Boolean), `Tags, +N and footnote fit inside the cell at ${width}px`);
  }
});

test("the note beside the switch says when the grid uses unapplied filter edits", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW OR MODE=FT8")] });
  await feedReports(page, [tenEU("DL1AA", 1000, 28010), ["DL9FT", "10m", "FT8", 1000, false, germanyDX, { freq: 28074, path: "HIGH" }]]);
  await openOpenings(page);
  const cue = page.locator(".op-cue");
  const cueIs = text => page.waitForFunction(text => (document.querySelector(".op-cue")?.textContent ?? "") === text, text);
  await openingsCell(page, "10m to Europe: 2 stations. DL: Favorable, 2 stations").waitFor();
  assert.equal(await cue.count(), 0);

  await editRule(page, 1, "MODE=CW");
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await cueIs("Using your edited filters");
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").waitFor();
  assert.match(await opNote(page).textContent(), / · Using your edited filters$/);

  // An edit typed back to the original is not an edit.
  const expression = card(page, 1).getByLabel("Expression", { exact: true });
  await expression.fill("MODE=CW OR MODE=FT8");
  await cueIs("");
  await openingsCell(page, "10m to Europe: 2 stations. DL: Favorable, 2 stations").waitFor();

  await expression.fill("MODE=");
  await cueIs("Edited filters can't be read yet");
  assert.equal(await openingsCell(page, "10m to Europe: 0 stations").isDisabled(), true);

  // A valid draft on a stale base: the status line shows applied rules, the grid and cue follow the draft.
  await expression.fill("MODE=CW");
  await cueIs("Using your edited filters");
  await page.evaluate(async () => { peer.revision++; await cluster.refreshConfig(); });
  await page.getByText("Showing applied rules", { exact: true }).waitFor();
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").waitFor();
  assert.equal(await cue.textContent(), "Using your edited filters");

  await button(page, "Discard").click();
  await cueIs("");
  await openingsCell(page, "10m to Europe: 2 stations. DL: Favorable, 2 stations").waitFor();
});

test("no draft cue when the applied rules themselves cannot be read", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=")] });
  await feedReports(page, [tenEU("DL1AA", 1000, 28010)]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  assert.equal(await openingsCell(page, "10m to Europe: 0 stations").isDisabled(), true);
  assert.equal(await page.evaluate(() => Boolean(openingsMatches().error) && !S.draft), true);
  assert.equal(await page.locator(".op-cue").count(), 0);
});

test("in Replay an unreadable draft shows the cue where no status pill appears", async t => {
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.goto(site);
  await page.evaluate(records => {
    cluster.startReplay(records.map(record => JSON.stringify(record)).join("\n"), "Local fixture");
    showView("openings", { connectOpen: false });
  }, capture);
  await tagsSwitch(page).waitFor();
  assert.equal(await page.locator(".op-cue").count(), 0);
  await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
  await button(page, "Start from a recipe").click();
  await page.getByRole("button", { name: /CW on the contest bands/ }).click();
  await page.locator(".op-cue").getByText("Using your edited filters", { exact: true }).waitFor();
  const slot = await page.evaluate(() => S.draft.cards[0].slot);
  await editRule(page, slot, "MODE=");
  await page.locator(".op-cue").getByText("Edited filters can't be read yet", { exact: true }).waitFor();
  assert.equal(await page.locator(".status-line .pill.draft").count(), 0);
});

// Colour roles (ADR-0439, ADR-0443): path colours follow VOACAP order and never use red, Closed is an
// outline, "?" is a quiet outline while "B" stays red, rows carry no band colour and mode is plain text.
// Measurements use computed styles on their real surfaces, in all four themes.
const COLOR_FNS = `
  function parseColor(str) {
    str = String(str).trim();
    let m = str.match(/^#([0-9a-f]{6})$/i);
    if (m) return [0, 2, 4].map(i => parseInt(m[1].slice(i, i + 2), 16)).concat(1);
    m = str.match(/rgba?\\((\\d+(?:\\.\\d+)?),\\s*(\\d+(?:\\.\\d+)?),\\s*(\\d+(?:\\.\\d+)?)(?:,\\s*(\\d+(?:\\.\\d+)?))?\\)/);
    if (m) return [Number(m[1]), Number(m[2]), Number(m[3]), m[4] === undefined ? 1 : Number(m[4])];
    m = str.match(/color\\(srgb\\s+([\\d.]+)\\s+([\\d.]+)\\s+([\\d.]+)(?:\\s*\\/\\s*([\\d.]+))?\\)/);
    if (m) return [Number(m[1]) * 255, Number(m[2]) * 255, Number(m[3]) * 255, m[4] === undefined ? 1 : Number(m[4])];
    m = str.match(/oklch\\(([\\d.]+)(%?)\\s+([\\d.]+)\\s+([\\d.]+)(?:\\s*\\/\\s*([\\d.]+))?\\)/);
    if (m) {
      const L = Number(m[1]) / (m[2] ? 100 : 1), C = Number(m[3]), h = Number(m[4]) * Math.PI / 180;
      const a = C * Math.cos(h), b = C * Math.sin(h);
      const l = (L + 0.3963377774 * a + 0.2158037573 * b) ** 3;
      const mm = (L - 0.1055613458 * a - 0.0638541728 * b) ** 3;
      const s = (L - 0.0894841775 * a - 1.2914855480 * b) ** 3;
      const lin = [4.0767416621 * l - 3.3077115913 * mm + 0.2309699292 * s,
        -1.2684380046 * l + 2.6097574011 * mm - 0.3413193965 * s,
        -0.0041960863 * l - 0.7034186147 * mm + 1.7076147010 * s];
      const enc = v => { v = Math.min(1, Math.max(0, v)); return 255 * (v <= 0.0031308 ? 12.92 * v : 1.055 * v ** (1 / 2.4) - 0.055); };
      return [...lin.map(enc), m[5] === undefined ? 1 : Number(m[5])];
    }
    return null;
  }
  function blend(fg, bg) {
    const a = fg[3];
    return [fg[0] * a + bg[0] * (1 - a), fg[1] * a + bg[1] * (1 - a), fg[2] * a + bg[2] * (1 - a), 1];
  }
  function lum(c) {
    const ch = c.slice(0, 3).map(v => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; });
    return 0.2126 * ch[0] + 0.7152 * ch[1] + 0.0722 * ch[2];
  }
  function cr(c1, c2) {
    const l1 = lum(c1), l2 = lum(c2);
    return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
  }
  function isRed(c) {
    const [r, g, b] = c.slice(0, 3).map(v => v / 255);
    const max = Math.max(r, g, b), min = Math.min(r, g, b), l = (max + min) / 2, d = max - min;
    if (d === 0 || l <= 0.08 || l >= 0.92) return false;
    const s = d / (1 - Math.abs(2 * l - 1));
    let h = max === r ? ((g - b) / d) % 6 : max === g ? (b - r) / d + 2 : (r - g) / d + 4;
    h = (h * 60 + 360) % 360;
    return s > 0.25 && (h >= 345 || h <= 15);
  }
  function token(name) { return parseColor(getComputedStyle(document.documentElement).getPropertyValue(name)); }
  // The colour actually behind a point of the row: its own layers over the stream surface. A selected
  // row outside maximum contrast paints a gradient from a 16% accent wash to --row-sel at 45%.
  function rowBackdrop(row, x) {
    const surf = parseColor(getComputedStyle(document.querySelector(".stream")).backgroundColor);
    const s = getComputedStyle(row);
    if (s.backgroundImage !== "none") {
      const r = row.getBoundingClientRect();
      const t = Math.min(1, Math.max(0, (x - r.left) / r.width / 0.45));
      const acc = token("--accent"); acc[3] = 0.16;
      const c0 = blend(acc, surf), c1 = blend(token("--row-sel"), surf);
      return c0.map((v, i) => v + (c1[i] - v) * t);
    }
    return blend(parseColor(s.backgroundColor), surf);
  }
  function shapeOn(el, bg) {
    const s = getComputedStyle(el);
    const edge = blend(parseColor(s.borderTopColor), bg);
    const fill = blend(parseColor(s.backgroundColor), bg);
    return Math.max(s.borderTopStyle === "none" ? 1 : cr(edge, bg), cr(fill, bg));
  }
  // CIE Lab (D65) of an sRGB colour, its LCh form, and the CIEDE2000 difference (Sharma 2005).
  function toLab(c) {
    const [r, g, b] = c.slice(0, 3).map(v => { v /= 255; return v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; });
    const xyz = [(0.4124 * r + 0.3576 * g + 0.1805 * b) / 0.95047, 0.2126 * r + 0.7152 * g + 0.0722 * b, (0.0193 * r + 0.1192 * g + 0.9505 * b) / 1.08883];
    const [fx, fy, fz] = xyz.map(t => t > 216 / 24389 ? Math.cbrt(t) : (24389 / 27 * t + 16) / 116);
    return [116 * fy - 16, 500 * (fx - fy), 200 * (fy - fz)];
  }
  function lch(lab) { return [lab[0], Math.hypot(lab[1], lab[2]), (Math.atan2(lab[2], lab[1]) * 180 / Math.PI + 360) % 360]; }
  function de2000([L1, a1, b1], [L2, a2, b2]) {
    const rad = Math.PI / 180, cb = (Math.hypot(a1, b1) + Math.hypot(a2, b2)) / 2;
    const g = 0.5 * (1 - Math.sqrt(cb ** 7 / (cb ** 7 + 25 ** 7)));
    const ap1 = (1 + g) * a1, ap2 = (1 + g) * a2, cp1 = Math.hypot(ap1, b1), cp2 = Math.hypot(ap2, b2);
    const hp = (b, a) => (b === 0 && a === 0) ? 0 : (Math.atan2(b, a) / rad + 360) % 360;
    const h1 = hp(b1, ap1), h2 = hp(b2, ap2);
    let dh = 0;
    if (cp1 * cp2 !== 0) { dh = h2 - h1; if (dh > 180) dh -= 360; else if (dh < -180) dh += 360; }
    const dL = L2 - L1, dC = cp2 - cp1, dH = 2 * Math.sqrt(cp1 * cp2) * Math.sin(dh / 2 * rad);
    const lb = (L1 + L2) / 2, cbp = (cp1 + cp2) / 2;
    let hb = h1 + h2;
    if (cp1 * cp2 !== 0) hb = Math.abs(h1 - h2) <= 180 ? hb / 2 : (hb + (hb < 360 ? 360 : -360)) / 2;
    const tt = 1 - 0.17 * Math.cos((hb - 30) * rad) + 0.24 * Math.cos(2 * hb * rad) + 0.32 * Math.cos((3 * hb + 6) * rad) - 0.20 * Math.cos((4 * hb - 63) * rad);
    const rc = 2 * Math.sqrt(cbp ** 7 / (cbp ** 7 + 25 ** 7)), rt = -Math.sin(2 * 30 * Math.exp(-(((hb - 275) / 25) ** 2)) * rad) * rc;
    const sl = 1 + 0.015 * (lb - 50) ** 2 / Math.sqrt(20 + (lb - 50) ** 2), sc = 1 + 0.045 * cbp, sh = 1 + 0.015 * cbp * tt;
    return Math.sqrt((dL / sl) ** 2 + (dC / sc) ** 2 + (dH / sh) ** 2 + rt * (dC / sc) * (dH / sh));
  }
`;

const THEMES = [
  { name: "light", ui: "light", contrast: "normal", minText: 4.5 },
  { name: "dark", ui: "dark", contrast: "normal", minText: 4.5 },
  { name: "hc-light", ui: "light", contrast: "high", minText: 7.0 },
  { name: "hc-dark", ui: "dark", contrast: "high", minText: 7.0 },
];
const PATHS = ["HIGH", "MEDIUM", "LOW", "UNLIKELY", "CLOSED", "INSUFFICIENT"];
const setTheme = (page, { ui, contrast }) => page.evaluate(({ ui, contrast }) => {
  document.documentElement.dataset.ui = ui;
  document.documentElement.dataset.contrast = contrast;
}, { ui, contrast });

// One spot per path class, all 20m Europe so Openings shows every rated tag in one cell.
async function pathFixture(t) {
  const page = await editor(t, { rules: [rule(1, "PATH=HIGH,MEDIUM,LOW,UNLIKELY,CLOSED,INSUFFICIENT")] });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const adifs = [230, 227, 223, 248, 263, 209];
  await feedReports(page, PATHS.map((cls, i) => [
    `DL${i + 1}AA`, "20m", "CW", 9 * 60_000, false, [adifs[i], "Entity " + i, "EU", 14], { path: cls, freq: 14010 + 10 * i },
  ]));
  return page;
}

// No red, Closed outline and Not rated dotted, measured on the plain glyphs of the Spots list.
// ADR-0443 retired ADR-0439's rule that each level gains contrast against the card: VOACAP order
// tells levels apart by hue, not lightness.
const rampCheck = () => {
  const glyph = c => document.querySelector(`.stream .row:not(.sel) .pathg.p-${c}`);
  const out = [];
  for (const c of ["unlikely", "low", "medium", "high"]) {
    const g = glyph(c), s = getComputedStyle(g);
    const colours = [s.backgroundColor, s.borderTopColor, ...[...g.querySelectorAll("i")].map(i => getComputedStyle(i).backgroundColor)];
    for (const col of colours) if (isRed(parseColor(col))) out.push(`red:${c}:${col}`);
  }
  const closed = getComputedStyle(glyph("closed")), unrated = getComputedStyle(glyph("insufficient"));
  if (parseColor(closed.backgroundColor)[3] !== 0) out.push("closed-fill");
  if (closed.borderTopStyle !== "dashed") out.push("closed-style:" + closed.borderTopStyle);
  if (unrated.borderTopStyle !== "dotted") out.push("unrated-style:" + unrated.borderTopStyle);
  if (closed.borderTopColor === unrated.borderTopColor) out.push("closed-unrated-colour");
  return out;
};

// ADR-0441: neighbouring rated levels (Poor, Weak, Workable, Favorable) differ by at least 20 CIEDE2000;
// from Weak up, each level is at least as colourful and as warm (LCh chroma never falls, hue angle never
// rises); no rated fill is within 24.5 of a fault red. `!(x >= y)` so a NaN can never pass.
const ratingCheck = (fills, reds) => {
  const names = ["poor", "weak", "workable", "favorable"];
  const cols = fills.concat(reds).map(parseColor);
  if (cols.some(c => !c)) return ["unparsed"];
  const labs = cols.slice(0, 4).map(toLab), redLabs = cols.slice(4).map(toLab), out = [];
  for (let i = 1; i < 4; i++) {
    const d = de2000(labs[i - 1], labs[i]);
    if (!(d >= 20)) out.push(`step:${names[i - 1]}>${names[i]}:${d.toFixed(1)}`);
  }
  for (let i = 2; i < 4; i++) {
    const [, c0, h0] = lch(labs[i - 1]), [, c1, h1] = lch(labs[i]);
    if (!(c1 >= c0)) out.push(`fuller:${names[i]}`);
    if (!(h1 <= h0)) out.push(`warmer:${names[i]}`);
  }
  for (let i = 0; i < 4; i++) for (const r of redLabs) {
    const d = de2000(labs[i], r);
    if (!(d >= 24.5)) out.push(`red:${names[i]}:${d.toFixed(1)}`);
  }
  return out;
};

test("path ramp meets contrast on every row state, chips, Openings and the bandmap and never uses red", async t => {
  const page = await pathFixture(t);
  await openRule(page, 1);
  for (const mode of THEMES) {
    await setTheme(page, mode);

    // Filter PATH chips (selected .chip.on): shape contrast, Closed keeps its dashed edge.
    await page.locator(".chip.on .pathg").first().waitFor();
    const chipRes = await page.evaluate(({ fn }) => {
      eval(fn);
      const out = [];
      let checked = 0;
      for (const chip of document.querySelectorAll(".chip.on")) {
        const pg = chip.querySelector(".pathg");
        if (!pg) continue;
        checked++;
        const bg = parseColor(getComputedStyle(chip).backgroundColor);
        if (shapeOn(pg, bg) < 3.0) out.push(pg.className);
        if (pg.classList.contains("p-closed") && getComputedStyle(pg).borderTopStyle !== "dashed") out.push("chip-closed-style");
      }
      return { checked, out };
    }, { fn: COLOR_FNS });
    assert.equal(chipRes.checked, 6, `Checked all 6 PATH chips in ${mode.name}`);
    assert.deepEqual(chipRes.out, [], `Filter .chip.on path contrast failed in ${mode.name}`);

    await button(page, "Close filters").click();
    await page.locator(".stream .row").first().waitFor();
    await page.evaluate(() => set({ selSpot: null, drawer: null }));
    const rows = page.locator(".stream .row");
    assert.equal(await rows.count(), 6);

    assert.deepEqual(await page.evaluate(({ fn, check }) => { eval(fn); return eval(`(${check})`)(); }, { fn: COLOR_FNS, check: rampCheck.toString() }), [], `Ramp failed in ${mode.name}`);

    // Plain, hovered, selected, own and watched rows: every class against its real backdrop.
    const measureRows = label => page.evaluate(({ fn, label }) => {
      eval(fn);
      const out = [];
      for (const row of document.querySelectorAll(".stream .row")) {
        const pg = row.querySelector(".pathg"), r = pg.getBoundingClientRect();
        const bg = rowBackdrop(row, r.left + r.width / 2);
        const ratio = shapeOn(pg, bg);
        if (ratio < 3.0) out.push(`${label}:${pg.className}:${ratio.toFixed(2)}`);
      }
      return out;
    }, { fn: COLOR_FNS, label });
    assert.deepEqual(await measureRows("plain"), [], `Plain rows in ${mode.name}`);

    for (let i = 0; i < 6; i++) {
      await rows.nth(i).hover();
      const hovered = await page.evaluate(({ fn, i }) => {
        eval(fn);
        const row = document.querySelectorAll(".stream .row")[i];
        if (!row.matches(":hover")) return ["not-hovered"];
        const pg = row.querySelector(".pathg"), r = pg.getBoundingClientRect();
        const ratio = shapeOn(pg, rowBackdrop(row, r.left + r.width / 2));
        return ratio < 3.0 ? [`hover:${pg.className}:${ratio.toFixed(2)}`] : [];
      }, { fn: COLOR_FNS, i });
      assert.deepEqual(hovered, [], `Hovered row ${i} in ${mode.name}`);
    }
    await page.mouse.move(0, 0);

    for (let i = 0; i < 6; i++) {
      await page.evaluate(i => set({ selSpot: cluster.sample.find(s => s.dxCall === `DL${i + 1}AA`) }), i);
      await page.locator(`.stream .row.sel[data-call="DL${i + 1}AA"]`).waitFor();
      const sel = await page.evaluate(({ fn }) => {
        eval(fn);
        const row = document.querySelector(".stream .row.sel");
        const pg = row.querySelector(".pathg"), r = pg.getBoundingClientRect();
        const ratio = shapeOn(pg, rowBackdrop(row, r.left + r.width / 2));
        return ratio < 3.0 ? [`sel:${pg.className}:${ratio.toFixed(2)}`] : [];
      }, { fn: COLOR_FNS });
      assert.deepEqual(sel, [], `Selected row ${i} in ${mode.name}`);
    }
    await page.evaluate(() => set({ selSpot: null, drawer: null }));

    for (const state of ["own", "watch"]) {
      const res = await page.evaluate(({ fn, state }) => {
        eval(fn);
        const out = [];
        for (const row of document.querySelectorAll(".stream .row")) {
          row.classList.add(state);
          const pg = row.querySelector(".pathg"), r = pg.getBoundingClientRect();
          const ratio = shapeOn(pg, rowBackdrop(row, r.left + r.width / 2));
          if (ratio < 3.0) out.push(`${state}:${pg.className}:${ratio.toFixed(2)}`);
          row.classList.remove(state);
        }
        return out;
      }, { fn: COLOR_FNS, state });
      assert.deepEqual(res, [], `${state} rows in ${mode.name}`);
    }

    // Bandmap: plain, hovered, selected and watched pills.
    await page.evaluate(() => set({ focusBand: "20m" }));
    await page.locator(".bm-vspot .pathg").first().waitFor();
    const bm = await page.evaluate(({ fn }) => {
      eval(fn);
      const out = [];
      let checked = 0;
      const backdrop = el => {
        const layers = [];
        for (let n = el; n; n = n.parentElement) {
          const c = parseColor(getComputedStyle(n).backgroundColor);
          if (c && c[3] > 0) { layers.push(c); if (c[3] === 1) break; }
        }
        return layers.reverse().reduce((acc, c) => blend(c, acc), [255, 255, 255, 1]);
      };
      for (const spot of document.querySelectorAll(".bm-vspot")) {
        const pg = spot.querySelector(".pathg");
        if (!pg) continue;
        for (const state of ["", "sel", "watch"]) {
          if (state) spot.classList.add(state);
          checked++;
          const ratio = shapeOn(pg, backdrop(spot));
          if (ratio < 3.0) out.push(`${state || "plain"}:${pg.className}:${ratio.toFixed(2)}`);
          if (state) spot.classList.remove(state);
        }
        // Hover paints --row-hover on the pill.
        const hover = blend(token("--row-hover"), backdrop(spot.parentElement));
        if (shapeOn(pg, hover) < 3.0) out.push(`hover:${pg.className}`);
      }
      return { checked, out };
    }, { fn: COLOR_FNS });
    assert.ok(bm.checked >= 15, `Checked bandmap pills in ${mode.name}: ${bm.checked}`);
    assert.deepEqual(bm.out, [], `Bandmap path contrast failed in ${mode.name}`);
    await page.evaluate(() => set({ focusBand: "ALL" }));

    // Openings tags: text and shape contrast; Closed and the legend's Closed swatch are dashed.
    await openOpenings(page);
    await page.locator(".op-tag").first().waitFor();
    await page.locator(".op-legend .sw.p-closed").waitFor();
    await page.locator(".op-legend .sw.p-insufficient").waitFor();
    const opRes = await page.evaluate(({ fn, minText }) => {
      eval(fn);
      const out = [];
      let checked = 0;
      for (const cell of document.querySelectorAll(".op-table .cell:not(.zero)")) {
        const bg = parseColor(getComputedStyle(cell).backgroundColor);
        for (const tag of cell.querySelectorAll(".op-tag")) {
          checked++;
          const s = getComputedStyle(tag);
          const fill = blend(parseColor(s.backgroundColor), bg);
          const ink = blend(parseColor(s.color), fill);
          if (cr(ink, fill) < minText) out.push(`text:${tag.className}:${cr(ink, fill).toFixed(2)}`);
          if (shapeOn(tag, bg) < 3.0) out.push(`shape:${tag.className}`);
          if (tag.classList.contains("p-closed") && (s.borderTopStyle !== "dashed" || parseColor(s.backgroundColor)[3] !== 0)) out.push("tag-closed");
          if (!tag.classList.contains("p-closed")) for (const c of [s.backgroundColor, s.borderTopColor, s.color]) if (isRed(parseColor(c))) out.push(`red:${tag.className}`);
        }
      }
      const sw = c => getComputedStyle(document.querySelector(`.op-legend .sw.p-${c}`));
      if (sw("closed").borderTopStyle !== "dashed") out.push("swatch-closed-style");
      if (sw("insufficient").borderTopStyle !== "dotted") out.push("swatch-unrated-style");
      if (sw("closed").borderTopColor === sw("insufficient").borderTopColor) out.push("swatch-colour");
      return { checked, out };
    }, { fn: COLOR_FNS, minText: mode.minText });
    assert.equal(opRes.checked, 5, `Checked all 5 rated Openings tags in ${mode.name}`);
    assert.deepEqual(opRes.out, [], `Openings failed in ${mode.name}`);

    await page.getByRole("link", { name: "Spots", exact: true }).click();
    await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
  }
});

test("wide-gamut dark screens keep the same path ramp", async t => {
  const page = await pathFixture(t);
  await button(page, "Close filters").click();
  await setTheme(page, THEMES[1]);
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Emulation.setEmulatedMedia", { features: [{ name: "color-gamut", value: "p3" }] });
  const state = await page.evaluate(() => ({
    p3: matchMedia("(color-gamut: p3)").matches,
    accent: getComputedStyle(document.documentElement).getPropertyValue("--accent").trim(),
    high: getComputedStyle(document.documentElement).getPropertyValue("--path-high").trim(),
  }));
  // The P3 block still applies (its accent is oklch), but no longer touches the path ramp.
  assert.equal(state.p3, true);
  assert.match(state.accent, /^oklch\(/);
  assert.equal(state.high, "#ff7700");
  await page.locator(".stream .row").first().waitFor();
  assert.deepEqual(await page.evaluate(({ fn, check }) => { eval(fn); return eval(`(${check})`)(); }, { fn: COLOR_FNS, check: rampCheck.toString() }), []);
});

test("the rating check catches close levels, a duller or cooler Favorable and colours near fault red", () => {
  const run = (fills, reds) => { eval(COLOR_FNS); return eval(`(${ratingCheck.toString()})`)(fills, reds); };
  const light = ["#b4232d", "#b0243a"], dark = ["#b4232d", "#ff8593"];
  // Helpers against published values: a Sharma 2005 CIEDE2000 pair and sRGB red in Lab.
  eval(COLOR_FNS);
  assert.ok(Math.abs(de2000([50, 2.6772, -79.7751], [50, 0, -82.7485]) - 2.0425) < 5e-4);
  toLab(parseColor("#ff0000")).forEach((v, i) => assert.ok(Math.abs(v - [53.24, 80.09, 67.20][i]) < 0.05, `red Lab ${i}: ${v}`));
  // ADR-0439 values: Weak and Workable (light), Workable and Favorable (dark) too close.
  assert.deepEqual(run(["#eaeff5", "#f5dd8f", "#f2ac35", "#e2671a"], light), ["step:weak>workable:15.7"]);
  assert.deepEqual(run(["#1c2840", "#4a3f12", "#b5791c", "#ff9a52"], dark), ["step:workable>favorable:17.6"]);
  // Rejected draft: a rust Favorable near the B badge, duller than Workable, and a dark Favorable cooler than Workable.
  assert.deepEqual(run(["#eaeff5", "#ece17b", "#f99109", "#aa4409"], light), ["fuller:favorable", "red:favorable:15.1", "red:favorable:18.9"]);
  assert.deepEqual(run(["#1c2840", "#373310", "#a85d13", "#ffc17a"], dark), ["fuller:favorable", "warmer:favorable", "red:workable:23.0"]);
  assert.deepEqual(run(["#eaeff5", "nonsense", "#c2970a", "#e2671a"], light), ["unparsed"]);
  assert.deepEqual(run(["#eaeff5", "#f5daa3", "#c2970a", "#e2671a"], light), []);
});

test("path rating levels stay distinct, warmer and fuller, and clear of fault red in light and dark", async t => {
  const page = await pathFixture(t);
  await button(page, "Close filters").click();
  await openOpenings(page);
  for (const mode of THEMES.filter(m => m.contrast === "normal")) {
    await setTheme(page, mode);
    await page.locator(".op-table .op-tag.p-high").first().waitFor();
    const res = await page.evaluate(({ fn, check }) => {
      eval(fn);
      const fills = ["unlikely", "low", "medium", "high"].map(c => {
        const tag = document.querySelector(`.op-table .op-tag.p-${c}`);
        return tag && getComputedStyle(tag).backgroundColor;
      });
      const root = getComputedStyle(document.documentElement);
      const reds = ["--conf-red-fill", "--reject"].map(n => root.getPropertyValue(n).trim());
      return { found: fills.filter(Boolean).length, out: fills.every(Boolean) ? eval(`(${check})`)(fills, reds) : [] };
    }, { fn: COLOR_FNS, check: ratingCheck.toString() });
    assert.equal(res.found, 4, `Found all 4 rated Openings tags in ${mode.name}`);
    assert.deepEqual(res.out, [], `Rating levels failed in ${mode.name}`);
  }
});

// ADR-0443: rated fills follow VOACAP's reliability order (Poor pale blue, Weak blue, Workable green,
// Favorable orange) in every theme, and stay at least 15 CIEDE2000 from that theme's blue "C" badge,
// which the owner kept blue. Text and edge colours are covered by the contrast tests above.
const VOACAP_FILLS = {
  "light": ["#bdeeff", "#0099ff", "#22bb33", "#ff7700"],
  "dark": ["#2e6b7a", "#0099ff", "#22bb33", "#ff7700"],
  "hc-light": ["#bdeeff", "#33adff", "#22bb33", "#ff7700"],
  "hc-dark": ["#1e5050", "#33adff", "#22bb33", "#ff7700"],
};
const correctedCheck = (fills, corrected) => {
  const names = ["poor", "weak", "workable", "favorable"];
  const c = parseColor(corrected);
  if (!c) return ["unparsed"];
  return fills.flatMap((fill, i) => {
    const f = parseColor(fill);
    if (!f) return ["unparsed"];
    const d = de2000(toLab(f), toLab(c));
    return d >= 15 ? [] : [`corrected:${names[i]}:${d.toFixed(1)}`];
  });
};

test("the C-badge check catches a path fill near the corrected-call blue", () => {
  const run = (fills, corrected) => { eval(COLOR_FNS); return eval(`(${correctedCheck.toString()})`)(fills, corrected); };
  assert.deepEqual(run(["#bdeeff", "#185aaf", "#22bb33", "#ff7700"], "#185aaf"), ["corrected:weak:0.0"]);
  // The first high-contrast dark Poor drafted for ADR-0443, 14.5 from its theme's badge.
  assert.deepEqual(run(["#1f4f5e", "#33adff", "#22bb33", "#ff7700"], "#134b94"), ["corrected:poor:14.5"]);
  assert.deepEqual(run(VOACAP_FILLS["dark"], "#185aaf"), []);
  assert.deepEqual(run(VOACAP_FILLS["hc-dark"], "#134b94"), []);
  assert.deepEqual(run(["nonsense"], "#185aaf"), ["unparsed"]);
});

test("path colours follow the VOACAP order in every theme", async t => {
  const page = await pathFixture(t);
  await button(page, "Close filters").click();
  await openOpenings(page);
  for (const mode of THEMES) {
    await setTheme(page, mode);
    await page.locator(".op-table .op-tag.p-high").first().waitFor();
    const res = await page.evaluate(({ fn, check }) => {
      eval(fn);
      const fills = ["unlikely", "low", "medium", "high"].map(c => {
        const tag = document.querySelector(`.op-table .op-tag.p-${c}`);
        return tag && getComputedStyle(tag).backgroundColor;
      });
      const hex = c => "#" + parseColor(c).slice(0, 3).map(v => Math.round(v).toString(16).padStart(2, "0")).join("");
      const corrected = getComputedStyle(document.documentElement).getPropertyValue("--conf-corrected-fill").trim();
      return fills.every(Boolean)
        ? { fills: fills.map(hex), out: eval(`(${check})`)(fills, corrected) }
        : { fills, out: ["missing"] };
    }, { fn: COLOR_FNS, check: correctedCheck.toString() });
    assert.deepEqual(res.fills, VOACAP_FILLS[mode.name], `VOACAP fills in ${mode.name}`);
    assert.deepEqual(res.out, [], `C badge distance in ${mode.name}`);
  }
});

test("Windows high contrast keeps path level, Closed and ? readable", async t => {
  const page = await pathFixture(t);
  await button(page, "Close filters").click();
  await page.locator(".stream .row").first().waitFor();
  await page.emulateMedia({ forcedColors: "active", reducedMotion: "reduce" });
  // Probe: forced colours must replace an ordinary author background, or the checks below prove nothing.
  const probe = await page.evaluate(() => {
    const d = document.createElement("div");
    d.style.background = "rgb(1, 2, 3)";
    document.body.append(d);
    const c = getComputedStyle(d).backgroundColor;
    d.remove();
    return { active: matchMedia("(forced-colors: active)").matches, c };
  });
  assert.equal(probe.active, true);
  assert.notEqual(probe.c, "rgb(1, 2, 3)", "forced colours did not replace an author background");
  const res = await page.evaluate(() => {
    const out = [];
    for (const pg of document.querySelectorAll(".stream .pathg")) {
      const s = getComputedStyle(pg);
      const on = [...pg.querySelectorAll("i.on")].map(i => getComputedStyle(i).backgroundColor);
      const off = [...pg.querySelectorAll("i:not(.on)")].map(i => getComputedStyle(i).backgroundColor);
      if (on.some(c => off.includes(c))) out.push("on=off:" + pg.className);
      if (on.some(c => c === s.backgroundColor)) out.push("on=bg:" + pg.className);
      if (!pg.classList.contains("p-insufficient") && off.some(c => c === s.backgroundColor)) out.push("off=bg:" + pg.className);
      if (pg.classList.contains("p-closed") && s.borderTopStyle !== "dashed") out.push("closed-style");
    }
    return out;
  });
  assert.deepEqual(res, []);
  await feedReports(page, [["DL9QQ", "20m", "CW", 1000, false, [], { conf: "?", freq: 14090 }]]);
  const q = await page.locator(".stream .row[data-call='DL9QQ'] .conf-q").evaluate(el => {
    const s = getComputedStyle(el);
    return { style: s.borderTopStyle, width: s.borderTopWidth, colour: s.borderTopColor, bg: getComputedStyle(el.closest(".row")).backgroundColor };
  });
  assert.equal(q.style, "dashed");
  assert.notEqual(q.width, "0px");
  assert.notEqual(q.colour, q.bg);
});

test("? is a quiet dashed outline, B stays red and V, P, S and C keep their look", async t => {
  const confs = ["?", "B", "V", "P", "S", "C"];
  const page = await editor(t, { rules: [rule(1, "CONF=?,B")] });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await feedReports(page, confs.map((conf, i) => [`DL${i + 1}CF`, "20m", "CW", 1000 * (i + 1), false, [], { conf, freq: 14010 + 10 * i }]));
  await openRule(page, 1);
  for (const mode of THEMES) {
    await setTheme(page, mode);
    // Inside a selected filter chip "?" takes the chip's ink for text and border.
    const chip = await page.evaluate(({ fn, minText }) => {
      eval(fn);
      const q = document.querySelector(".chip.on .conf-q");
      if (!q) return ["no-selected-?-chip"];
      const out = [];
      const bg = parseColor(getComputedStyle(q.closest(".chip")).backgroundColor);
      const s = getComputedStyle(q);
      if (parseColor(s.backgroundColor)[3] !== 0) out.push("chip-?-fill");
      if (s.borderTopStyle !== "dashed") out.push("chip-?-style");
      if (cr(blend(parseColor(s.borderTopColor), bg), bg) < 3) out.push("chip-?-edge");
      if (cr(blend(parseColor(s.color), bg), bg) < minText) out.push("chip-?-text");
      return out;
    }, { fn: COLOR_FNS, minText: mode.minText });
    assert.deepEqual(chip, [], `Selected ? chip in ${mode.name}`);
  }
  await button(page, "Close filters").click();
  await page.evaluate(() => set({ selSpot: null, drawer: null }));
  for (const mode of THEMES) {
    await setTheme(page, mode);
    await page.locator(".stream .row .conf-q").waitFor();
    const res = await page.evaluate(({ fn, minText }) => {
      eval(fn);
      const out = [];
      const q = document.querySelector(".stream .row .conf-q"), qs = getComputedStyle(q);
      const bg = rowBackdrop(q.closest(".row"), q.getBoundingClientRect().left);
      if (parseColor(qs.backgroundColor)[3] !== 0) out.push("?-fill");
      if (qs.borderTopStyle !== "dashed") out.push("?-style");
      if (cr(blend(parseColor(qs.borderTopColor), bg), bg) < 3) out.push("?-edge");
      if (cr(blend(parseColor(qs.color), bg), bg) < minText) out.push("?-text");
      const b = getComputedStyle(document.querySelector(".stream .row .conf-b"));
      const bc = parseColor(b.backgroundColor);
      if (bc[3] !== 1 || !isRed(bc)) out.push("B-fill:" + b.backgroundColor);
      const style = el => { const s = getComputedStyle(el); return [s.backgroundColor, s.color, s.borderTopColor, s.borderTopStyle]; };
      const root = getComputedStyle(document.documentElement);
      const resolve = v => { const d = document.createElement("i"); d.style.color = v; document.body.append(d); const c = getComputedStyle(d).color; d.remove(); return c; };
      const badge = [resolve(root.getPropertyValue("--badge-bg")), resolve(root.getPropertyValue("--badge-ink")), resolve(root.getPropertyValue("--badge-line")), "solid"];
      for (const c of ["v", "p", "s"]) if (JSON.stringify(style(document.querySelector(".stream .row .conf-" + c))) !== JSON.stringify(badge)) out.push("changed:" + c);
      const corrected = resolve(root.getPropertyValue("--conf-corrected-fill"));
      if (JSON.stringify(style(document.querySelector(".stream .row .conf-c"))) !== JSON.stringify([corrected, "rgb(255, 255, 255)", corrected, "solid"])) out.push("changed:c");
      return out;
    }, { fn: COLOR_FNS, minText: mode.minText });
    assert.deepEqual(res, [], `Confidence chips in ${mode.name}`);
  }
  // Spot details shows the large "?" the same way.
  await page.evaluate(() => set({ selSpot: cluster.sample.find(s => s.conf === "?"), drawer: "spot" }));
  const big = page.locator(".spot-dr .conf.big.conf-q");
  await big.waitFor();
  assert.deepEqual(await big.evaluate(el => { const s = getComputedStyle(el); return [s.backgroundColor, s.borderTopStyle]; }), ["rgba(0, 0, 0, 0)", "dashed"]);
});

test("rows carry no band colour: no bar and one neutral hover in Spots, History and on phones", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=40m,6m")] });
  await button(page, "Close filters").click();
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.evaluate(() => set({ selSpot: null, drawer: null }));
  const own = await page.evaluate(() => S.snap.baseCall);
  await feedReports(page, [
    ["K1FORTY", "40m", "CW", 1000, false, [], { freq: 7010 }],
    ["K1SIX", "6m", "CW", 2000, false, [], { freq: 50090 }],
    ["K1WATCH", "40m", "CW", 3000, false, [], { freq: 7020 }],
    [own, "40m", "CW", 4000, false, [], { freq: 7030 }],
  ]);
  await page.evaluate(() => setPrefs({ watch: ["K1WATCH"] }));
  const check = async where => {
    for (const mode of THEMES) {
      await setTheme(page, mode);
      await page.waitForTimeout(50);
      const bars = await page.locator(`${where} .row`).evaluateAll(rows => rows.filter(r => r.isConnected).map(r => {
        const b = getComputedStyle(r, "::before");
        return b.content === "none" || b.content === "normal" || (b.width === "auto" && b.backgroundColor === "rgba(0, 0, 0, 0)") ? "" : `${r.dataset.call}:${b.content}:${b.backgroundColor}`;
      }));
      assert.deepEqual(bars.filter(Boolean), [], `Row bar painted in ${where} ${mode.name}`);
      const hoverOf = async call => {
        const row = page.locator(`${where} .row[data-call="${call}"]`).first();
        const rest = await row.evaluate(el => [getComputedStyle(el).backgroundColor, getComputedStyle(el).backgroundImage]);
        await row.hover();
        const hover = await row.evaluate(el => [getComputedStyle(el).backgroundColor, getComputedStyle(el).backgroundImage]);
        await page.mouse.move(0, 0);
        return { rest, hover };
      };
      const forty = await hoverOf("K1FORTY"), six = await hoverOf("K1SIX");
      assert.deepEqual(forty.hover, six.hover, `40m and 6m hover differ in ${where} ${mode.name}`);
      assert.equal(forty.hover[1], "none");
      for (const call of ["K1WATCH", own]) {
        const { rest, hover } = await hoverOf(call);
        assert.notDeepEqual(rest, hover, `${call} row shows no hover in ${where} ${mode.name}`);
      }
    }
  };
  await page.locator(".stream .row[data-call='K1SIX']").waitFor();
  assert.equal(await page.locator(".stream .row.own").count(), 1);
  assert.equal(await page.locator(".stream .row.watch").count(), 1);
  assert.equal(await page.locator(".stream .row").first().evaluate(el => el.style.getPropertyValue("--bc")), "");
  await check(".stream");

  // History renders the same rows.
  await page.evaluate(() => {
    cluster.history.pages = [{ rows: cluster.sample.slice() }];
    location.hash = "history"; showView("history");
    cluster.emit("history", cluster.history);
  });
  await page.locator(".row[data-call='K1SIX']").waitFor();
  await check("");
  await page.evaluate(() => showView("stream"));

  // Phone cards.
  await page.setViewportSize({ width: 375, height: 812 });
  await page.locator(".stream .row[data-call='K1SIX']").waitFor();
  await setTheme(page, THEMES[0]);
  const phone = await page.locator(".stream .row").evaluateAll(rows => rows.map(r => getComputedStyle(r, "::before").content));
  assert.ok(phone.every(c => c === "none" || c === "normal"), `Phone row bar: ${phone}`);
});

test("mode is plain text in the normal text colour in rows, phone cards and spot details", async t => {
  const modes = ["CW", "FT8", "RTTY", "USB", "PSK", "UNKNOWN"];
  const page = await editor(t, { rules: [rule(1, "BAND=20m")] });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await button(page, "Close filters").click();
  await page.mouse.move(0, 0);
  await page.evaluate(() => set({ selSpot: null, drawer: null }));
  await feedReports(page, modes.map((mode, i) => [`DL${i + 1}MD`, "20m", mode, 1000 * (i + 1), false, [], { freq: 14010 + 10 * i }]));
  const check = (selector, minText) => page.evaluate(({ fn, selector, minText }) => {
    eval(fn);
    const out = [];
    const els = [...document.querySelectorAll(selector)];
    const ink = getComputedStyle(document.documentElement).getPropertyValue("--badge-ink");
    const resolve = v => { const d = document.createElement("i"); d.style.color = v; document.body.append(d); const c = getComputedStyle(d).color; d.remove(); return c; };
    const text = resolve(ink), soft = resolve(getComputedStyle(document.documentElement).getPropertyValue("--soft"));
    for (const el of els) {
      const s = getComputedStyle(el);
      if (parseColor(s.backgroundColor)[3] !== 0) out.push(`fill:${el.className}`);
      if (s.borderTopWidth !== "0px" || s.borderLeftWidth !== "0px") out.push(`border:${el.className}`);
      if (["Top", "Right", "Bottom", "Left"].some(k => s["padding" + k] !== "0px")) out.push(`padding:${el.className}`);
      if (s.borderTopLeftRadius !== "0px") out.push(`radius:${el.className}`);
      const unknown = el.classList.contains("m-unk");
      if (s.color !== (unknown ? soft : text)) out.push(`colour:${el.className}:${s.color}`);
      if (unknown && el.textContent !== "—") out.push("unknown-text:" + el.textContent);
      let bgEl = el.parentElement;
      while (bgEl && parseColor(getComputedStyle(bgEl).backgroundColor)[3] < 1 && !bgEl.classList.contains("row")) bgEl = bgEl.parentElement;
      const bg = bgEl.classList.contains("row") ? rowBackdrop(bgEl, el.getBoundingClientRect().left) : parseColor(getComputedStyle(bgEl).backgroundColor);
      const ratio = cr(blend(parseColor(s.color), bg), bg);
      if (ratio < minText) out.push(`contrast:${el.className}:${ratio.toFixed(2)}:${s.color} on ${bg.map(Math.round)} (${bgEl.className})`);
    }
    return { count: els.length, out };
  }, { fn: COLOR_FNS, selector, minText });
  for (const viewport of [{ width: 1400, height: 1000 }, { width: 375, height: 812 }]) {
    await page.setViewportSize(viewport);
    await page.locator(".stream .row .mode").first().waitFor();
    for (const mode of THEMES) {
      await setTheme(page, mode);
      const res = await check(".stream .row .mode", mode.minText);
      assert.equal(res.count, 6, `Mode labels at ${viewport.width}px in ${mode.name}`);
      assert.deepEqual(res.out, [], `Mode at ${viewport.width}px in ${mode.name}`);
    }
  }
  await page.setViewportSize({ width: 1400, height: 1000 });
  for (const call of ["DL1MD", "DL6MD"]) {
    await page.evaluate(call => set({ selSpot: cluster.sample.find(s => s.dxCall === call), drawer: "spot" }), call);
    await page.locator(".spot-dr .mode").waitFor();
    for (const mode of THEMES) {
      await setTheme(page, mode);
      const res = await check(".spot-dr .mode", mode.minText);
      assert.equal(res.count, 1);
      assert.deepEqual(res.out, [], `Spot details mode for ${call} in ${mode.name}`);
    }
  }
});

test("the summary displays one Show and one Hide with a count of remaining rules", async t => {
  const page = await editor(t, { rules: [rule(0, "BAND=20m"), rule(1, "BAND=40m"), second] });
  const summary = page.locator(".summary");
  assert.deepEqual(await summary.locator(".summary-rule b").allTextContents(), ["Show", "Hide"]);
  assert.match(await summary.locator(".summary-rule").first().textContent(), /20m/);
  assert.match(await summary.locator(".summary-rule").last().textContent(), /FT4/);
  assert.equal(await summary.locator(".summary-more").textContent(), "+1");
  await button(page, "Close filters").click();
  await page.setViewportSize({ width: 320, height: 568 });
  await summary.click();
  await page.getByRole("dialog", { name: "Filters", exact: true }).waitFor();
});

const filterSummarySetting = page => page.getByRole("radiogroup", { name: "Show filter summary", exact: true });

for (const width of [1400, 320]) {
  test(`the filter summary setting reclaims space and survives reload at ${width}px`, async t => {
    const page = await editor(t);
    await button(page, "Close filters").click();
    await page.setViewportSize({ width, height: 800 });
    const summary = page.locator(".summary");
    const statusLine = page.locator(".status-line");
    const subbar = page.locator(".subbar");
    const setting = filterSummarySetting(page);
    const on = setting.getByRole("radio", { name: "On", exact: true });
    const off = setting.getByRole("radio", { name: "Off", exact: true });
    await summary.waitFor();
    const expandedHeight = (await subbar.boundingBox()).height;

    await button(page, "Settings").click();
    assert.equal(await on.getAttribute("aria-checked"), "true");
    assert.deepEqual(await setting.evaluate(el => {
      const field = el.closest(".field");
      const group = field.closest(".sgroup");
      return [group.querySelector("h3").firstChild.textContent.trim(),
        field.previousElementSibling.querySelector(".flabel").textContent,
        group.nextElementSibling.querySelector("h3").textContent];
    }), ["Readability", "Row density", "Your station"]);
    await off.click();
    await button(page, "Close settings").click();
    await statusLine.waitFor({ state: "detached" });
    assert((await subbar.boundingBox()).height < expandedHeight);
    await bandTile(page, "20m").click();
    await bandTile(page, "20m").and(page.locator('[aria-selected="true"]')).waitFor();
    await page.keyboard.press("F");
    await page.getByRole("dialog", { name: "Filters", exact: true }).waitFor();
    assert.deepEqual(await page.evaluate(() => peer.patches), []);

    await page.reload();
    await button(page.getByRole("dialog", { name: "Connect to GoCluster" }), "Close").click();
    await statusLine.waitFor({ state: "detached" });
    await button(page, "Settings").click();
    assert.equal(await off.getAttribute("aria-checked"), "true");
    await on.click();
    await button(page, "Close settings").click();
    await summary.waitFor();
  });
}

test("hiding the filter summary preserves draft notices and the continent clear button", async t => {
  const page = await editor(t);
  await feedReports(page, [["DL1AA", "20m", "CW", 1000, false, [230, "Fed. Rep. of Germany", "EU"]]]);
  await button(page, "Close filters").click();
  await button(page, "Settings").click();
  await filterSummarySetting(page).getByRole("radio", { name: "Off", exact: true }).click();
  await button(page, "Close settings").click();
  const statusLine = page.locator(".status-line");
  await statusLine.waitFor({ state: "detached" });

  await openOpenings(page);
  await openingsCell(page, "20m to Europe: 1 station. 1 not rated").click();
  const continent = button(statusLine, "DX in Europe");
  await continent.click();
  await statusLine.waitFor({ state: "detached" });

  await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
  await editRule(page, 1, "BAND=40m AND MODE=CW");
  await statusLine.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  const rejected = page.locator(".stream .row.hidden").getByText("DL1AA", { exact: true });
  await rejected.waitFor();
  assert.equal(await statusLine.locator(".summary").count(), 0);
  await apply(page);
  await statusLine.waitFor({ state: "detached" });
  await rejected.waitFor({ state: "detached" });
  await page.locator(".stream .row").getByText("DL1AA", { exact: true }).waitFor();
});

for (const width of [1440, 320]) {
  test(`Replay automatically dims draft rejections and restores the list on Discard at ${width}px`, async t => {
    const page = await browser.newPage({ viewport: { width, height: 900 } });
    t.after(() => page.close());
    page.setDefaultTimeout(7000);
    await page.goto(site);
    await page.evaluate(records => {
      cluster.startReplay(records.map(record => JSON.stringify(record)).join("\n"), "Local fixture");
      showView("stream", { connectOpen: false });
    }, capture);
    await page.locator(".stream .row").getByText("VE3XYZ", { exact: true }).waitFor();
    assert.equal(await button(page, "Hidden").count(), 0);
    await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
    await page.getByRole("dialog", { name: "Filters", exact: true }).waitFor();
    assert.equal(await page.getByRole("button", { name: /Show hidden spots/ }).count(), 0);
    await button(page, "Start from a recipe").click();
    await page.getByRole("button", { name: /CW on the contest bands/ }).click();
    await button(page, "Close filters").click();
    await page.getByText("Previewing replay rules", { exact: true }).waitFor();
    const rejected = page.locator(".stream .row.hidden").getByText("VE3XYZ", { exact: true });
    await rejected.waitFor();
    await page.getByRole("button", { name: /^Filters(?: \(|$)/ }).click();
    assert.equal(await button(page, "Apply").isDisabled(), true);
    await button(page, "Discard").click();
    await button(page, "Close filters").click();
    await rejected.waitFor({ state: "detached" });
    await page.locator(".stream .row").getByText("VE3XYZ", { exact: true }).waitFor();
  });
}

test("review, PATCH and reload preserve unrelated rule and beacon changes", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await revise(page, { rules: [cw, second], include_beacons: true });
  await keep(page);
  await page.getByRole("button", { name: /1 unapplied change/ }).click();
  await page.getByRole("radio", { name: "What the console sends" }).click();
  const review = await page.locator(".sends").evaluate(el => jsyaml.load(el.textContent.split("\n").slice(1).join("\n")));
  const expected = { rules: [rtty, second] };
  assert.deepEqual(review.configuration.filters, expected);
  const { patches, filters, loaded } = await apply(page);
  assert.equal(patches.length, 1);
  assert.equal(patches[0].if_revision, "2");
  assert.deepEqual(patches[0].configuration.filters, expected);
  assert.deepEqual(filters, { rules: [rtty, second], include_beacons: true });
  assert.deepEqual(loaded, [rtty, second]);
});

for (const [situation, remote] of [["changed", [ft8]], ["deleted", []]]) {
  test("a node-" + situation + " rule requires re-entry at its original slot", async t => {
    const page = await editor(t);
    await editRule(page, 1, rtty.expr);
    await revise(page, { rules: remote });
    await keep(page);
    await page.getByLabel("Re-enter rule 1", { exact: true }).waitFor();
    assert.equal(await button(page, "Apply").isDisabled(), true);
    assert.equal(await page.evaluate(() => peer.patches.length), 0);
    await resolveRule(page, 1, rtty.expr);
    assert.deepEqual((await apply(page)).loaded, [rtty]);
  });
}

test("a conflicting beacon choice distinguishes default from explicit on and sends only the switch", async t => {
  const page = await editor(t, { rules: [cw], include_beacons: "DEFAULT" });
  await page.getByRole("tab", { name: "Switches" }).click();
  await page.getByRole("switch", { name: "Beacon spots" }).click();
  await revise(page, { rules: [cw, second], include_beacons: true });
  await keep(page);
  const select = page.getByLabel("Re-enter beacon switch", { exact: true });
  await select.waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await select.selectOption("DEFAULT");
  const { patches, filters, loaded } = await apply(page);
  assert.deepEqual(patches[0].configuration.filters, { include_beacons: "DEFAULT" });
  assert.equal(filters.include_beacons, "DEFAULT");
  assert.deepEqual(loaded, [cw, second]);
});

test("an expression mismatch keeps the draft despite matching rule number and action", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await page.evaluate(rule => { peer.afterPatch = { rules: [rule] }; }, ft8);
  await button(page, "Apply").click();
  await page.waitForFunction(() => peer.patches.length === 1 && !cluster.writing);
  assert.deepEqual(await page.evaluate(() => S.snap.rules), [ft8]);
  assert.equal(await page.evaluate(() => !!S.draft), true);
  await keep(page);
  await resolveRule(page, 1, rtty.expr);
  await page.evaluate(() => { delete peer.afterPatch; });
  assert.deepEqual((await apply(page)).loaded, [rtty]);
});

test("switch readback distinguishes explicit on from an equivalent node default", async t => {
  const page = await editor(t, { rules: [cw], include_beacons: false });
  await page.getByRole("tab", { name: "Switches" }).click();
  await page.getByRole("switch", { name: "Beacon spots" }).click();
  await page.evaluate(() => { peer.afterPatch = { include_beacons: "DEFAULT" }; });
  await button(page, "Apply").click();
  await page.waitForFunction(() => peer.patches.length === 1 && !cluster.writing);
  await keep(page);
  const select = page.getByLabel("Re-enter beacon switch", { exact: true });
  await select.waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await page.evaluate(() => { delete peer.afterPatch; });
  await select.selectOption("on");
  assert.equal((await apply(page)).filters.include_beacons, true);
});

test("successful write followed by a failed readback is preserved and never resent on reload", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await page.evaluate(() => { peer.failGet = true; });
  await button(page, "Apply").click();
  const reload = button(page, "Reload profile");
  await reload.waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  assert.deepEqual(await page.evaluate(() => peer.filters.rules), [rtty]);
  await page.evaluate(() => { peer.failGet = false; });
  await reload.click();
  await keep(page);
  await button(page, "Close draft").waitFor();
  assert.equal(await page.evaluate(() => peer.patches.length), 1);
});

test("a missing switch on readback cannot confirm a submitted node default", async t => {
  const page = await editor(t);
  await page.getByRole("tab", { name: "Switches" }).click();
  await button(page, "Use node default").click();
  await page.evaluate(() => { peer.omitField = "include_beacons"; });
  await button(page, "Apply").click();
  const reload = button(page, "Reload profile");
  await reload.waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  assert.deepEqual(await page.evaluate(() => peer.patches[0].configuration.filters), { include_beacons: "DEFAULT" });
  await page.evaluate(() => { delete peer.omitField; });
  await reload.click();
  await keep(page);
  await button(page, "Close draft").waitFor();
  assert.equal(await page.evaluate(() => peer.patches.length), 1);
});

test("revision rejection and failed GET retain edits and require a successful reload", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await revise(page, { rules: [cw, second] }, false);
  await page.evaluate(() => { peer.failGet = true; });
  await button(page, "Apply").click();
  const reload = button(page, "Reload profile");
  await reload.waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await page.evaluate(() => { peer.failGet = false; });
  await reload.click();
  await keep(page);
  const { patches, loaded } = await apply(page);
  assert.deepEqual(patches.map(p => p.if_revision), ["1", "2"]);
  assert.deepEqual(loaded, [rtty, second]);
});

test("a further edit during readback survives completion of the first Apply", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await page.evaluate(() => { peer.pauseGet = true; });
  await button(page, "Apply").click();
  await page.waitForFunction(() => !!peer.finishGet);
  await page.getByLabel("Expression", { exact: true }).fill(ft8.expr);
  await page.evaluate(() => { peer.pauseGet = false; peer.finishGet(); });
  await page.waitForFunction(() => !cluster.writing);
  assert.equal(await page.getByLabel("Expression", { exact: true }).inputValue(), ft8.expr);
  assert.equal(await page.evaluate(() => peer.patches.length), 1);
  assert.deepEqual((await apply(page)).loaded, [ft8]);
});

test("reverting a submitted edit survives delayed readback failure and reload", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await page.evaluate(() => { peer.pauseGet = peer.failGet = true; });
  await button(page, "Apply").click();
  await page.waitForFunction(() => !!peer.finishGet);
  await page.getByLabel("Expression", { exact: true }).fill(cw.expr);
  await page.evaluate(() => { peer.pauseGet = peer.failGet = false; peer.finishGet(); });
  await button(page, "Reload profile").click();
  await keep(page);
  // Either a recovered edit or an explicit re-entry can preserve the reversal.
  // Losing it leaves an idle draft with no way to apply the intended CW rule.
  if (await page.getByLabel("Re-enter rule 1", { exact: true }).isVisible()) {
    await resolveRule(page, 1, cw.expr);
  }
  assert.deepEqual(await page.evaluate(() => peer.filters.rules), [rtty]);
  assert.equal(await page.evaluate(() => peer.patches.length), 1);
  const { patches, loaded } = await apply(page);
  assert.deepEqual(patches.map(p => p.configuration.filters.rules), [[rtty], [cw]]);
  assert.deepEqual(loaded, [cw]);
});

test("a delete racing with an edit must be re-entered after a second revision", async t => {
  const page = await editor(t);
  const row = card(page, 1);
  await row.getByRole("button", { name: "Rule actions" }).click();
  await row.getByRole("menuitem", { name: "Delete rule" }).click();
  await revise(page, { rules: [ft8] });
  await keep(page);
  await revise(page, { rules: [rtty, second] });
  await keep(page);
  await button(page, "Delete rule 1").waitFor();
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await button(page, "Delete rule 1").click();
  const { patches, loaded } = await apply(page);
  assert.deepEqual(loaded, [second]);
  assert.deepEqual(patches.map(p => p.if_revision), ["3"]);
});

test("simultaneous additions at the same slot conflict; convergent edits survive", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await button(page, "Add a Show rule").click();
  await editRule(page, 0, "MODE=CW");
  await revise(page, { rules: [rule(0, "MODE=FT4"), rtty, second] });
  await keep(page);
  await page.getByLabel("Re-enter rule 0", { exact: true }).waitFor();
  assert.equal(await page.getByLabel("Re-enter rule 1", { exact: true }).count(), 0);
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await resolveRule(page, 0, "MODE=CW");
  assert.deepEqual((await apply(page)).loaded, [rule(0, "MODE=CW"), rtty, second]);
});

test("logger notices refresh all four delivery switches in one read", async t => {
  const page = await editor(t, { rules: [cw], include_beacons: false, allow_wwv: false, allow_wcy: false, allow_announce: false });
  await page.getByRole("tab", { name: "Switches" }).click();
  const switches = ["beacon", "wwv", "wcy", "announce"];
  const values = async () => Promise.all(switches.map(name => page.locator("#sw-" + name).getAttribute("aria-checked")));
  assert.deepEqual(await values(), Array(4).fill("false"));
  await page.evaluate(() => {
    Object.assign(peer.filters, { include_beacons: "DEFAULT", allow_wwv: true, allow_wcy: true, allow_announce: true });
    peer.revision++;
    for (let i = 0; i < 5; i++) cluster.session.feed('["notice","config-changed","Logger changed filters.","2"]\n');
  });
  await Promise.all(switches.map(name => page.locator(`#sw-${name}[aria-checked="true"]`).waitFor()));
  assert.equal(await page.evaluate(() => S.snap.revision), "2");
  await page.locator(".sw-row").filter({ has: page.locator("#sw-beacon") }).getByText("Node default (on)", { exact: true }).waitFor();
  assert.equal(await page.evaluate(() => peer.reads), 2);
  await feedReports(page, [["4U1UN", "20m", "CW", 1000, true]]);
  await page.getByRole("tab", { name: "Rules", exact: true }).click();
  await editRule(page, 1, "BAND=20m AND MODE=CW");
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await page.locator(".stream .row:not(.hidden)").getByText("4U1UN", { exact: true }).waitFor();
});

test("a notice during a pending read gets a follow-up and preserves the draft", async t => {
  const page = await editor(t);
  await editRule(page, 1, rtty.expr);
  await page.evaluate(() => {
    peer.pauseGet = true;
    cluster.session.feed('["notice","config-changed","Live profile changed.","1"]\n');
  });
  await page.waitForFunction(() => !!peer.finishGet);
  await page.evaluate(rules => {
    peer.filters.rules = rules;
    peer.revision++;
    peer.pauseGet = false;
    cluster.session.feed('["notice","config-changed","Live profile changed.","2"]\n');
  }, [cw, second]);
  await page.waitForTimeout(850);
  assert.equal(await page.evaluate(() => peer.reads), 2);
  await page.evaluate(() => peer.finishGet());
  await button(page, "Keep my edits").waitFor();
  assert.equal(await page.evaluate(() => peer.reads), 3);
  assert.equal(await button(page, "Apply").isDisabled(), true);
  await keep(page);
  assert.deepEqual((await apply(page)).loaded, [rtty, second]);
});

test("a busy automatic read retries and applies the latest settings snapshot", async t => {
  const page = await editor(t);
  await page.evaluate(() => {
    peer.filters.allow_wcy = false;
    peer.revision++;
    peer.busyReads = 1;
    cluster.session.feed('["notice","config-changed","Live profile changed.","2"]\n');
  });
  await page.waitForFunction(() => S.snap.revision === "2" && !S.snap.conn.cfgError);
  assert.equal(await page.evaluate(() => S.snap.switches.wcy), false);
  assert.equal(await page.evaluate(() => peer.reads), 3);
});

test("a retiring session's completed read cannot update a new session's profile", async t => {
  const page = await editor(t);
  const result = await page.evaluate(async () => {
    peer.pauseGet = true;
    const stale = cluster.refreshConfig().catch(error => error.code);
    peer.finishGet(); // The old reply is ready but its continuation has not run.
    cluster.closeSocket();
    const fresh = { schema_version: 7, revision: "new", configuration: { filters: { go: {
      rules: [], include_beacons: true, allow_wwv: true, allow_wcy: true, allow_announce: true, allow_self: true, allow_toxic: true,
    } } } };
    cluster.session = { closed: false, getYaml: async () => ({ doc: fresh, text: "" }) };
    await cluster.refreshConfig();
    return { old: await stale, latest: S.snap.revision, error: S.snap.conn.cfgError };
  });
  assert.deepEqual(result, { old: "disconnected", latest: "new", error: "" });
});

test("the header shows the build response from the current live session", async t => {
  const page = await browser.newPage({ viewport: { width: 1200, height: 900 } });
  t.after(() => page.close());
  await page.goto(site);
  assert.equal(await page.locator(".bname").textContent(), "GoCluster by N2WQ");
  assert.equal(await page.locator(".bsub").count(), 0);
  await page.evaluate(() => {
    window.buildCommands = [];
    window.connectForVersion = () => {
      const session = cluster.session = new GCP.Session({
        send(text) { buildCommands.push(text); },
        emit(event, data) { cluster.onSession(session, event, data); },
      });
      cluster.mode = "live";
      cluster.deploy.startupHistory = 0;
      session.mode = "json";
      session.setState("live");
      return session;
    };
    window.firstVersionSession = connectForVersion();
    firstVersionSession.feed('["text","Build version: vdev-previous"]\n');
  });
  await page.locator(".bsub").waitFor({ state: "visible" });
  assert.equal(await page.locator(".bsub").textContent(), "vdev-previous");
  await page.evaluate(() => {
    cluster.closeSocket();
    window.currentVersionSession = connectForVersion();
    cluster.onSession(firstVersionSession, "build-version", "obsolete");
  });
  await page.locator(".bsub").waitFor({ state: "detached" });
  await page.evaluate(() => currentVersionSession.feed('["text","Build version: 261124"]\n'));
  await page.locator(".bsub").waitFor({ state: "visible" });
  assert.equal(await page.locator(".bsub").textContent(), "v261124");
  assert.equal(await page.evaluate(() => buildCommands.filter(command => command === "SHOW BUILD").length), 2);
});

test("the blue header icon follows logger presence in either login order and on reconnect", async t => {
  const page = await browser.newPage({ viewport: { width: 1200, height: 900 } });
  t.after(() => page.close());
  await page.goto(site);
  await page.evaluate(() => {
    window.startPresenceSession = loggerAlreadyConnected => {
      cluster.closeSocket();
      const session = cluster.session = new GCP.Session({
        send() {},
        emit(event, data) { cluster.onSession(session, event, data); },
      });
      cluster.mode = "live";
      cluster.deploy.startupHistory = 0;
      session.start("TEST-1");
      session.feed("login: ");
      session.feed("TEST-1 de G0CLTR 18:12Z>\r\n");
      if (loggerAlreadyConnected) session.feed("Logger connected.\r\n");
      session.feed('JSON ON 1\r\n["hello",1,{"node":"G0CLTR","login":"TEST-1"}]\n["schema","s",1,[]]\n["schema","station",1,[]]\n["text","Build version: 261124"]\n');
      return session;
    };
    window.firstPresenceSession = startPresenceSession(false);
  });
  const globe = page.getByRole("img", { name: "Browser only", exact: true });
  const arrows = page.getByRole("img", { name: "Browser and Telnet share this profile", exact: true });
  await globe.waitFor({ state: "visible" });
  assert.equal(await globe.getAttribute("title"), "Browser only");
  assert.equal(await globe.evaluate(el => getComputedStyle(el.querySelector("path")).stroke), "rgb(92, 176, 255)");
  const globePath = await globe.locator("path").getAttribute("d");

  assert.equal(await page.evaluate(() => {
    firstPresenceSession.feed('["text","Logger connected."]\n["notice","config-changed","Logger connected.","2"]\n');
    return cluster.snapshot().conn.loggerConnected;
  }), false);
  await page.evaluate(() => firstPresenceSession.feed('["notice","presence-changed","Logger connected.","2"]\n'));
  await arrows.waitFor({ state: "visible" });
  assert.equal(await arrows.getAttribute("title"), "Browser and Telnet share this profile");
  assert.equal(await arrows.evaluate(el => getComputedStyle(el.querySelector("path")).stroke), "rgb(92, 176, 255)");
  assert.notEqual(await arrows.locator("path").getAttribute("d"), globePath);

  await page.evaluate(() => firstPresenceSession.feed('["notice","presence-changed","Logger disconnected.","3"]\n'));
  await globe.waitFor({ state: "visible" });
  await page.evaluate(() => firstPresenceSession.feed('["notice","presence-changed","Logger connected.","4"]\n'));
  await arrows.waitFor({ state: "visible" });

  await page.evaluate(() => {
    startPresenceSession(false);
    cluster.onSession(firstPresenceSession, "notice", { code: "presence-changed", text: "Logger connected." });
  });
  await globe.waitFor({ state: "visible" });
  await page.evaluate(() => startPresenceSession(true));
  await arrows.waitFor({ state: "visible" });
  assert.equal(await page.locator(".bsub-version").textContent(), "v261124");
  assert.equal(await page.locator(".bsub-ip").count(), 0);
});

test("the current connection's IPv4 follows the version and a retired reply is ignored", async t => {
  const page = await browser.newPage({ viewport: { width: 1200, height: 900 } });
  t.after(() => page.close());
  await page.route("http://console.test/**", route => {
    const { pathname } = new URL(route.request().url());
    return route.fulfill({ path: path.join(__dirname, "../site", pathname === "/" ? "index.html" : pathname.slice(1)) });
  });
  await page.goto("http://console.test/");
  await page.evaluate(() => {
    window.visitorCalls = [];
    window.fetch = (path, opts) => new Promise(resolve => visitorCalls.push({ path, opts, resolve }));
    window.connectToNode = version => {
      cluster.closeSocket();
      const session = cluster.session = new GCP.Session({
        send() {},
        emit(event, data) { cluster.onSession(session, event, data); },
      });
      cluster.mode = "live";
      cluster.deploy.startupHistory = 0;
      session.mode = "json";
      session.setState("live");
      session.feed(JSON.stringify(["text", "Build version: " + version]) + "\n");
    };
    window.finishVisitor = (index, ipv4, ok = true) => visitorCalls[index].resolve({ ok, json: async () => ({ ipv4 }) });
    connectToNode("261124");
    cluster.onLive();
    finishVisitor(0, "192.0.2.17");
  });
  const subtitle = page.locator(".bsub");
  const version = subtitle.locator(".bsub-version");
  const address = subtitle.locator(".bsub-ip");
  await address.filter({ hasText: "192.0.2.17" }).waitFor({ state: "visible" });
  assert.equal(await version.textContent(), "v261124");
  assert.deepEqual(await subtitle.locator(":scope > span").evaluateAll(els => els.map(el => el.className)), ["bsub-version", "bsub-presence", "bsub-ip"]);
  assert.deepEqual(await page.evaluate(() => visitorCalls.map(({ path, opts }) => [path, opts.cache])), [["/visitor-ip", "no-store"]]);

  await page.evaluate(() => {
    connectToNode("261125");
    connectToNode("261126");
    finishVisitor(2, "198.51.100.24");
    finishVisitor(1, "203.0.113.33");
  });
  await address.filter({ hasText: "198.51.100.24" }).waitFor({ state: "visible" });
  assert.equal(await version.textContent(), "v261126");
  assert.equal(await page.evaluate(() => visitorCalls[1].opts.signal.aborted), true);

  await page.evaluate(() => { connectToNode("261127"); finishVisitor(3, null); });
  await version.filter({ hasText: "v261127" }).waitFor();
  assert.equal(await address.count(), 0);

  await page.evaluate(() => { connectToNode("261128"); finishVisitor(4, "192.0.2.19", false); });
  await version.filter({ hasText: "v261128" }).waitFor();
  assert.equal(await address.count(), 0);
});

// ---------------------------------------------------------------- live arrival rate
// Expected readings are computed here from the batches the test fed, by the
// documented formula: a 60-second half-life sum of arrivals divided by the
// weight observed since the epoch start (floored at 10 s).
const RATE_L = Math.LN2 / 60_000;
function expectedRate(batches, t0, T) {
  let sum = 0;
  for (const b of batches) if (b.t >= t0 && b.t <= T) sum += b.c * Math.exp(-RATE_L * (T - b.t));
  return 60_000 * RATE_L * sum / (1 - Math.exp(-RATE_L * Math.max(T - t0, 10_000)));
}
function assertRate(read, batches, t0, label) {
  const want = expectedRate(batches, t0, read.now);
  assert.ok(Math.abs(read.r - want) <= 1, `${label}: read ${read.r}/m, expected ${want.toFixed(2)}/m`);
  return want;
}

// A live session reached through setPhase, so liveSince is the clock time of
// going live; the clock is paused and advanced explicitly.
async function liveRatePage(t) {
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.clock.install({ time: new Date("2026-11-27T12:00:00Z") });
  await page.goto(site);
  await pauseClock(page);
  await page.evaluate(records => {
    const session = cluster.session = new GCP.Session({
      send() {},
      emit(event, data) { cluster.onSession(session, event, data); },
      parseYaml: JSON.parse,
    });
    session.state = cluster.mode = "live";
    session.mode = "json";
    cluster.loginCall = "TEST-1";
    records.filter(r => r[0] === "schema").forEach(r => session.feed(JSON.stringify(r) + "\n"));
    window.feedAges = ages => {
      const sample = records.find(r => r[0] === "s");
      for (const [index, age] of ages.entries()) {
        const record = [...sample];
        record[1] = index + 1;
        record[2] = String(BigInt(Date.now() - age) * 1_000_000n);
        session.feed(JSON.stringify(record) + "\n");
      }
      cluster.flushSpots();
      return performance.now();
    };
    // Remote timestamps range from an hour in the future to five minutes old;
    // only the browser's arrival time counts.
    window.feedCount = n => feedAges(Array.from({ length: n }, (_, i) => [-3_600_000, 300_000, 1_000][i % 3]));
    set({ connectOpen: false });
  }, capture);
  const goLive = () => page.evaluate(() => { cluster.setPhase("live"); return cluster.liveSince; });
  const batches = [];
  const feed = async n => { batches.push({ t: await page.evaluate(n => feedCount(n), n), c: n }); };
  // Steady 25 spots/s in 1-second batches: advance one second, then feed.
  const steady = async seconds => { for (let i = 0; i < seconds; i++) { await page.clock.fastForward(1000); await feed(25); } };
  const read = () => page.evaluate(() => ({ r: spotsPerMinute(), now: performance.now() }));
  return { page, goLive, batches, feed, steady, read };
}

test("live rate starts fresh at going live, reads about right within seconds and keeps O(1) state", async t => {
  const { page, goLive, batches, steady, read } = await liveRatePage(t);
  const allTile = page.locator(".bandstrip .bt.all");
  const rateText = () => allTile.locator(".bt-rate").textContent();
  assert.equal(await page.evaluate(() => S.rate), null);
  assert.equal(await page.evaluate(() => spotsPerMinute()), 0);

  const t0 = await goLive();
  await steady(2);
  const early = await read();
  assert.equal(early.now - t0, 2000);
  // The 10-second floor keeps the first seconds below the true 1500/m instead of spiking.
  assert.ok(assertRate(early, batches, t0, "2 s") < 1500);

  await steady(8);
  await page.clock.fastForward(500);
  const at10 = await read();
  assertRate(at10, batches, t0, "10.5 s");
  // Without the start-up correction the reading would be about 165.
  assert.ok(at10.r > 1300, `10.5 s reads ${at10.r}`);
  await page.clock.fastForward(500);
  await steady(20);
  await page.clock.fastForward(500);
  assertRate(await read(), batches, t0, "30.5 s");
  await page.clock.fastForward(500);
  await steady(30);
  await page.clock.fastForward(500);
  assertRate(await read(), batches, t0, "60.5 s");
  await page.clock.fastForward(500);
  await steady(15);

  // State stays O(1) after 75 s of sustained feed.
  assert.deepEqual(await page.evaluate(() => Object.keys(S.rate).sort()), ["epoch", "held", "t", "t0", "v"]);
  assert.equal(await page.evaluate(() => S.rate.t0), t0);

  // Newly arriving spots never trigger a .row.fresh flash (TSR-0148).
  await page.clock.runFor(1000);
  assert.equal(await page.locator(".tbody .row.fresh").count(), 0);
  assert.deepEqual(
    await page.locator(".tbody .row").evaluateAll(rows => [...new Set(rows.map(r => getComputedStyle(r).animationName))]),
    ["none"],
  );
  // Four-digit contest rates fit the All tile.
  assert.match(await rateText(), /^1\d{3}\/m$/);
  assert.equal(await allTile.evaluate(el => el.scrollWidth <= el.clientWidth + 1), true);

  // Reset clears the rate.
  await page.evaluate(() => { cluster.resetData(); cluster.changed(); });
  await page.clock.runFor(1000);
  assert.equal(await rateText(), "0/m");
});

test("live rate has a one-minute half-life and smooths a burst instead of dropping it a minute later", async t => {
  const { page, goLive, batches, feed, steady, read } = await liveRatePage(t);
  const t0 = await goLive();
  await steady(240);
  await feed(100);
  const burst = batches[batches.length - 1].t;
  await steady(59);
  const before = await read();
  assert.equal(before.now - burst, 59_000);
  assertRate(before, batches, t0, "burst +59 s");
  await steady(2);
  const after = await read();
  assertRate(after, batches, t0, "burst +61 s");
  // A 60-second window drops the burst as a ~6% step here.
  assert.ok(Math.abs(after.r - before.r) / before.r < 0.01, `burst +59 s ${before.r}/m, +61 s ${after.r}/m`);

  await steady(600 - 240 - 61);
  const stop = batches[batches.length - 1].t;
  await page.clock.fastForward(60_000);
  const half = await read();
  assert.equal(half.now - stop, 60_000);
  const halfWant = assertRate(half, batches, t0, "stop +60 s");
  assert.ok(halfWant > 745 && halfWant < 765, `stop +60 s expected ${halfWant}`);
  await page.clock.fastForward(60_000);
  const quarterWant = assertRate(await read(), batches, t0, "stop +120 s");
  assert.ok(quarterWant > 372 && quarterWant < 382, `stop +120 s expected ${quarterWant}`);
});

test("live rate starts fresh after a reconnect without a reset", async t => {
  const { page, goLive, batches, steady, read } = await liveRatePage(t);
  await goLive();
  await steady(600);
  await page.evaluate(() => cluster.setPhase("disconnected"));
  await page.clock.fastForward(300_000);
  assert.equal(await page.evaluate(() => spotsPerMinute()), 0);
  const t1 = await goLive();
  await steady(30);
  const r = await read();
  assert.equal(r.now - t1, 30_000);
  assertRate(r, batches, t1, "reconnect +30 s");
  // Keeping the faded history would read about 470 here.
  assert.ok(r.r > 1400, `reconnect +30 s reads ${r.r}`);
});

test("live rate starts fresh when RESUME ends a pause and shows paused meanwhile", async t => {
  const { page, goLive, batches, steady, read } = await liveRatePage(t);
  const rateBadge = page.locator(".bandstrip .bt.all .bt-rate");
  await goLive();
  await steady(120);
  await page.evaluate(() => { cluster.pause(60); return spotsPerMinute(); });
  await page.clock.runFor(1000);
  assert.equal(await rateBadge.textContent(), "paused");
  assert.equal(await rateBadge.evaluate(el => el.classList.contains("paused")), true);
  await page.clock.fastForward(19_000);
  const resumed = await page.evaluate(() => { cluster.resume(); spotsPerMinute(); return performance.now(); });
  assert.equal(await page.evaluate(() => S.rate.t0), resumed);
  await steady(30);
  const r = await read();
  assertRate(r, batches, resumed, "resume +30 s");
  assert.ok(r.r > 1400, `resume +30 s reads ${r.r}`);

  // Replay hides the live rate.
  await page.evaluate(() => { cluster.mode = "replay"; cluster.setPhase("replaying"); });
  await page.clock.runFor(1000);
  assert.equal(await rateBadge.count(), 0);
});

test("live rate starts fresh at the moment a pause ran out, even when the page notices it later", async t => {
  const { page, goLive, batches, steady, read } = await liveRatePage(t);
  await goLive();
  await steady(120);
  const expiry = await page.evaluate(() => { cluster.pause(30); spotsPerMinute(); return performance.now() + (cluster.pausedUntil - Date.now()); });
  // fastForward fires due timers once at the end, as a hidden tab would.
  await page.clock.fastForward(45_000);
  await steady(30);
  assert.equal(await page.evaluate(() => S.rate.t0), expiry);
  assertRate(await read(), batches, expiry, "expiry +75 s");
});

test("single-band Spots uses the local Atkinson pair and preserves the full DX call", async t => {
  const page = await editor(t, { rules: [] });
  await button(page, "Close filters").click();
  await page.setViewportSize({ width: 960, height: 720 });
  const call = "EA8/DL1ABC/P";
  await feedReports(page, [mapReport(call, "20m", 14025, { mode: "CW" })]);
  await bandTile(page, "20m").click();
  await page.locator(".bm-vcall").filter({ hasText: call }).waitFor();
  assert.equal(await page.locator(".row .c-dx b").first().getAttribute("title"), call);
  const type = await page.evaluate(async () => {
    await document.fonts.ready;
    const font = selector => {
      const style = getComputedStyle(document.querySelector(selector));
      return [style.fontFamily.split(",")[0].replaceAll('"', ""), style.fontSize];
    };
    return {
      loaded: [...document.fonts].filter(face => face.status === "loaded").map(face => face.family),
      call: font(".c-dx b"), freq: font(".c-freq"), map: font(".bm-vcall"),
      continent: font(".op-cname span:last-child"),
    };
  });
  const mono = "Atkinson Hyperlegible Mono", next = "Atkinson Hyperlegible Next";
  assert.ok(type.loaded.includes(mono) && type.loaded.includes(next));
  assert.deepEqual(type.call, [mono, "14px"]);
  assert.deepEqual(type.freq, [mono, "14px"]);
  assert.deepEqual(type.map, [mono, "14px"]);
  assert.deepEqual(type.continent, [next, "14px"]);
  // Time steps aside at 960px with a band focused (ADR-0449).
  await page.setViewportSize({ width: 1440, height: 720 });
  await page.locator(".c-time").first().waitFor();
  assert.deepEqual(await page.locator(".c-time").first().evaluate(el => {
    const style = getComputedStyle(el);
    return [style.fontFamily.split(",")[0].replaceAll('"', ""), style.fontSize];
  }), [mono, "14px"]);
});

// Fixed report timestamps keep the wire boundaries independent of render timing.
const repeatSpot = (call, seconds, snr = 10, freq = 14025, extraNs = 0n) => [
  call, "20m", "CW", 0, false, [], {
    human: false, freq, snr, timeNs: String(1800000000000000000n + BigInt(seconds) * 1000000000n + extraNs),
  },
];

test("paired rails expire on an idle tick, including tags and focused rows", async t => {
  const page = await repeatPage(t);
  const now = new Date("2026-12-09T12:00:00Z");
  await page.clock.setFixedTime(now);
  await feedReports(page, [tenEU("DL1A", 899999, 28001), tenEU("DL2B", 900000, 28002)]);
  await bandTile(page, "10m").click();
  await checkRail(page, 1);
  await page.locator(".op-tag").getByText("DL 1", { exact: true }).click();
  await waitForSpotCalls(page, ["DL1A"]);
  assert.equal(await page.locator(".bm-vspot").count(), 1);
  await page.clock.setFixedTime(new Date(+now + 1));
  await checkRail(page, 0);
  await waitForSpotCalls(page, []);
  assert.equal(await page.locator(".bm-vspot, .op-tag").count(), 0);
  await page.locator(".op-card.on").click();
  await page.locator(".bm-cont-pill").waitFor({ state: "detached" });
});

test("paired rails share search, edited rules and Unknown focus when a band drops", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=40m OR BAND=20m")] });
  await button(page, "Close filters").click();
  await page.setViewportSize({ width: 1280, height: 700 });
  await feedReports(page, [
    ["X1A", "40m", "CW", 1000, false, [1, "", "XX"]],
    ["X2B", "20m", "CW", 1000, false, [1, "", ""]],
    ["DL1C", "40m", "USB", 1000, false, germanyDX],
  ]);
  await bandTile(page, "40m").click();
  await checkRail(page, 2);
  const search = page.getByRole("searchbox");
  await search.fill("DL1C");
  await checkRail(page, 1);
  assert.deepEqual(await page.locator(".bm-vcall").allTextContents(), ["DL1C"]);
  await search.fill("");
  await checkRail(page, 2);
  const filters = page.getByRole("button", { name: /^Filters(?: \(|$)/ });
  await filters.click();
  await editRule(page, 1, "MODE=CW");
  await button(page, "Close filters").click();
  await checkRail(page, 1);
  await page.locator(".op-card").filter({ hasText: "Unknown" }).click();
  await waitForSpotCalls(page, ["X1A"]);
  await filters.click();
  await card(page, 1).getByLabel("Expression", { exact: true }).fill("BAND=20m");
  await bandTile(page, "All").and(page.locator('[aria-selected="true"]')).waitFor();
  await waitForSpotCalls(page, ["X2B", "X1A"]);
});

async function checkRail(page, total) {
  await page.waitForFunction(n => {
    const count = document.querySelector(".bm-active-btn")?.textContent;
    const badges = [...document.querySelectorAll(".op-card-top .n")];
    return count?.endsWith(" of " + n + " active") && badges.length >= 6 &&
      badges.reduce((sum, el) => sum + (Number(el.textContent) || 0), 0) === n;
  }, total);
}

test("paired rails keep 83 stations across age and high traffic with Digi rejected", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW")] });
  await button(page, "Close filters").click();
  await page.setViewportSize({ width: 1280, height: 700 });
  await feedReports(page, [
    ...Array.from({ length: 83 }, (_, i) => ["K1A" + i, "40m", "CW", i < 66 ? 1000 : 720000, false, usaDX]),
    ["K1DIG", "40m", "FT8", 1000, false, usaDX],
    ["K1OLD", "40m", "CW", 900000, false, usaDX],
    ["K1NEXT", "40m", "CW", -60000, false, usaDX],
    ["K1HIGH", "40m", "CW", 500, false, usaDX, { freq: 7400 }],
  ]);
  await bandTile(page, "40m").click();
  await checkRail(page, 83);
  await page.locator(".bm-chip").getByText("Digi").click();
  await feedReports(page, Array.from({ length: 4000 }, () => ["K2B", "20m", "CW", 1000]));
  await checkRail(page, 83);
  assert.equal(await page.locator(".bm-vspot").count(), 83);
  await page.locator(".op-card").filter({ hasText: "North America" }).click();
  await waitForSpotCalls(page, Array.from({ length: 83 }, (_, i) => "K1A" + (82 - i)));
});

test("paired rails choose one latest continent before focus and clear empty selections", async t => {
  const page = await repeatPage(t);
  const stamp = BigInt(Date.now() - 5000) * 1000000n;
  await feedReports(page, [
    ["DL1A", "40m", "CW", 1000, false, germanyDX],
    ["K1A", "40m", "CW", 0, false, usaDX, { timeNs: String(stamp + 1n) }],
    ["K1A", "40m", "CW", 0, false, germanyDX, { timeNs: String(stamp) }],
    ["K1A", "40m", "FT8", 500, false, germanyDX],
    ["VK0A", "40m", "UNKNOWN", 1000, false, [1, "Antarctica", "AN"]],
    ["X1A", "40m", "RTTY", 1000, false, [1, "", "XX"]],
  ]);
  await bandTile(page, "40m").click();
  await checkRail(page, 3);
  const card = name => page.locator(".op-card").filter({ hasText: name });
  await card("Antarctica").waitFor();
  await card("Europe").click();
  await checkRail(page, 1);
  await waitForSpotCalls(page, ["DL1A"]);
  const toggle = name => page.locator(".bm-chip").getByText(name, { exact: true }).click();
  await toggle("Digi");
  await checkRail(page, 2);
  await waitForSpotCalls(page, ["K1A", "DL1A"]);
  await page.locator(".bm-cont-pill").click();
  await toggle("RTTY");
  await checkRail(page, 4);
  await card("Unknown").click();
  await waitForSpotCalls(page, ["X1A"]);
  assert.match(await spotsFooter(page).textContent(), /to Unknown/);
  await toggle("RTTY");
  await checkRail(page, 0);
  await waitForSpotCalls(page, []);
  await page.locator(".bm-cont-pill").click();
  for (const mode of ["CW", "Digi", "SSB"]) await toggle(mode);
  await checkRail(page, 0);
});

test("paired rails separate 10m range clicks from full grid clicks", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [tenEU("DL1A", 1000, 28700), tenEU("DL1B", 2000, 28700.1), tenEU("DL1C", 3000, 29700)]);
  await bandTile(page, "10m").click();
  await checkRail(page, 1);
  await page.locator(".op-card").filter({ hasText: "Europe" }).click();
  await waitForSpotCalls(page, ["DL1A"]);
  await page.locator(".bm-chip").getByText("Upper").click();
  await checkRail(page, 2);
  await waitForSpotCalls(page, ["DL1C", "DL1B"]);
  await page.locator(".bm-cont-pill").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 3 stations. DL: Favorable, 3 stations").click();
  await waitForSpotCalls(page, ["DL1C", "DL1B", "DL1A"]);
  await checkRail(page, 1);
});

test("10m rail selects the latest passing report within each range when a station moves", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [tenEU("DL1A", 2000, 28700), tenEU("DL1A", 1000, 28700.1)]);
  await bandTile(page, "10m").click();
  for (const [range, frequency] of [["Lower", "28700.00"], ["Upper", "28700.10"]]) {
    await page.getByRole("group", { name: "10m range" }).getByRole("button", { name: range }).click();
    await checkRail(page, 1);
    await page.locator('.bm-vspot[data-call="DL1A"]').click();
    const details = page.getByRole("dialog", { name: "Spot details for DL1A" });
    await details.locator(".sd-freq .fbig").filter({ hasText: frequency }).waitFor();
    await button(details, "Close").click();
  }
});

test("paired rails keep 30000 distinct stations reachable with bounded labels", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [["K1OLD", "40m", "CW", 1000, false, usaDX]]);
  await bandTile(page, "40m").click();
  await checkRail(page, 1);
  await page.evaluate(sample => {
    sample[2] = String(BigInt(Date.now() - 10000) * 1000000n);
    sample[5] = "40m";
    sample[6] = "CW";
    sample[15] = false;
    for (let i = 0; i < 30000; i++) {
      sample[1] = i + 2;
      sample[3] = 7000 + i / 100;
      sample[18][0] = "K" + i;
      cluster.session.feed(JSON.stringify(sample) + "\n");
    }
  }, capture.find(r => r[0] === "s"));
  await checkRail(page, 30000);
  for (const width of [1280, 390]) {
    await page.setViewportSize({ width, height: 700 });
    // Phones show one band pane at a time (ADR-0442).
    if (width <= 760) await page.getByRole("radio", { name: "Bandmap", exact: true }).click();
    for (const i of [0, 29999]) {
      await page.locator(".bm-vscroll").evaluate((el, end) => { el.scrollTop = end ? el.scrollHeight : 0; }, i);
      const label = page.locator('.bm-vspot[data-call="K' + i + '"]');
      await label.click();
      await page.locator("h2.callsign").getByText("K" + i, { exact: true }).waitFor();
      await page.locator('button[aria-label="Close"]').first().click();
      assert.ok(await page.locator(".bm-vspot").count() < 150);
    }
  }
});

async function repeatPage(t, width = 1280) {
  const page = await editor(t, { rules: [] });
  await button(page, "Close filters").click();
  await page.setViewportSize({ width, height: 700 });
  return page;
}

const summaryRows = ".stream .row:not(.repeat-member)";
async function expectGroups(page, expected) {
  await page.waitForFunction(({ selector, expected }) => {
    const rows = [...document.querySelectorAll(selector)].map(el =>
      el.dataset.call + (el.querySelector(".repeat-count")?.textContent || ""));
    return JSON.stringify(rows) === JSON.stringify(expected);
  }, { selector: summaryRows, expected });
}

// Measure rendered displacement relative to the list, including when the
// original singleton is replaced by a repeat summary during an insertion.
async function traceSpot(page, call) {
  await page.evaluate(call => {
    const port = document.querySelector(".stream .spot-scroll");
    const frames = window.spotFrames = [];
    function sample(t) {
      const row = port.querySelector('[data-call="' + call + '"]');
      if (!row || frames !== window.spotFrames) return;
      frames.push([t, row.getBoundingClientRect().top - port.getBoundingClientRect().top]);
      requestAnimationFrame(sample);
    }
    requestAnimationFrame(sample);
  }, call);
  await page.waitForFunction(() => window.spotFrames.length >= 2);
}
const movingList = () => document.querySelector(".stream .tbody").getAnimations().length > 0;

for (const width of [1280, 390]) test("spot glide moves continuously across incoming batches at " + width, async t => {
  const page = await repeatPage(t, width);
  await feedReports(page, [repeatSpot("K1REF", 0)]);
  await expectGroups(page, ["K1REF"]);
  await traceSpot(page, "K1REF");
  for (let i = 1; i <= 4; i++) {
    await feedReports(page, [repeatSpot("K" + i + "NEW", i)]);
    await page.waitForFunction(n => document.querySelectorAll(".stream .row").length === n, i + 1);
  }
  await page.waitForTimeout(700);
  const frames = await page.evaluate(() => window.spotFrames);
  const distance = frames.at(-1)[1] - frames[0][1];
  const height = await page.locator(summaryRows).first().evaluate(el => el.offsetHeight);
  assert.ok(Math.abs(distance - height * 4) < 3);
  const moving = frames.filter(([, y]) => y > frames[0][1] + .5 && y < frames.at(-1)[1] - .5);
  assert.ok(moving.length > 12);
  let lastChange = moving[0][0];
  for (let i = 1; i < frames.length; i++) {
    const dy = frames[i][1] - frames[i - 1][1];
    assert.ok(dy >= -.5 && dy < height * .8, "frame displacement " + dy);
    if (dy > .1) lastChange = frames[i][0];
    if (frames[i][0] < moving.at(-1)[0]) assert.ok(frames[i][0] - lastChange < 165, "stalled between updates");
  }
  assert.equal(await page.evaluate(movingList), false);
  assert.equal(await page.locator(".spot-scroll").evaluate(el => el.scrollTop), 0);
});

test("spot glide keeps repeat confidence still, limits bursts and respects reduced motion", async t => {
  const page = await repeatPage(t);
  const initial = Array.from({ length: 250 }, (_, i) => repeatSpot("W" + i + "DX", 0));
  await feedReports(page, initial);
  await page.waitForFunction(() => document.querySelectorAll(".stream .row").length === 250);
  assert.equal(await page.evaluate(movingList), false);
  const rep = repeatSpot("W249DX", 2);
  rep[6].conf = "V";
  await feedReports(page, [rep]);
  await page.locator(".repeat-summary .conf-v").waitFor();
  assert.equal(await page.evaluate(movingList), false);
  await traceSpot(page, "W249DX");
  await feedReports(page, [rep, repeatSpot("K1NEW", 3)]);
  await page.waitForFunction(movingList);
  await page.waitForTimeout(650);
  const frames = await page.evaluate(() => window.spotFrames);
  assert.equal(frames.at(-1)[1] - frames[0][1], 44);
  await feedReports(page, initial.slice(0, 90).map((_, i) => repeatSpot("DL" + i + "DX", 6)));
  await page.waitForFunction(movingList);
  await page.waitForTimeout(650);
  assert.equal(await page.evaluate(movingList), false);
  assert.equal(await page.locator(summaryRows).first().getAttribute("data-call"), "DL89DX");
  await page.evaluate(() => setPrefs({ groupRepeats: false }));
  await page.locator(".repeat-summary").waitFor({ state: "detached" });
  await feedReports(page, [rep]);
  await page.waitForFunction(movingList);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.waitForFunction(() => !document.querySelector(".stream .tbody").getAnimations().length);
  await feedReports(page, [repeatSpot("K2NEW", 5)]);
  await page.locator(".stream .row[data-call=K2NEW]").waitFor();
  assert.equal(await page.evaluate(movingList), false);
});

test("spot glide yields to a small scroll, manual reading and a mid-motion click", async t => {
  const page = await repeatPage(t);
  await feedReports(page, Array.from({ length: 40 }, (_, i) => repeatSpot("W" + i + "DX", 0)));
  await page.locator(".stream .row[data-call=W39DX]").waitFor();
  await feedReports(page, [repeatSpot("K1NEW", 2)]);
  await page.waitForFunction(movingList);
  const port = page.locator(".stream .spot-scroll");
  await port.evaluate(el => { el.scrollTop = 8; });
  await page.waitForFunction(() => S.freezeId > 0);
  assert.equal(await page.evaluate(movingList), false);
  await port.evaluate(el => { el.scrollTop = 200; });
  await feedReports(page, [repeatSpot("K2NEW", 3)]);
  await button(page, "1 newer spot").waitFor();
  assert.equal(await port.evaluate(el => el.scrollTop), 200);
  await button(page, "1 newer spot").click();
  await page.waitForFunction(() => S.freezeId === 0);
  await page.locator(".stream .row[data-call=K2NEW]").waitFor();
  assert.equal(await page.evaluate(movingList), false);
  await feedReports(page, [repeatSpot("K3NEW", 4)]);
  await page.waitForFunction(movingList);
  const box = await page.locator(".stream .row[data-call=W39DX] .c-dx").boundingBox();
  await page.mouse.move(box.x + 12, box.y + box.height / 2);
  await page.mouse.down();
  await feedReports(page, [repeatSpot("K4NEW", 5)]);
  await page.waitForFunction(() => S.spots.at(-1).dxCall === "K4NEW");
  await page.waitForTimeout(550);
  await page.mouse.up();
  await page.getByRole("dialog", { name: "Spot details for W39DX" }).waitFor();
  await page.locator(".stream .row[data-call=K4NEW]").waitFor();
});

test("spot glide cancels on reset and both glides stop when leaving the view", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [repeatSpot("K1OLD", 0)]);
  await expectGroups(page, ["K1OLD"]);
  await feedReports(page, [repeatSpot("K2OLD", 1)]);
  await page.waitForFunction(movingList);
  await page.evaluate(() => cluster.emit("reset"));
  await page.locator(".stream .row").first().waitFor({ state: "detached" });
  assert.equal(await page.evaluate(movingList), false);
  await feedReports(page, [mapReport("W1LOW", "20m", 14001), mapReport("W1HIGH", "20m", 14250)]);
  await bandTile(page, "20m").click();
  const port = page.locator(".bm-vscroll");
  await port.waitFor();
  await feedReports(page, [mapReport("W1NEW", "20m", 14025)]);
  await page.waitForFunction(movingList);
  await page.evaluate(() => {
    const oldMap = document.querySelector(".bm-vscroll");
    window.detachedWrites = 0;
    const scroll = Object.getOwnPropertyDescriptor(Element.prototype, "scrollTop");
    Object.defineProperty(oldMap, "scrollTop", {
      get() { return scroll.get.call(this); },
      set(y) { if (!this.isConnected) window.detachedWrites++; scroll.set.call(this, y); },
    });
    window.oldList = document.querySelector(".stream .tbody");
    oldMap.dispatchEvent(new WheelEvent("wheel", { bubbles: true, cancelable: true, deltaY: 120 }));
    showView("history");
  });
  await port.waitFor({ state: "detached" });
  await page.waitForTimeout(230);
  assert.equal(await page.evaluate(() => window.detachedWrites), 0);
  assert.equal(await page.evaluate(() => oldList.getAnimations().length), 0);
  await page.evaluate(() => showView("stream"));
  await page.locator(".stream .row").first().waitFor();
  assert.equal(await page.evaluate(movingList), false);
});

async function mapPosition(page) {
  return page.locator(".bm-vscroll").evaluate(el => el.scrollTop);
}

async function traceMap(page) {
  await page.evaluate(() => {
    const frames = window.mapFrames = [];
    function sample() {
      if (frames !== window.mapFrames) return;
      frames.push(document.querySelector(".bm-vscroll")?.scrollTop);
      requestAnimationFrame(sample);
    }
    requestAnimationFrame(sample);
  });
}

// ------------------------------------------------ stretched band map (ADR-0437)
const mapRows = page => page.locator(".bm-vspot").evaluateAll(els => els.map(el => ({
  call: el.dataset.call, top: parseFloat(el.style.top), height: el.offsetHeight })));
const mapTicks = page => page.locator(".bm-vtick").evaluateAll(els => els.map(el => ({ f: Number(el.textContent), y: parseFloat(el.style.top) })));
const mapView = page => page.locator(".bm-vscroll").evaluate(el => ({ top: el.scrollTop, height: el.clientHeight, max: el.scrollHeight - el.clientHeight }));
// Unique calls for synthetic piles: digit, then two letters, unique below 260.
const pileCall = (prefix, i) => prefix + (i % 10) + String.fromCharCode(65 + ((i / 10) | 0) % 26) + String.fromCharCode(65 + i % 26);
const pile = (prefix, band, from, step, n, mode) =>
  Array.from({ length: n }, (_, i) => mapReport(pileCall(prefix, i), band, Math.round((from + i * step) * 10) / 10, { mode }));
const mapChip = (page, label) => page.locator(".bm-rail .bm-chip", { hasText: new RegExp("^" + label + "$") });
async function setMapChip(page, label, on) {
  const chip = mapChip(page, label);
  if ((await chip.getAttribute("aria-pressed") === "true") !== on) await chip.click();
}
// Frequency at a canvas y, read from the rendered ticks (linear between ticks).
function freqAtY(ticks, y) {
  const i = ticks.findIndex(t => t.y >= y);
  if (i < 0) return ticks[ticks.length - 1].f;
  if (i === 0) return ticks[0].f;
  const a = ticks[i - 1], b = ticks[i];
  return a.f + (y - a.y) / (b.y - a.y) * (b.f - a.f);
}
// The row a reader sees first, as its call and its offset from the view top.
async function topRow(page) {
  return page.evaluate(() => {
    const port = document.querySelector(".bm-vscroll");
    const rows = [...document.querySelectorAll(".bm-vspot")].map(el => ({ call: el.dataset.call, top: parseFloat(el.style.top), height: el.offsetHeight }))
      .sort((a, b) => a.top - b.top);
    const row = rows.find(r => r.top + r.height > port.scrollTop);
    return { call: row.call, offset: row.top - port.scrollTop };
  });
}
async function rowOffset(page, call) {
  return page.evaluate(call => {
    const port = document.querySelector(".bm-vscroll"), el = document.querySelector(`.bm-vspot[data-call="${call}"]`);
    return el ? parseFloat(el.style.top) - port.scrollTop : null;
  }, call);
}

test("band glide follows wheel detents and switches, landing on the first plotted station", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [...pile("K", "20m", 14005, 2, 60, "CW"), ...pile("M", "40m", 7140, 1, 30, "USB")]);
  await bandTile(page, "20m").click();
  const port = page.locator(".bm-vscroll");
  // 14000→14005 is 38 px natural, so the first row sits at 52 and the
  // landing glide stops 24 px above it.
  await page.waitForFunction(() => document.querySelector(".bm-vscroll")?.scrollTop === 28);
  await port.hover();
  await traceMap(page);
  await page.mouse.wheel(0, 120);
  await page.waitForTimeout(350);
  assert.ok(Math.abs(await mapPosition(page) - 148) <= 1);
  assert.ok(await page.evaluate(() => new Set(mapFrames).size > 4));
  await page.mouse.wheel(0, 120);
  await page.waitForFunction(() => document.querySelector(".bm-vscroll").scrollTop > 158);
  await page.mouse.wheel(0, -120);
  await page.waitForTimeout(320);
  assert.ok(await mapPosition(page) < 148);
  // Start the band switch from a fixed position, far from the landing point,
  // so the glide's length does not depend on where the wheel glide stopped.
  await port.evaluate(el => { el.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true })); el.scrollTop = 600; });
  await page.waitForTimeout(100);
  await traceMap(page);
  await bandTile(page, "40m").click();
  await page.waitForTimeout(650);
  // 7000→7140 is capped at 80 px: first row at 94, landing at 70.
  assert.ok(Math.abs(await mapPosition(page) - 70) < 2);
  assert.ok(await page.evaluate(() => new Set(mapFrames).size > 6));
});

test("band glide gives empty bands, direct input and reduced motion priority", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [...pile("K", "20m", 14005, 10, 30, "CW"), ...pile("T", "10m", 29250, 5, 30, "USB")]);
  await bandTile(page, "20m").click();
  const port = page.locator(".bm-vscroll");
  await page.waitForFunction(() => document.querySelector(".bm-vscroll")?.scrollTop > 15);
  await port.evaluate(el => {
    el.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
    el.scrollTop = 47;
  });
  await page.waitForTimeout(550);
  assert.equal(await mapPosition(page), 47);
  await bandTile(page, "40m").click();
  await page.waitForFunction(() => document.querySelector(".bm-vscroll")?.scrollTop === 0);
  await feedReports(page, [mapReport("W1NEW", "40m", 7190)]);
  await page.locator('.bm-vspot[data-call="W1NEW"]').waitFor();
  await page.waitForTimeout(600);
  assert.equal(await mapPosition(page), 0);
  const native = await port.evaluate(el => [-120, 3.5].map(deltaY =>
    el.dispatchEvent(new WheelEvent("wheel", { deltaY, cancelable: true, bubbles: true }))));
  assert.deepEqual(native, [true, true]);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await bandTile(page, "10m").click();
  await page.locator(".bm-rail").getByText("Upper", { exact: true }).click();
  await page.locator('.bm-vspot[data-call="T0AA"]').waitFor();
  // 28700→29250 is capped at 80 px: first row at 94, landing at 70 at once.
  assert.equal(await mapPosition(page), 70);
  await traceMap(page);
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor();
  const landed = await mapPosition(page);
  assert.equal(landed, 28);
  await page.waitForTimeout(300);
  assert.equal(await mapPosition(page), landed);
  assert.ok(await page.evaluate(() => new Set(mapFrames).size <= 2));
});

test("stretched map places rows at their frequencies from hand-computed positions", async t => {
  const page = await repeatPage(t);
  // 20m at zoom 2: 7.6 px/kHz, cap 80 px. Mouse rows 20 px, split rows 38 px.
  // 14000→14010: 76 px (natural) → 90. 14010 holds two rows: 40 px (rows beat
  // 3.8 px natural) → 130. 14010.5→14200: capped 80 → 210. 14200 split row:
  // max(38, 80) → 290. 14350 shares the window end.
  await feedReports(page, [
    mapReport("W1B", "20m", 14010, { mode: "CW" }), mapReport("W1A", "20m", 14010, { mode: "CW" }),
    mapReport("W1C", "20m", 14010.5, { mode: "CW" }),
    ["W1D", "20m", "USB", 1000, false, [], { freq: 14200, comment: "UP 5" }],
    mapReport("W1E", "20m", 14350),
  ]);
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="W1E"]').waitFor();
  const rows = Object.fromEntries((await mapRows(page)).map(r => [r.call, r]));
  assert.deepEqual(Object.fromEntries(Object.entries(rows).map(([c, r]) => [c, [Math.round(r.top), r.height]])),
    { W1A: [90, 20], W1B: [110, 20], W1C: [130, 20], W1D: [210, 38], W1E: [290, 20] });
  // Compressed stretches carry break marks; the label-stretched interval does not.
  const breaks = await page.locator(".bm-vbreak").evaluateAll(els => els.map(el => Math.round(parseFloat(el.style.top))));
  assert.deepEqual(breaks, [170, 250]);
  const ticks = await mapTicks(page);
  assert.ok(ticks.every((tk, i) => !i || tk.y - ticks[i - 1].y >= 18 && tk.f > ticks[i - 1].f), JSON.stringify(ticks));
  assert.ok(ticks.every(tk => Number.isFinite(tk.y)));
  // Coarse rows (narrow window) use 24/46 px, and the layout follows them.
  await page.setViewportSize({ width: 700, height: 700 });
  await page.waitForFunction(() => document.querySelector('.bm-vspot[data-call="W1A"]').offsetHeight === 24);
  const coarse = Object.fromEntries((await mapRows(page)).map(r => [r.call, [Math.round(r.top), r.height]]));
  // 14010 two rows: 48 → 138; 14010.5→14200: 80 → 218; split row 46 < 80 → 298.
  assert.deepEqual(coarse, { W1A: [90, 24], W1B: [114, 24], W1C: [138, 24], W1D: [218, 46], W1E: [298, 24] });
  // A touch screen on a wide window gets the same coarse rows (Spots' rule).
  await page.setViewportSize({ width: 1280, height: 700 });
  await page.waitForFunction(() => document.querySelector('.bm-vspot[data-call="W1A"]').offsetHeight === 20);
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 5 });
  await page.waitForFunction(() => matchMedia("(pointer: coarse)").matches);
  await page.waitForFunction(() => document.querySelector('.bm-vspot[data-call="W1A"]').offsetHeight === 24);
  assert.deepEqual(Object.fromEntries((await mapRows(page)).map(r => [r.call, [Math.round(r.top), r.height]])), coarse);
});

test("crowded band keeps RTTY and SSB at their frequencies with every kHz ticked in the pile", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [
    ...pile("K", "20m", 14000.5, .4, 150, "CW"),
    ...pile("R", "20m", 14080, 2, 5, "RTTY"),
    ...pile("S", "20m", 14200, 40, 3, "USB"),
  ]);
  await bandTile(page, "20m").click();
  await setMapChip(page, "RTTY", true);
  await page.locator('.bm-vspot[data-call="R4AE"]').waitFor();
  const check = async () => {
    const rows = (await mapRows(page)).sort((a, b) => a.top - b.top);
    assert.ok(rows.every((r, i) => !i || rows[i - 1].top + rows[i - 1].height <= r.top + .5), "rows overlap");
    const ticks = await mapTicks(page);
    assert.ok(ticks.every((tk, i) => !i || tk.y - ticks[i - 1].y >= 18 && tk.f > ticks[i - 1].f));
    // Each RTTY and SSB row lies between the ticks that bracket its frequency.
    for (const [call, f] of [["R0AA", 14080], ["R4AE", 14088], ["S0AA", 14200], ["S2AC", 14280]]) {
      const row = rows.find(r => r.call === call);
      const below = ticks.filter(tk => tk.f <= f).at(-1), above = ticks.find(tk => tk.f >= f);
      assert.ok(row.top >= below.y - .5 && row.top <= above.y + .5, `${call} at ${row.top} outside ${below.f}@${below.y}..${above.f}@${above.y}`);
    }
    return { rows, ticks };
  };
  const { ticks } = await check();
  // The pile is stretched to 1 kHz ticks: every kHz 14001–14059 is labelled.
  const labelled = new Set(ticks.map(tk => tk.f));
  for (let f = 14001; f <= 14059; f++) assert.ok(labelled.has(f), "missing tick " + f);
  // ADR-0440: the busy-stretch scale replaces the heat trace, its Heat
  // button and the footer that held it.
  assert.equal(await page.locator(".bm-rail [class*='bm-heat'], .bm-rail-foot").count(), 0);
  assert.equal(await page.locator(".bm-rail").getByRole("button", { name: "Heat", exact: true }).count(), 0);
  // Turning CW off and on leaves RTTY at its frequency.
  await setMapChip(page, "CW", false);
  await page.waitForFunction(() => !document.querySelector('.bm-vspot[data-call^="K"]'));
  await check();
  await setMapChip(page, "CW", true);
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor();
  await check();
  // No band segment colours, legend or tick-step text remain.
  assert.equal(await page.locator(".bm-vseg, .bm-leg").count(), 0);
  assert.equal(await page.locator(".bm-rail-foot").count(), 0);
  // The Openings rail has no footer line.
  assert.equal(await page.locator(".op-rail .rail-foot").count(), 0);
  assert.ok(await page.locator(".op-rail .op-card").count() > 0);
});

test("the single-band view fits without page-level horizontal scrolling at 761 and 1024 px", async t => {
  const page = await repeatPage(t, 1024);
  await feedReports(page, [mapReport("VP2MRTY", "20m", 14085, { mode: "RTTY" }), mapReport("K1ABC", "20m", 14025, { mode: "CW" })]);
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="K1ABC"]').waitFor();
  for (const width of [1024, 761]) {
    await page.setViewportSize({ width, height: 700 });
    await page.waitForTimeout(100);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
    assert.ok(overflow <= 0, `${width}px overflows by ${overflow}px`);
    assert.equal(Math.round(await page.locator(".bm-rail").evaluate(el => el.getBoundingClientRect().width)), 280);
  }
});

test("the row being read stays still as rows arrive, move, toggle and glide", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [...pile("K", "20m", 14000.5, .4, 150, "CW"), ...pile("F", "20m", 14030.05, 1, 5, "MSK144")]);
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor();
  await page.waitForTimeout(650);
  const port = page.locator(".bm-vscroll");
  await port.evaluate(el => { el.scrollTop = 1500; });
  await page.waitForTimeout(50);
  const first = await topRow(page);
  // New stations above the view.
  await feedReports(page, pile("N", "20m", 14000.2, .5, 10, "CW"));
  await page.locator('.bm-vspot[data-call="N0AA"]').waitFor();
  assert.ok(Math.abs(await rowOffset(page, first.call) - first.offset) <= 1);
  // A chip toggle adds rows above the view.
  await setMapChip(page, "Digi", true);
  await page.locator('.bm-vspot[data-call="F0AA"]').waitFor();
  assert.ok(Math.abs(await rowOffset(page, first.call) - first.offset) <= 1);
  // The row being read moves far away: the next row that was in view holds.
  const second = await page.evaluate(call => {
    const port = document.querySelector(".bm-vscroll");
    const rows = [...document.querySelectorAll(".bm-vspot")].map(el => ({ call: el.dataset.call, top: parseFloat(el.style.top), height: el.offsetHeight }))
      .sort((a, b) => a.top - b.top).filter(r => r.top + r.height > port.scrollTop && r.call !== call);
    return { call: rows[0].call, offset: rows[0].top - port.scrollTop };
  }, (await topRow(page)).call);
  const moving = (await topRow(page)).call;
  await feedReports(page, [mapReport(moving, "20m", 14340, { mode: "CW", age: 0 })]);
  await page.waitForFunction(({ call, before }) => parseFloat(document.querySelector(`.bm-vspot[data-call="${call}"]`).style.top) > before + 500,
    { call: moving, before: 1500 });
  assert.ok(Math.abs(await rowOffset(page, second.call) - second.offset) <= 1);
  // Arrivals during a wheel glide: the glide still moves the view by one step.
  const reading = await topRow(page);
  const glideFrom = (await mapView(page)).top;
  await port.hover();
  await feedReports(page, pile("G", "20m", 14000.1, .3, 8, "CW"), glideFrom + 2);
  await page.mouse.wheel(0, 120);
  await page.locator('.bm-vspot[data-call="G0AA"]').waitFor();
  // The rows landed above the reader while the glide was still under way.
  assert.ok(await page.evaluate(() => window.fedAtScroll) < glideFrom + 100);
  await page.waitForTimeout(400);
  assert.ok(Math.abs(await rowOffset(page, reading.call) - (reading.offset - 120)) <= 1.5);
  // At the very top the view stays at the top so a new lowest station shows.
  await port.evaluate(el => { el.scrollTop = 0; });
  await page.waitForTimeout(50);
  await feedReports(page, [mapReport("W0LOW", "20m", 14000.05, { mode: "CW" })]);
  await page.locator('.bm-vspot[data-call="W0LOW"]').waitFor();
  assert.equal((await mapView(page)).top, 0);
  // A grid change adds bearings, which put the six-letter MSK144 rows above
  // the reader on two lines; the reader stays still.
  await port.evaluate(el => {
    const tops = [...document.querySelectorAll('.bm-vspot[data-call^="F"]')].map(r => parseFloat(r.style.top));
    el.scrollTop = Math.max(...tops) + 200;
  });
  await page.waitForTimeout(50);
  const before = await topRow(page);
  const fHeights = () => page.locator('.bm-vspot[data-call^="F"]').evaluateAll(els => els.map(el => el.offsetHeight));
  assert.deepEqual(await fHeights(), [20, 20, 20, 20, 20]);
  await page.evaluate(() => { cluster.cfg.settings.grid = "EN61"; cluster.changed(); });
  await page.waitForFunction(() => [...document.querySelectorAll('.bm-vspot[data-call^="F"]')].every(el => el.offsetHeight === 38));
  assert.ok(Math.abs(await rowOffset(page, before.call) - before.offset) <= 1);
});

test("a crowded burst above the view keeps the reader's row mounted and still", async t => {
  const page = await repeatPage(t);
  await feedReports(page, pile("K", "20m", 14040, .1, 200, "CW"));
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor();
  await page.waitForTimeout(650);
  await page.locator(".bm-vscroll").evaluate(el => { el.scrollTop = 2400; });
  await page.waitForTimeout(80);
  const reading = await topRow(page);
  await feedReports(page, [...pile("A", "20m", 14000.1, .1, 150, "CW"), ...pile("B", "20m", 14016, .1, 150, "CW")]);
  // 300 rows of 20 px land above the reader, so the view moves down 6000 px.
  await page.waitForFunction(() => document.querySelector(".bm-vscroll").scrollTop > 2400 + 5900);
  await page.waitForFunction(call => !!document.querySelector(`.bm-vspot[data-call="${call}"]`), reading.call);
  assert.ok(Math.abs(await rowOffset(page, reading.call) - reading.offset) <= 1);
  assert.ok((await mapRows(page)).every(r => Number.isFinite(r.top)));
});

test("band edges, single stations and an empty set lay out without gaps or NaN", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [
    mapReport("W1LO", "20m", 14000), mapReport("W1HI", "20m", 14350),
    mapReport("W9LO", "10m", 28000), mapReport("W9MID", "10m", 28700), mapReport("W9TOP", "10m", 29700),
    mapReport("W2ONE", "40m", 7100), mapReport("W2TWO", "40m", 7100), mapReport("W2THR", "40m", 7100),
    mapReport("W3ONE", "2m", 144300),
  ]);
  const finite = async () => {
    const rows = await mapRows(page), ticks = await mapTicks(page);
    assert.ok(rows.every(r => Number.isFinite(r.top)) && ticks.every(tk => Number.isFinite(tk.y)), JSON.stringify({ rows, ticks }));
    assert.ok(rows.sort((a, b) => a.top - b.top).every((r, i) => !i || rows[i - 1].top + rows[i - 1].height <= r.top + .5));
    return rows;
  };
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="W1HI"]').waitFor();
  const edge = await finite();
  assert.equal(Math.round(edge.find(r => r.call === "W1LO").top), 14);
  await bandTile(page, "10m").click();
  await page.locator('.bm-vspot[data-call="W9MID"]').waitFor();
  assert.deepEqual((await finite()).map(r => r.call).sort(), ["W9LO", "W9MID"]);
  await page.locator(".bm-rail").getByText("Upper", { exact: true }).click();
  await page.locator('.bm-vspot[data-call="W9TOP"]').waitFor();
  assert.deepEqual((await finite()).map(r => r.call), ["W9TOP"]);
  assert.equal(await page.locator(".bm-overview").getAttribute("aria-valuemin"), "28700");
  await bandTile(page, "40m").click();
  await page.locator('.bm-vspot[data-call="W2THR"]').waitFor();
  const same = (await finite()).filter(r => r.call.startsWith("W2"));
  assert.deepEqual(same.map(r => Math.round(r.top - same[0].top)), [0, 20, 40]);
  await bandTile(page, "2m").click();
  await page.locator('.bm-vspot[data-call="W3ONE"]').waitFor();
  await finite();
  // Every mode off: no rows, and the scale returns to linear (14000..14350 at 7.6 px/kHz).
  await bandTile(page, "20m").click();
  await setMapChip(page, "CW", false);
  await setMapChip(page, "SSB", false);
  await page.waitForFunction(() => !document.querySelector(".bm-vspot"));
  const ticks = await mapTicks(page);
  assert.ok(ticks.every(tk => Math.abs(tk.y - (14 + (tk.f - 14000) * 7.6)) < .5), JSON.stringify(ticks.slice(0, 4)));
});

test("Ctrl+wheel zoom keeps the centre frequency and widens sparse stretches", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [...pile("K", "20m", 14000.5, .4, 150, "CW"), ...pile("S", "20m", 14150, 50, 4, "USB")]);
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor();
  await page.waitForTimeout(650);
  const port = page.locator(".bm-vscroll");
  await port.evaluate(el => { el.scrollTop = 1700; });
  const centre = async () => {
    const view = await mapView(page);
    return freqAtY(await mapTicks(page), view.top + view.height / 2);
  };
  const gap = async () => { const r = Object.fromEntries((await mapRows(page)).map(x => [x.call, x.top])); return r.S1AB - r.S0AA; };
  const f0 = await centre(), g0 = await gap();
  await port.evaluate(el => el.dispatchEvent(new WheelEvent("wheel", { deltaY: -100, ctrlKey: true, cancelable: true, bubbles: true })));
  await page.locator(".bm-zoom span", { hasText: "4×" }).waitFor();
  assert.ok(Math.abs(await centre() - f0) < .5);
  assert.ok(await gap() > g0 * 1.9, "sparse stretch did not widen");
});

test("overview strip jumps, drags, reads out and redraws", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [...pile("K", "20m", 14000.5, .4, 150, "CW"), ...pile("R", "20m", 14080, 2, 5, "RTTY")]);
  await bandTile(page, "20m").click();
  await setMapChip(page, "RTTY", true);
  await page.locator('.bm-vspot[data-call="R0AA"]').waitFor();
  await page.waitForTimeout(650);
  const strip = page.locator(".bm-overview");
  assert.equal(await strip.getAttribute("role"), "scrollbar");
  assert.equal(await strip.getAttribute("aria-controls"), "bm-vscroll");
  assert.equal(await strip.getAttribute("aria-valuemin"), "14000");
  assert.equal(await strip.getAttribute("aria-valuemax"), "14350");
  const box = await strip.boundingBox();
  const yFor = f => box.y + (f - 14000) / 350 * box.height;
  // A click during a running wheel glide still lands on the clicked frequency.
  await page.locator(".bm-vscroll").hover();
  await page.mouse.wheel(0, 120);
  await page.mouse.click(box.x + box.width / 2, yFor(14084));
  await page.waitForTimeout(650);
  // One strip pixel is about 1 kHz, so check that the station on the clicked
  // frequency sits in the middle of the view (rows here are 2 kHz apart).
  // Near the end of the content the view cannot scroll past its maximum.
  const centred = async call => {
    const view = await mapView(page), off = await rowOffset(page, call);
    if (off == null) return false;
    const want = Math.max(0, Math.min(view.max, view.top + off + 10 - view.height / 2));
    return Math.abs(view.top - want) <= 32;
  };
  assert.ok(await centred("R2AC"), String(await rowOffset(page, "R2AC")));
  // The read-out is the centre frequency, as a number.
  const view = await mapView(page);
  const centreF = freqAtY(await mapTicks(page), view.top + view.height / 2);
  assert.ok(Math.abs(Number(await strip.getAttribute("aria-valuenow")) - centreF) <= 3, `${await strip.getAttribute("aria-valuenow")} vs ${centreF}`);
  assert.match(await strip.getAttribute("aria-valuetext"), /^\d{5} kHz$/);
  // The box matches the frequencies at the view edges, on the strip's even scale.
  // Read them inside the pile, where 1 kHz ticks give a precise reference.
  await page.locator(".bm-vscroll").evaluate(el => { el.scrollTop = 1500; });
  await page.waitForTimeout(100);
  const edges = await page.evaluate(() => {
    const port = document.querySelector(".bm-vscroll"), strip = document.querySelector(".bm-overview"), box = document.querySelector(".bm-ov-box");
    return { top: parseFloat(box.style.top), height: parseFloat(box.style.height), h: strip.clientHeight, view: port.clientHeight, scroll: port.scrollTop };
  });
  const ticks = await mapTicks(page);
  const fTop = freqAtY(ticks, edges.scroll), fBottom = freqAtY(ticks, edges.scroll + edges.view);
  assert.ok(Math.abs(edges.top - (fTop - 14000) / 350 * edges.h) <= 2);
  assert.ok(Math.abs(edges.top + edges.height - (fBottom - 14000) / 350 * edges.h) <= 2.5);
  // Dragging moves the map continuously and ends under the pointer.
  await page.mouse.move(box.x + box.width / 2, yFor(14005));
  await page.mouse.down();
  const seen = [];
  for (let f = 14010; f <= 14050; f += 8) {
    await page.mouse.move(box.x + box.width / 2, yFor(f));
    seen.push((await mapView(page)).top);
  }
  await page.mouse.up();
  assert.ok(seen.every((v, i) => !i || v > seen[i - 1]), JSON.stringify(seen));
  assert.ok(await centred(pileCall("K", 124)), "drag did not end on 14050");
  // Keyboard: Home, End, and a screen at a time.
  await strip.focus();
  await page.keyboard.press("Home");
  await page.waitForFunction(() => document.querySelector(".bm-vscroll").scrollTop === 0);
  await page.keyboard.press("ArrowDown");
  await page.waitForFunction(() => { const p = document.querySelector(".bm-vscroll"); return Math.abs(p.scrollTop - p.clientHeight) <= 1; });
  await page.keyboard.press("End");
  await page.waitForFunction(() => { const p = document.querySelector(".bm-vscroll"); return p.scrollTop >= p.scrollHeight - p.clientHeight - 1; });
  // Density: darker under the CW pile than over an empty stretch; redraws on chip change.
  const alphaAt = f => page.evaluate(f => {
    const c = document.querySelector(".bm-overview canvas"), y = Math.floor((f - 14000) / 350 * c.height);
    return c.getContext("2d").getImageData(Math.floor(c.width / 2), y, 1, 1).data[3];
  }, f);
  assert.ok(await alphaAt(14030) > await alphaAt(14250));
  await setMapChip(page, "CW", false);
  await page.waitForFunction(() => {
    const c = document.querySelector(".bm-overview canvas"), y = Math.floor(30 / 350 * c.height);
    return c.getContext("2d").getImageData(Math.floor(c.width / 2), y, 1, 1).data[3] === 0;
  });
  // The canvas is backed at device resolution.
  const backing = await page.evaluate(() => {
    const s = document.querySelector(".bm-overview"), c = s.querySelector("canvas");
    return [c.width, Math.round(s.clientWidth * devicePixelRatio)];
  });
  assert.equal(backing[0], backing[1]);
  // At Large text the backing still matches the drawn size, not more.
  await page.evaluate(() => setPrefs({ textSize: "large" }));
  await page.waitForFunction(() => {
    const c = document.querySelector(".bm-overview canvas"), r = c.getBoundingClientRect();
    return Math.abs(c.width - r.width * devicePixelRatio) <= 1 && Math.abs(c.height - r.height * devicePixelRatio) <= 1;
  });
  await page.evaluate(() => setPrefs({ textSize: "normal" }));
  // Reduced motion: a click jumps instantly.
  await setMapChip(page, "CW", true);
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor({ state: "attached" });
  // A click that wobbles under 3 px still glides rather than jumping.
  const strip2 = await strip.boundingBox();
  const y2 = strip2.y + (14200 - 14000) / 350 * strip2.height;
  const t0 = (await mapView(page)).top;
  await page.mouse.move(strip2.x + strip2.width / 2, y2);
  await page.mouse.down();
  await page.mouse.move(strip2.x + strip2.width / 2, y2 + 2);
  await page.mouse.up();
  const mid = (await mapView(page)).top;
  await page.waitForTimeout(650);
  const end = (await mapView(page)).top;
  assert.ok(Math.abs(mid - t0) < Math.abs(end - t0) - 20, JSON.stringify({ t0, mid, end }));
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.mouse.click(box.x + box.width / 2, yFor(14040));
  assert.ok(await centred(pileCall("K", 99)), "reduced-motion click did not land on 14040");
});

test("overview strip drags the map on a phone and blocks page panning", async t => {
  const page = await repeatPage(t, 390);
  await feedReports(page, pile("K", "20m", 14000.5, .4, 150, "CW"));
  await bandTile(page, "20m").click();
  // Phones show one band pane at a time (ADR-0442).
  await page.getByRole("radio", { name: "Bandmap", exact: true }).click();
  await page.locator('.bm-vspot[data-call="K0AA"]').waitFor();
  await page.waitForTimeout(650);
  assert.equal(await page.locator(".bm-overview").evaluate(el => getComputedStyle(el).touchAction), "none");
  const box = await page.locator(".bm-overview").boundingBox();
  const before = await page.evaluate(() => ({ map: document.querySelector(".bm-vscroll").scrollTop, page: scrollY }));
  await page.locator(".bm-overview").evaluate((el, { x, y0, y1 }) => {
    const ev = (type, y) => el.dispatchEvent(new PointerEvent(type, { bubbles: true, cancelable: true, pointerId: 7, pointerType: "touch", isPrimary: true, button: 0, clientX: x, clientY: y }));
    ev("pointerdown", y0);
    for (let i = 1; i <= 5; i++) ev("pointermove", y0 + (y1 - y0) * i / 5);
    ev("pointerup", y1);
  }, { x: box.x + box.width / 2, y0: box.y + 4, y1: box.y + box.height * .15 });
  await page.waitForTimeout(100);
  const after = await page.evaluate(() => ({ map: document.querySelector(".bm-vscroll").scrollTop, page: scrollY }));
  // Synthetic pointer events never pan the page, so touch-action above is
  // what keeps a real finger on the strip from scrolling the page.
  assert.ok(after.map > before.map + 100, JSON.stringify({ before, after }));
});

test("bandmap rows are unboxed, one line for four-letter modes, and fit worst-case readings", async t => {
  const page = await repeatPage(t, 1400);
  const errors = [];
  page.on("pageerror", e => errors.push(String(e)));
  await feedReports(page, [
    mapReport("VP2MXYZ", "20m", 14025, { mode: "CW" }), mapReport("VP2MRTY", "20m", 14085, { mode: "RTTY" }),
    mapReport("W1UNK", "20m", 14090, { mode: "UNKNOWN" }), mapReport("W1MSK", "20m", 14095, { mode: "MSK144" }),
    ["W1SPL", "20m", "CW", 1000, false, [], { freq: 14030, comment: "UP 2", path: "HIGH" }],
  ]);
  await bandTile(page, "20m").click();
  await setMapChip(page, "RTTY", true);
  await setMapChip(page, "Digi", true);
  await page.evaluate(() => { cluster.cfg.settings.grid = "EN61"; cluster.changed(); });
  await page.locator('.bm-vspot[data-call="W1MSK"] .bm-vaz').waitFor();
  const heights = () => page.locator(".bm-vspot").evaluateAll(els => Object.fromEntries(els.map(el => [el.dataset.call, el.offsetHeight])));
  assert.deepEqual(await heights(), { VP2MXYZ: 20, W1SPL: 38, VP2MRTY: 20, W1UNK: 20, W1MSK: 38 });
  // Worst case: split + bearing + ranked club + ear + solar + path.
  await page.evaluate(() => {
    for (const s of cluster.sample) if (s.dxCall === "W1SPL") { s.clubRank = 7; s.clubScope = "world"; }
    cluster.realWhoView = cluster.whoView;
    cluster.whoView = () => ({ bands: new Map([["20m", { byAdif: new Map([[291, 3]]), total: 3 }]]), labels: { 291: "K" }, windowMin: 10, countries: 1 });
  });
  await setMapChip(page, "Digi", false);
  await setMapChip(page, "Digi", true);
  await page.locator('.bm-vspot[data-call="W1SPL"] .ear-mark').waitFor();
  const fits = () => page.locator(".bm-vspot").evaluateAll(els => els.every(el => {
    const r = el.getBoundingClientRect();
    return [...el.querySelectorAll("*")].every(c => { const b = c.getBoundingClientRect(); return !b.height || b.top >= r.top - .5 && b.bottom <= r.bottom + .5; });
  }));
  for (const [width, theme, contrast, text] of [[1400, "light", "normal", "normal"], [1024, "dark", "normal", "normal"],
    [1400, "light", "high", "normal"], [761, "light", "normal", "large"]]) {
    await page.setViewportSize({ width, height: 800 });
    await page.evaluate(p => setPrefs(p), { theme, contrast, textSize: text });
    await page.waitForTimeout(150);
    assert.ok(await fits(), `${width} ${theme} ${contrast} ${text} ` + JSON.stringify(await page.locator(".bm-vspot").evaluateAll(els => els.map(el => {
      const r = el.getBoundingClientRect();
      return [el.dataset.call, r.top, r.bottom, [...el.querySelectorAll("*")].map(c => { const b = c.getBoundingClientRect(); return b.height && (b.top < r.top - .5 || b.bottom > r.bottom + .5) ? c.className.baseVal ?? c.className : null; }).filter(Boolean)];
    }))));
    const style = await page.locator('.bm-vspot[data-call="VP2MXYZ"]').evaluate(el => {
      const cs = getComputedStyle(el);
      // The divider is 1 CSS pixel; text size zoom reports it as a fraction.
      return [cs.borderTopWidth, cs.borderLeftWidth, cs.boxShadow, cs.backgroundImage, parseFloat(cs.borderBottomWidth) > .5, cs.borderTopLeftRadius];
    });
    assert.deepEqual(style, ["0px", "0px", "none", "none", true, "0px"], `${theme} ${contrast}`);
    assert.equal(await page.locator('.bm-vspot[data-call="VP2MRTY"]').evaluate(el => el.offsetHeight), 20);
  }
  await page.evaluate(() => { cluster.whoView = cluster.realWhoView; setPrefs({ theme: "light", contrast: "normal", textSize: "normal" }); });
  await page.setViewportSize({ width: 1400, height: 800 });
  // States are visible as full-row backgrounds; no mode colour on any row.
  const bg = call => page.locator(`.bm-vspot[data-call="${call}"]`).evaluate(el => getComputedStyle(el).backgroundColor);
  const base = await bg("VP2MXYZ");
  await page.locator('.bm-vspot[data-call="VP2MRTY"]').hover();
  await page.waitForTimeout(150);
  assert.notEqual(await bg("VP2MRTY"), base);
  await page.locator('.bm-vspot[data-call="W1UNK"]').click();
  await page.mouse.move(5, 5);
  await page.locator('.bm-vspot.sel[data-call="W1UNK"]').waitFor();
  await page.waitForTimeout(150); // the background fades in over 0.1 s
  assert.notEqual(await bg("W1UNK"), base);
  assert.match(await page.locator('.bm-vspot[data-call="W1UNK"]').evaluate(el => getComputedStyle(el).boxShadow), /inset/);
  assert.deepEqual(errors, []);
  await page.keyboard.press("Escape");
  const colours = await page.locator(".bm-vspot").evaluateAll(els => [...new Set(els.map(el => getComputedStyle(el).backgroundColor + getComputedStyle(el).borderLeftColor + getComputedStyle(el).boxShadow))]);
  assert.ok(colours.length <= 2, JSON.stringify(colours));
  // Openings cards keep their own raised style.
  assert.notEqual(await page.locator(".op-card").first().evaluate(el => getComputedStyle(el).boxShadow), "none");
  // A focused row is raised above its neighbours.
  await page.locator('.bm-vspot[data-call="VP2MXYZ"]').focus();
  await page.keyboard.press("Tab");
  await page.keyboard.press("Shift+Tab");
  assert.equal(await page.locator(".bm-vspot:focus-visible").evaluate(el => getComputedStyle(el).zIndex), "6");
});

// ------------------------------------------------ active stations (ADR-0454, ADR-0455)
const activeButton = page => page.locator(".bm-active-btn");
// Each row as call: weight, drawn strength and hidden words. All three must agree.
const rowLooks = page => page.locator(".bm-vspot").evaluateAll(els => Object.fromEntries(els.map(el => [el.dataset.call,
  [getComputedStyle(el.querySelector(".bm-vcall")).fontWeight, getComputedStyle(el).opacity, el.querySelector(".sr")?.textContent.trim() || ""].join(" ").trim()])));
const FRESH = "700 1 Active now", FADED = "400 0.82", OLD = "400 0.64";
// Move the page clock, then wait past the console's own once-a-second redraw.
async function atTime(page, ms) {
  await page.clock.setFixedTime(ms);
  await page.waitForTimeout(1200);
}

test("bandmap stations fade three and six minutes after arrival, whatever the report's own stamp says", async t => {
  const page = await repeatPage(t);
  const base = Date.UTC(2026, 11, 14, 12, 30), minute = String(BigInt(base) * 1_000_000n), arrival = base + 55000;
  await atTime(page, arrival);
  // W1MIN is stamped 12:30:00 and arrives at 12:30:55. W1SEC has full seconds.
  await feedReports(page, [mapReport("W1MIN", "20m", 14010, { timeNs: minute }), mapReport("W1SEC", "20m", 14020, { age: 0 })]);
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="W1MIN"]').waitFor();
  for (const [ms, look, active] of [[0, FRESH, 2], [179000, FRESH, 2], [180000, FADED, 0], [359000, FADED, 0], [360000, OLD, 0]]) {
    await atTime(page, arrival + ms);
    assert.deepEqual(await rowLooks(page), { W1MIN: look, W1SEC: look }, String(ms));
    assert.equal(await activeButton(page).innerText(), active + " of 2 active");
  }
  // A second report with the same minute stamp restores its station. A report
  // older than the plotted one does not, however late it arrives.
  await feedReports(page, [mapReport("W1MIN", "20m", 14010, { timeNs: minute }), mapReport("W1SEC", "20m", 14020, { timeNs: minute })]);
  await atTime(page, arrival + 360000);
  assert.deepEqual(await rowLooks(page), { W1MIN: FRESH, W1SEC: OLD });
  // A hovered row is at full strength at any age.
  await page.locator('.bm-vspot[data-call="W1SEC"]').hover();
  assert.equal((await rowLooks(page)).W1SEC, "400 1");
});

test("the active button counts, filters and stays with the band view", async t => {
  const page = await repeatPage(t);
  const base = Date.UTC(2026, 11, 14, 12, 30);
  await atTime(page, base);
  await feedReports(page, pile("K", "20m", 14005, 2, 60, "CW"));
  await atTime(page, base + 200000);
  await feedReports(page, [...pile("F", "20m", 14006, 4, 30, "CW"), ["G0AA", "40m", "CW", 1000, false, germanyDX, { freq: 7010 }]]);
  await bandTile(page, "20m").click();
  const button = activeButton(page), rows = page.locator(".bm-vspot");
  await page.waitForFunction(() => document.querySelectorAll(".bm-vspot").length === 90);
  await page.waitForTimeout(700); // the landing glide
  assert.equal(await button.innerText(), "30 of 90 active");
  assert.equal(await button.getAttribute("aria-pressed"), "false");
  // The reader's row keeps its place while other rows go and come back.
  const call = pileCall("F", 12);
  await page.locator(".bm-vscroll").evaluate((el, call) => {
    el.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
    el.scrollTop = parseFloat(document.querySelector(`.bm-vspot[data-call="${call}"]`).style.top);
  }, call);
  await page.waitForTimeout(100);
  const before = await rowOffset(page, call);
  const cards = await page.locator(".op-card-top .n").allTextContents();
  const strip = () => page.locator(".bm-overview canvas").evaluate(el => el.toDataURL());
  const allStrip = await strip();
  await button.click();
  await page.waitForFunction(() => document.querySelectorAll(".bm-vspot").length === 30);
  assert.ok((await rows.evaluateAll(els => els.map(el => el.dataset.call))).every(c => c.startsWith("F")));
  assert.equal(await button.innerText(), "30 of 90 active");
  assert.equal(await button.getAttribute("aria-pressed"), "true");
  assert.ok(Math.abs(await rowOffset(page, call) - before) < 1);
  assert.deepEqual(await page.locator(".op-card-top .n").allTextContents(), cards);
  await page.waitForTimeout(100);
  assert.notEqual(await strip(), allStrip, "the overview strip shows what is plotted");
  await button.click();
  await page.waitForFunction(() => document.querySelectorAll(".bm-vspot").length === 90);
  assert.ok(Math.abs(await rowOffset(page, call) - before) < 1);
  // It stays on across bands and is off after leaving the band view.
  await button.click();
  await bandTile(page, "40m").click();
  await page.locator('.bm-vspot[data-call="G0AA"]').waitFor();
  assert.equal(await button.getAttribute("aria-pressed"), "true");
  assert.equal(await button.innerText(), "1 of 1 active");
  await atTime(page, base + 200000 + 180000);
  assert.equal(await button.innerText(), "0 of 1 active");
  assert.equal(await rows.count(), 0);
  await bandTile(page, "All").click();
  await bandTile(page, "40m").click();
  await page.locator('.bm-vspot[data-call="G0AA"]').waitFor();
  assert.equal(await button.getAttribute("aria-pressed"), "false");
  // The total follows the continent choice, as the station count did.
  await feedReports(page, [["K5USA", "40m", "CW", 0, false, usaDX, { freq: 7020 }]]);
  await page.waitForFunction(() => document.querySelector(".bm-active-btn").innerText === "1 of 2 active");
  await page.evaluate(() => set({ focusCont: "NA" }));
  await page.waitForFunction(() => document.querySelectorAll(".bm-vspot").length === 1);
  assert.equal(await button.innerText(), "1 of 1 active");
});

test("bandmap hover text counts from arrival and follows its station", async t => {
  const page = await repeatPage(t);
  const base = Date.UTC(2026, 11, 14, 12, 30);
  await atTime(page, base);
  await feedReports(page, [mapReport("W1AA", "20m", 14010, { age: 40000 }), mapReport("W1BB", "20m", 14020, { age: 0 })]);
  await bandTile(page, "20m").click();
  const row = page.locator('.bm-vspot[data-call="W1AA"]'), tip = page.locator(".bm-tooltip:not(.bm-ov-tip)");
  await row.waitFor();
  await page.waitForTimeout(700); // the landing glide closes hover text
  await row.hover();
  assert.match(await tip.innerText(), /^W1AA - 14010\.\d+ kHz · DE .* · last spotted 0 s ago/);
  for (const [ms, text] of [[59999, "59 s ago"], [60000, "1 min ago"], [119999, "1 min ago"], [179000, "2 min ago"]]) {
    await atTime(page, base + ms);
    assert.match(await tip.innerText(), new RegExp("last spotted " + text), String(ms));
  }
  // A new report of the station keeps the row, its focus and its hover text.
  await row.focus();
  await feedReports(page, [mapReport("W1AA", "20m", 14010, { age: 0 })]);
  await atTime(page, base + 179000);
  assert.match(await tip.innerText(), /last spotted 0 s ago/);
  assert.equal(await page.evaluate(() => document.activeElement.dataset.call), "W1AA");
  // Rows that change order keep the focus, whichever of them moves.
  for (const [call, freq] of [["W1BB", 14005], ["W1AA", 14100], ["W1AA", 14002], ["W1AA", 14010]]) {
    await feedReports(page, [mapReport(call, "20m", freq, { age: 0 })]);
    await atTime(page, base + 179000);
    assert.equal(await page.evaluate(() => document.activeElement.dataset.call), "W1AA", call + " to " + freq);
  }
  // Under "only active" an expiring row closes its hover text and hands
  // keyboard focus to the button. The hover text does not return with the row.
  await activeButton(page).evaluate(el => el.click());
  await row.focus();
  await row.hover();
  await tip.waitFor();
  await atTime(page, base + 179000 + 180000);
  assert.equal(await row.count(), 0);
  assert.equal(await tip.count(), 0);
  assert.ok(await activeButton(page).evaluate(el => el === document.activeElement));
  await page.mouse.move(5, 5);
  await feedReports(page, [mapReport("W1AA", "20m", 14010, { age: 0 }), ...pile("K", "20m", 14020, .5, 60, "CW")]);
  await row.waitFor();
  assert.equal(await tip.count(), 0);
  // The lowest visible row's text stays inside the window at every text size.
  for (const textSize of ["normal", "xl"]) {
    await page.evaluate(textSize => setPrefs({ textSize }), textSize);
    await page.waitForTimeout(200);
    const port = await page.locator(".bm-vscroll").boundingBox();
    await page.mouse.move(port.x + port.width / 2, Math.min(port.y + port.height, 700) - 6);
    await tip.waitFor();
    const box = await tip.boundingBox();
    assert.ok(box.y >= 0 && box.y + box.height <= 700, textSize + " " + JSON.stringify(box));
    await page.mouse.move(5, 5);
  }
});

test("scrolling a crowded active map never moves focus to the button", async t => {
  const page = await repeatPage(t);
  await feedReports(page, ["K", "W"].flatMap((p, i) => pile(p, "20m", 14005 + i * 100, .4, 240, "CW")));
  await bandTile(page, "20m").click();
  await activeButton(page).click();
  await page.waitForFunction(() => document.querySelector(".bm-active-btn").innerText === "480 of 480 active");
  await page.waitForTimeout(700); // the landing glide
  await page.locator(".bm-vspot").first().focus();
  await page.locator(".bm-vscroll").evaluate(el => { el.scrollTop = el.scrollHeight; });
  await page.waitForFunction(() => !document.querySelector('.bm-vspot[data-call="K0AA"]'));
  await page.waitForTimeout(200);
  assert.equal(await activeButton(page).evaluate(el => el === document.activeElement), false);
});

test("the bandmap header never clips its button and shows the range only where it fits", async t => {
  const page = await repeatPage(t, 1400);
  await feedReports(page, [
    mapReport("VP2MXYZ", "20m", 14025, { mode: "CW" }),
    ["W1SPL", "20m", "CW", 1000, false, [], { freq: 14030, comment: "UP 2" }],
    ...pile("K", "20m", 14040, .5, 118, "CW"),
    ["W2VHF", "2m", "CW", 1000, false, [], { freq: 144050 }],
  ]);
  await page.evaluate(() => {
    cluster.cfg.settings.grid = "EN61";
    for (const s of cluster.sample) if (s.dxCall === "W1SPL") { s.clubRank = 7; s.clubScope = "world"; }
    cluster.whoView = () => ({ bands: new Map([["20m", { byAdif: new Map([[291, 3]]), total: 3 }]]), labels: { 291: "K" }, windowMin: 10, countries: 1 });
    cluster.changed();
  });
  await bandTile(page, "20m").click();
  await page.locator('.bm-vspot[data-call="W1SPL"] .ear-mark').waitFor();
  const look = () => page.evaluate(() => {
    const box = el => el.getBoundingClientRect();
    const clipped = [...document.querySelectorAll(".bm-vcall")].some(el => el.scrollWidth > el.clientWidth);
    const top = document.querySelector(".bm-rtop"), r = box(top), h2 = box(top.children[0]), button = box(top.children[1]), slot = box(top.children[2]), range = box(top.children[2].lastElementChild);
    return { clipped, wrapped: button.top >= h2.bottom - 1, whole: button.right <= r.right + 1 && top.children[1].scrollWidth <= top.children[1].clientWidth + 1 && top.children[0].scrollWidth <= top.children[0].clientWidth + 1,
      range: range.bottom <= slot.bottom + 1 && range.left >= slot.left - 1 && range.right <= slot.right + 1 ? "shown" : range.top >= slot.bottom - 1 ? "hidden" : "cut" };
  });
  await page.evaluate(() => choosePhonePane("bandmap"));
  const seen = {};
  for (const [name, width, prefs, cont, wraps] of [["wide", 1400, {}, ""], ["wide-cont", 1400, {}, "NA"], ["narrow", 1024, {}, ""], ["narrow-cont", 1024, {}, "NA"],
    ["large", 1400, { textSize: "xl" }, ""], ["phone", 360, { phonePane: "bandmap" }, ""], ["phone-cont", 360, {}, "NA"],
    ["tiny", 320, {}, ""], ["tiny-worst", 320, { textSize: "xl" }, "NA", true]]) {
    await page.setViewportSize({ width, height: 800 });
    await page.evaluate(({ prefs, cont }) => { setPrefs({ textSize: "normal", ...prefs }); set({ focusCont: cont }); }, { prefs, cont });
    await page.waitForTimeout(200);
    const got = await look(), detail = name + " " + JSON.stringify(got);
    seen[name] = got.range;
    assert.ok(got.whole && got.range !== "cut", detail);
    if (!wraps) assert.ok(!got.wrapped && !got.clipped, detail);
  }
  assert.equal(seen.wide, "shown");
  // Around the width where the button just fits, the range never takes a line.
  await page.evaluate(() => { setPrefs({ textSize: "xl" }); set({ focusCont: "NA" }); });
  for (let width = 340; width <= 400; width += 3) {
    await page.setViewportSize({ width, height: 800 });
    const [head, button] = await page.locator(".bm-rtop").evaluate(el => [el, el.children[1]].map(e => { const r = e.getBoundingClientRect(); return [r.top, r.bottom]; }));
    assert.ok(head[1] - button[1] < 6, "empty header line at " + width);
  }
  assert.equal(seen["narrow-cont"], "hidden");
  await page.setViewportSize({ width: 1024, height: 800 });
  await page.evaluate(() => { setPrefs({ textSize: "normal" }); set({ focusCont: "" }); });
  await bandTile(page, "2m").click();
  await page.locator('.bm-vspot[data-call="W2VHF"]').waitFor();
  const vhf = await look();
  assert.ok(vhf.whole && !vhf.wrapped && vhf.range !== "cut", JSON.stringify(vhf));
  assert.match(await page.locator(".bm-rtop h2").getAttribute("title"), /^\d+–\d+ kHz$/);
});

test("rolling repeats use receipt time through delays, exact timeout and new activity", async t => {
  const page = await repeatPage(t);
  const base = Date.UTC(2026, 11, 14, 12, 30);
  function report(ms, second, spotter) {
    const row = repeatSpot("OK1IF", second, 10, 14060.50);
    Object.assign(row[6], { receivedAt: base + ms, spotter });
    return row;
  }
  const other = repeatSpot("W1ALT", 20);
  other[2] = "UNKNOWN";
  await feedReports(page, [report(0, 500, "LZ5DI"), other]);
  await expectGroups(page, ["W1ALT", "OK1IF"]);
  const times = page.locator(".stream .c-time");
  assert.equal(await times.first().getAttribute("title"), new Date(1800000020000).toUTCString());
  assert.equal(await times.last().getAttribute("title"), new Date(base).toUTCString());
  await feedReports(page, [report(45000, 90, "GI4DOH"), report(75000, 3, "RK3TD"), report(135000, 2, "RK3TD")]);
  await expectGroups(page, ["OK1IF×3", "W1ALT"]);
  assert.equal(await times.first().getAttribute("title"), new Date(base + 135000).toUTCString());
  await feedReports(page, [report(195001, 4, "RK3TD")]);
  await expectGroups(page, ["OK1IF", "OK1IF×3", "W1ALT"]);
  // Only the last member of the older group survives the 250-report cap.
  await feedReports(page, Array.from({ length: 248 }, () => repeatSpot("K1BUSY", 10)));
  await expectGroups(page, ["K1BUSY×1", "OK1IF", "OK1IF"]);
  assert.equal(await times.last().getAttribute("title"), new Date(base + 135000).toUTCString());
});

test("rolling repeats apply mode-specific total spans at table precision", async t => {
  const page = await repeatPage(t);
  const rows = [], expected = [];
  for (const [mode, hz] of [["CW", 250], ["RTTY", 250], ["USB", 500], ["LSB", 500], ["FT8", 100]]) {
    const call = "W" + expected.length + "DX";
    for (const delta of [0, hz, hz + 10]) {
      const row = repeatSpot(call, 0, 10, 14025 + delta / 1000);
      row[2] = mode;
      rows.push(row);
    }
    expected.unshift(call, call + "×1");
  }
  await feedReports(page, rows);
  await expectGroups(page, expected);
  for (const [i, mode] of ["FT8", "LSB", "USB", "RTTY", "CW"].entries()) {
    assert.equal(await page.locator(".repeat-summary .c-mode").nth(i).textContent(), mode);
  }
});

test("rolling repeats keep mixed reports, latest details and visible human comments", async t => {
  const page = await repeatPage(t);
  const first = repeatSpot("W2QXR", 80, 45, 14048);
  Object.assign(first[6], { spotter: "W1NT", conf: "V", path: "MEDIUM" });
  const bestPath = repeatSpot("W2QXR", 50, 15, 14048.02);
  Object.assign(bestPath[6], { spotter: "I7JW", conf: "P", path: "HIGH" });
  const last = repeatSpot("W2QXR", 1, null, 14048.13);
  const comment = "Working split " + "up".repeat(50);
  Object.assign(last[6], { human: true, spotter: "W5ZN", comment, conf: "S", path: "MEDIUM" });
  await feedReports(page, [first, bestPath, repeatSpot("K1BBB", 2), last]);
  await expectGroups(page, ["W2QXR×3", "K1BBB"]);
  const summary = page.locator(".repeat-summary");
  assert.equal(await summary.locator(".c-freq").textContent(), "14048.13");
  assert.equal(await summary.locator(".c-de .mono").first().textContent(), "W5ZN");
  assert.equal(await summary.locator(".c-conf").textContent(), "V");
  assert.equal(await summary.locator(".c-rep").textContent(), "45");
  assert.match(await summary.locator(".c-rep").getAttribute("title"), /W1NT/);
  assert.match(await summary.locator(".c-path .p-high").getAttribute("title"), /I7JW/);
  await summary.locator(".repeat-count").click();
  for (const width of [1280, 320]) {
    await page.setViewportSize({ width, height: 700 });
    const note = page.locator(".repeat-members").getByText(comment, { exact: true });
    await note.waitFor();
    assert.ok(await note.evaluate(el => el.scrollWidth <= el.clientWidth && el.scrollHeight <= el.clientHeight &&
      el.getBoundingClientRect().bottom <= el.parentElement.nextElementSibling.getBoundingClientRect().top));
  }
  await summary.locator(".repeat-dx").click();
  await page.getByRole("dialog", { name: "Spot details for W2QXR" }).waitFor();
  assert.deepEqual(await page.evaluate(() => [S.selSpot.freq, S.selSpot.comment]), [14048.13, comment]);
});

test("rolling repeats keep a pressed call targeted during promotions", async t => {
  for (const reduced of [false, true]) {
    const page = await repeatPage(t);
    if (reduced) await page.emulateMedia({ reducedMotion: "reduce" });
    const calls = ["W1OLD", "W2MID", "W3NEW"];
    await feedReports(page, calls.flatMap(call => [repeatSpot(call, 0), repeatSpot(call, 1)]));
    await expectGroups(page, ["W3NEW×1", "W2MID×1", "W1OLD×1"]);
    const box = await page.locator(".repeat-dx").nth(1).boundingBox();
    await page.mouse.move(box.x + 8, box.y + box.height / 2);
    await page.mouse.down();
    const promoted = reduced ? "W1OLD" : "W2MID";
    await feedReports(page, [repeatSpot(promoted, 3, 10, 14025.20)]);
    await page.waitForTimeout(550);
    await page.mouse.up();
    await page.getByRole("dialog", { name: "Spot details for W2MID" }).waitFor();
    assert.equal(await page.evaluate(() => S.selSpot.freq), 14025);
    await page.waitForFunction(call => document.querySelector(".repeat-dx").textContent === call, promoted);
  }
});

test("rolling repeats update order, summary and expansion across the report cap", async t => {
  const page = await repeatPage(t);
  const a = (sec, snr) => repeatSpot("K1AAA", sec, snr);
  const batch = [a(0, 45), repeatSpot("K1OLD", 1), repeatSpot("K1BBB", 2), a(59, 22), a(60, 11),
    ...Array.from({ length: 245 }, () => repeatSpot("K1FFF", 60))];
  const rollover = [repeatSpot("K1FFF", 60), repeatSpot("K1AAA", 60, 33, 14025, 1n)];
  const final = ["K1AAA×1", "K1FFF×1", "K1BBB"];
  await feedReports(page, batch.slice(0, 3));
  await expectGroups(page, ["K1BBB", "K1OLD", "K1AAA"]);
  await feedReports(page, batch.slice(3));
  await expectGroups(page, ["K1FFF×1", "K1AAA×1", "K1BBB", "K1OLD"]);
  const group = page.locator(".repeat-group").filter({ hasText: "K1AAA" });
  const summary = group.locator(".repeat-summary");
  assert.equal(await summary.locator(".c-rep").textContent(), "45");
  await summary.locator(".repeat-count").click();
  await group.locator(".repeat-member").nth(2).waitFor();
  await feedReports(page, rollover);
  await expectGroups(page, final);
  assert.equal(await summary.locator(".c-rep").textContent(), "33");
  assert.equal(await group.locator(".repeat-member").count(), 3);
  assert.equal(await summary.locator(".repeat-count").getAttribute("aria-expanded"), "true");
  assert.equal(await group.locator(".repeat-member .c-time").first().getAttribute("title"), new Date(1800000060000).toUTCString());

  // Same wire sequence in a single flush, before the first rendered group.
  const narrow = await repeatPage(t, 320);
  await feedReports(narrow, [...batch, ...rollover]);
  await expectGroups(narrow, final);
});

test("rolling repeats survive a busy stream and release inactive groups", async t => {
  const page = await repeatPage(t);
  const stations = Array.from({ length: 24 }, (_, i) => "K" + i + "DX");
  const order = stations.slice().reverse();
  await feedReports(page, stations.map(call => repeatSpot(call, 0)));
  await expectGroups(page, order);
  // 8 batches of 240 reports roll both the 250-row display and the 1500-report source.
  let extra = new Set(stations.slice(-10));
  for (let batch = 1; batch <= 8; batch++) {
    const reports = Array.from({ length: 240 }, (_, i) => repeatSpot(stations[(i + batch) % 24], batch));
    await feedReports(page, reports);
    // Ten reports per station plus the previous batch's ten surviving reports.
    const latest = reports.slice(-24).reverse().map(([call]) => call);
    await expectGroups(page, latest.map(call => call + "×1"));
    const labels = await page.locator(".repeat-count").evaluateAll(els => els.map(e => e.title));
    assert.deepEqual(labels, latest.map(call => "Expand " + call + ", 1 spotter, " + (extra.has(call) ? 11 : 10) + " reports"));
    extra = new Set(reports.slice(-10).map(([call]) => call));
  }
  await feedReports(page, Array.from({ length: 250 }, () => repeatSpot("K1FFF", 10)));
  await expectGroups(page, ["K1FFF×1"]);
  await feedReports(page, [repeatSpot("K0DX", 11)]);
  await expectGroups(page, ["K0DX", "K1FFF×1"]);
});

test("rolling repeats keep the first anchor across a full source rollover in one paint", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [repeatSpot("K1AAA", 0), repeatSpot("K1BBB", 1)]);
  await expectGroups(page, ["K1BBB", "K1AAA"]);
  // A's first repeat arrives before its anchor falls out of the 1500-report
  // stream. The original low frequency must still limit later drift.
  await feedReports(page, Array.from({ length: 1499 }, (_, i) =>
    repeatSpot(i % 2 ? "K1BBB" : "K1AAA", 2 + Math.floor(i / 26), 10, 14025.20)));
  await expectGroups(page, ["K1AAA×1", "K1BBB×1"]);
  await feedReports(page, [repeatSpot("K1AAA", 61, 10, 14025.26)]);
  await expectGroups(page, ["K1AAA", "K1AAA×1", "K1BBB×1"]);
});

test("rolling repeats expire across excluded traffic before a new report arrives", async t => {
  const page = await repeatPage(t);
  const excluded = mapReport("W1ALT", "40m", 7025);
  await feedReports(page, [repeatSpot("K1AAA", 0), excluded, repeatSpot("K1BBB", 1)]);
  await bandTile(page, "20m").click();
  await page.locator(".bm-vscroll").waitFor();
  await expectGroups(page, ["K1BBB", "K1AAA"]);
  // Excluded reports evict the old A before a matching A arrives in the same paint.
  const otherBand = Array(1498).fill(excluded);
  await feedReports(page, [...otherBand, repeatSpot("K1AAA", 59)]);
  await expectGroups(page, ["K1AAA", "K1BBB"]);
  await feedReports(page, [repeatSpot("K1AAA", 61)]);
  await expectGroups(page, ["K1AAA×1"]);
});

test("rolling repeats promote confidence independently of the strongest report", async t => {
  const page = await repeatPage(t);
  const report = (second, conf, snr) => {
    const row = repeatSpot("K1AAA", second, snr);
    row[6].conf = conf;
    row[6].spotter = "W" + second + "DX";
    return row;
  };
  await feedReports(page, [report(0, "?", 45), repeatSpot("K1BBB", 1)]);
  await expectGroups(page, ["K1BBB", "K1AAA"]);
  const row = page.locator(summaryRows + "[data-call=K1AAA]");
  const badge = row.locator(".c-conf .conf");
  assert.equal(await badge.textContent(), "?");
  for (const [second, conf, count] of [[5, "S", 2], [30, "P", 3], [60, "V", 4]]) {
    await feedReports(page, [report(second, conf, 10)]);
    await expectGroups(page, ["K1AAA×" + count, "K1BBB"]);
    assert.equal(await badge.textContent(), conf);
    assert.ok((await badge.getAttribute("title")).endsWith("W" + second + "DX"));
    assert.equal(await row.locator(".c-rep").textContent(), "45");
  }
  // A delayed, lower-confidence report must not downgrade the verified group.
  await feedReports(page, [report(55, "S", 50), report(61, "P", 17)]);
  await expectGroups(page, ["K1AAA×6", "K1BBB"]);
  assert.equal(await badge.textContent(), "V");
  assert.equal(await row.locator(".c-rep").textContent(), "50");
});

test("rolling repeats rebuild when a filter preview rejects a previously grouped call", async t => {
  const page = await repeatPage(t);
  await feedReports(page, [repeatSpot("K1AAA", 0), repeatSpot("K1BBB", 2), repeatSpot("K1AAA", 4)]);
  await expectGroups(page, ["K1AAA×1", "K1BBB"]);
  await page.evaluate(() => addCard("reject", "DXCALL=K1AAA"));
  await expectGroups(page, ["K1AAA", "K1BBB", "K1AAA"]);
  assert.equal(await page.locator(".stream .row.hidden").count(), 2);
  await page.evaluate(() => discardDraft());
  await expectGroups(page, ["K1AAA×1", "K1BBB"]);
});

test("rolling repeats resume with a single surviving member after a paused rollover", async t => {
  const page = await repeatPage(t);
  const stations = Array.from({ length: 30 }, (_, i) => "W" + i + "DX");
  const order = stations.slice().reverse();
  await feedReports(page, [repeatSpot("K1AAA", 0), ...stations.map(call => repeatSpot(call, 1))]);
  await expectGroups(page, [...order, "K1AAA"]);
  await page.locator(".spot-scroll").evaluate(el => { el.scrollTop = 180; });
  await page.waitForFunction(() => S.freezeId > 0);
  await feedReports(page, [...Array.from({ length: 219 }, () => repeatSpot("K1FFF", 2)), repeatSpot("K1AAA", 59)]);
  await button(page, "220 newer spots").waitFor();
  await expectGroups(page, [...order, "K1AAA"]);
  await button(page, "220 newer spots").click();
  await expectGroups(page, ["K1AAA", "K1FFF×1", ...order]);
  await feedReports(page, [repeatSpot("K1AAA", 61)]);
  await expectGroups(page, ["K1AAA×1", "K1FFF×1", ...order.slice(0, -1)]);
});

test("rolling repeats respect delayed reports, QSY, new modes, search and ungrouped order", async t => {
  const page = await repeatPage(t);
  const a = freq => repeatSpot("K1AAA", 1, 10, freq);
  await feedReports(page, [a(14025), a(14025.40), repeatSpot("K1BBB", 2), a(14025)]);
  await expectGroups(page, ["K1AAA×1", "K1BBB", "K1AAA"]);
  // Both groups fit. The newer group wins even though the older one just moved up.
  await feedReports(page, [a(14025.20)]);
  await expectGroups(page, ["K1AAA×1", "K1AAA×1", "K1BBB"]);
  await page.locator(".repeat-count").first().click();
  assert.equal(await page.locator(".repeat-member .c-freq").last().textContent(), "14025.40");
  const otherMode = a(14025);
  otherMode[2] = "RTTY";
  await feedReports(page, [otherMode]);
  await expectGroups(page, ["K1AAA", "K1AAA×1", "K1AAA×1", "K1BBB"]);
  await page.evaluate(() => set({ search: "K1BBB" }));
  await expectGroups(page, ["K1BBB"]);
  await page.evaluate(() => set({ search: "" }));
  await expectGroups(page, ["K1AAA", "K1AAA×1", "K1AAA×1", "K1BBB"]);
  await page.getByRole("switch", { name: "Group repeats" }).click();
  await expectGroups(page, ["K1AAA", "K1AAA", "K1AAA", "K1BBB", "K1AAA", "K1AAA"]);
});

test("rolling repeats accumulate while scrolled and resume in arrival order", async t => {
  const page = await repeatPage(t);
  const calls = Array.from({ length: 32 }, (_, i) => "W" + i + "DX");
  await feedReports(page, calls.map((call, i) => repeatSpot(call, i)));
  const order = calls.slice().reverse();
  await expectGroups(page, order);
  await page.locator(".spot-scroll").evaluate(el => { el.scrollTop = 200; });
  await page.waitForFunction(() => S.freezeId > 0);
  await feedReports(page, [repeatSpot("W0DX", 45), repeatSpot("K1NEW", 46)]);
  await button(page, "2 newer spots").waitFor();
  await expectGroups(page, order);
  await button(page, "2 newer spots").click();
  await expectGroups(page, ["K1NEW", "W0DX×1", ...order.slice(0, -1)]);
  await page.locator(".spot-scroll").evaluate(el => { el.scrollTop = 210; });
  await page.waitForFunction(() => S.freezeId > 0);
  await page.evaluate(() => cluster.emit("reset"));
  await feedReports(page, [repeatSpot("K1NEW", 47), repeatSpot("W0DX", 48)]);
  await expectGroups(page, ["W0DX", "K1NEW"]);
});

test("grouped and individual DX calls share a left edge", async t => {
  const page = await editor(t, { rules: [] });
  await button(page, "Close filters").click();
  await feedReports(page, ["K7JH", "K7JH", "DL8NBM", "DL8NBM", "I2IOJ"].map(
    (call, i) => [call, "80m", "CW", 5000 - i * 500, false, [], { human: false }]));
  await expectGroups(page, ["I2IOJ", "DL8NBM×1", "K7JH×1"]);
  for (const width of [1280, 320]) {
    await page.setViewportSize({ width, height: 800 });
    const calls = await page.locator(".row .c-dx :is(b, .repeat-dx)").evaluateAll(async nodes => {
      await document.fonts.ready;
      return nodes.map(node => {
        const range = document.createRange();
        range.selectNodeContents(node);
        return { grouped: node.matches(".repeat-dx"), left: range.getBoundingClientRect().left };
      });
    });
    assert.equal(calls.length, 3);
    assert.equal(calls.filter(c => c.grouped).length, 2);
    assert.ok(calls.every(c => Math.abs(c.left - calls[0].left) < 1), JSON.stringify(calls));
  }
});

test("operational text stays uniform across densities, map labels and Openings", async t => {
  const page = await editor(t, { rules: [] });
  await button(page, "Close filters").click();
  // Split tags are part of the optional Comment column.
  await page.evaluate(() => setPrefs({ colShow: { cmt: true } }));
  await feedReports(page, [
    ["W1ABC", "20m", "CW", 800, false, [], { freq: 14025, path: "HIGH", comment: "UP 2", snr: 18 }],
    mapReport("K1XYZ", "20m", 14025.1, { mode: "CW" }),
    mapReport("VE3XYZ", "20m", 14350, { mode: "USB" }),
  ]);
  await bandTile(page, "20m").click();
  await page.locator(".bm-vsplit").waitFor();
  // Each selector needs a shown match (a box and not visibility: hidden), so
  // a hidden phone pane cannot pass.
  const checkSizes = async selectors => {
    const mismatches = await page.evaluate(list => list.filter(selector => {
      const items = [...document.querySelectorAll(selector)];
      const shown = el => { const r = el.getBoundingClientRect(); return r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== "hidden"; };
      return !items.some(shown) || items.some(el => getComputedStyle(el).fontSize !== "14px");
    }), selectors.split(", "));
    assert.deepEqual(mismatches, []);
  };
  const spotText = ".bt .bc, .bt-rate, .c-dx b, .c-freq, .freq-dec";
  // Columns that can step aside (ADR-0449) are checked wherever they show.
  const fitted = { time: ".c-time", mode: ".row .mode", where: ".c-where .ent", rep: ".c-rep .mono", cmt: ".split-tag" };
  const fittedText = async () => (await page.locator(".stream .th").evaluateAll(heads => heads.map(h => h.dataset.column)))
    .filter(k => fitted[k]).map(k => fitted[k]);
  const mapText = ".bm-vcall, .bm-vtick, .bm-vmode, .bm-vsplit";
  const railText = ".op-card .n, .op-tag";
  const phonePane = async (name, pane) => {
    await page.getByRole("radio", { name, exact: true }).click();
    await page.waitForFunction(pane => getComputedStyle(document.querySelector(".band-panes > ." + pane)).visibility === "visible", pane);
  };
  for (const [width, density, height] of [[1440, "comfortable", 44], [960, "compact", 32], [1280, "small", 28], [320, "compact", null]]) {
    await page.setViewportSize({ width, height: 900 });
    await page.evaluate(d => setPrefs({ density: d === "small" ? "comfortable" : d, smallSpotRows: d === "small" }), density);
    if (height) await page.waitForFunction(h => document.querySelector(".stream .row").offsetHeight === h, height);
    if (width > 760) await checkSizes([spotText, railText, mapText, ...await fittedText()].join(", "));
    else {
      // Phones show one band pane at a time (ADR-0442).
      await checkSizes([spotText, fitted.time, fitted.mode, fitted.where].join(", "));
      await phonePane("Openings", "op-rail");
      await checkSizes(railText);
      await phonePane("Bandmap", "bm-rail");
      await checkSizes(mapText);
    }
    const bounds = await page.locator(".bm-vspot").evaluateAll(items => items.map(el => {
      const rect = el.getBoundingClientRect();
      return [rect.top, rect.bottom, el.scrollWidth <= el.clientWidth + 1];
    }));
    assert.equal(bounds.length, 3);
    assert.ok(bounds.every(([top, , fits], i) => fits && (!i || bounds[i-1][1] <= top)));
  }
  // Every column shows on a wide window with all bands.
  await page.setViewportSize({ width: 1920, height: 900 });
  await bandTile(page, "All").click();
  await page.locator(".th-cmt").waitFor();
  for (const density of ["comfortable", "compact", "small"]) {
    await page.evaluate(d => setPrefs({ density: d === "small" ? "comfortable" : d, smallSpotRows: d === "small" }), density);
    await page.waitForFunction(h => document.querySelector(".stream .row").offsetHeight === h, { comfortable: 44, compact: 32, small: 28 }[density]);
    assert.deepEqual((await fittedText()).sort(), Object.values(fitted).sort());
    await checkSizes([spotText, ...Object.values(fitted)].join(", "));
  }
  await openOpenings(page);
  await page.locator(".cell .op-tag").first().waitFor();
  await checkSizes(".cell .n, .cell .op-tag, .op-band-btn");
});

test("header signal dot color-codes connection state, removes the node pill, and opens login", async t => {
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.goto(site);
  await page.evaluate(() => set({ connectOpen: false }));

  const brandBtn = page.locator(".topbar .brand-btn");
  const dot = brandBtn.locator(".brand-status");
  const statusFill = async () => {
    assert.ok(await dot.isVisible());
    assert.equal(await brandBtn.locator("path").getAttribute("stroke"), "#4de6c4");
    return dot.getAttribute("fill");
  };

  await brandBtn.waitFor({ state: "visible" });
  assert.equal(await page.locator(".topbar .node").count(), 0);
  assert.equal(await page.locator(".topbar .spark").count(), 0);
  assert.equal(await statusFill(), "#ffffff");
  assert.equal(await brandBtn.evaluate(el => el.classList.contains("conn-off")), true);
  assert.match(await brandBtn.getAttribute("aria-label"), /Not connected/);
  assert.equal(await page.locator(".bname .byline").textContent(), "by N2WQ");
  assert.equal(await page.locator(".bandstrip .bt.all .bt-rate").count(), 0);

  for (const phase of ["connecting", "login", "negotiating"]) {
    await page.evaluate(p => { cluster.mode = "live"; cluster.setPhase(p); }, phase);
    await page.locator(".topbar .brand-btn.conn-connecting").waitFor();
    assert.equal(await statusFill(), "#ffda67");
    assert.match(await brandBtn.getAttribute("aria-label"), /Connecting/);
  }

  await page.evaluate(() => { cluster.mode = "live"; cluster.setPhase("live"); });
  await page.locator(".topbar .brand-btn.conn-live").waitFor();
  assert.equal(await statusFill(), "#176337");
  assert.equal(await dot.getAttribute("stroke"), "#ffffff");
  assert.match(await brandBtn.getAttribute("aria-label"), /Connected/);
  assert.equal(await page.locator(".bandstrip .bt.all .bt-rate").textContent(), "0/m");

  // Live session with delivery paused stays green (still connected).
  await page.evaluate(() => { cluster.pausedUntil = Date.now() + 60_000; cluster.changed(); });
  await page.locator(".bandstrip .bt.all .bt-rate.paused").waitFor();
  assert.equal(await statusFill(), "#176337");

  // Replay is not a live connection, so it displays white and hides the live rate.
  await page.evaluate(() => { cluster.pausedUntil = 0; cluster.mode = "replay"; cluster.setPhase("replaying"); });
  await page.locator(".topbar .brand-btn.conn-off").waitFor();
  assert.equal(await statusFill(), "#ffffff");
  assert.equal(await page.locator(".bandstrip .bt.all .bt-rate").count(), 0);

  assert.match(await brandBtn.getAttribute("aria-label"), /Replaying/);
  await page.setViewportSize({ width: 320, height: 600 });
  assert.equal(await page.locator(".bwords").isVisible(), false);
  assert.equal(await statusFill(), "#ffffff");
  // Clicking the signal opens the Connect / login dialog.
  await brandBtn.click();
  await page.getByRole("dialog", { name: "Connect to GoCluster", exact: true }).waitFor();
});

// ---------------------------------------------------------------- 30,000-report buffer
const usaCW = (call, age = 1000, band = "20m") => [call, band, "CW", age, false, usaDX, { path: "MEDIUM" }];
const fill = (n, age = 1000, band = "20m") => Array.from({ length: n }, (_, i) => usaCW(`K${i % 500}FILL`, age, band));
const allSub = page => bandTile(page, "All").locator(".bt-sub");
const opLegend = page => page.locator(".op-legend > div").last();
// Stop natural time, then render; later steps advance it explicitly.
async function pauseClock(page) {
  await page.clock.pauseAt(new Date(await page.evaluate(() => Date.now()) + 1000));
  await page.clock.runFor(1000);
}

test("band-strip counts cover the whole 15-minute buffer, beyond the newest 1,500 reports", async t => {
  const page = await editor(t);
  await feedReports(page, fill(2000));
  await button(page, "Close filters").click();
  await waitForAllCount(page, 2000);
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "2000");
});

test("Openings counts and lists a station older than the newest 4,000 reports", async t => {
  const page = await editor(t);
  await feedReports(page, [tenEU("DL1AA", 120_000, 28055.6)]);
  await feedReports(page, fill(4000));
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").click();
  await expectSpotRow(page, "DL1AA", "28055.60");
  assert.match(await spotsFooter(page).textContent(), /^1 station in the last 15 minutes on 10m to Europe/);
});

test("coverage follows the latest evicted report time, not the oldest retained one", async t => {
  const page = await editor(t);
  const now = new Date("2026-12-09T12:00:00Z");
  await page.clock.setFixedTime(now);
  await button(page, "Close filters").click();
  // Evicted first: a 5-minute-old report. Retained: a later-arriving 12-minute-old one.
  await feedReports(page, [usaCW("K1EVICT", 300_000)]);
  await feedReports(page, [usaCW("K1LATE", 720_000), ...fill(29_999)]);
  assert.equal(await page.evaluate(() => cluster.sample.some(s => s.dxCall === "K1EVICT")), false);
  await allSub(page).getByText("5 min", { exact: true }).waitFor();
  assert.equal(await allSub(page).evaluate(el => getComputedStyle(el).fontSize), "14px");
  assert.match(await bandTile(page, "All").getAttribute("title"), /spots in the last 5 minutes \(browser buffer full\)/);
  assert.match(await bandTile(page, "20m").getAttribute("title"), /^20m: \d+ spots in the last 5 minutes \(browser buffer full\)$/);
  await openOpenings(page);
  // Coverage lives in the legend; the row above the grid no longer repeats it.
  await opLegend(page).getByText(/distinct stations heard in the last 5 minutes \(buffer full\)\./).waitFor();
  assert.doesNotMatch(await page.locator(".op-head").textContent(), /buffer/);
  await openingsCell(page, /^20m to North America: /).click();
  assert.match(await spotsFooter(page).textContent(), / in the last 5 minutes \(buffer full\) on 20m to North America/);
  // A reset starts a complete window again.
  await page.evaluate(() => cluster.resetData());
  await allSub(page).waitFor({ state: "detached" });
});

test("coverage ignores evictions older than 15 minutes", async t => {
  const page = await editor(t);
  const now = new Date("2026-12-09T12:00:00Z");
  await page.clock.setFixedTime(now);
  await button(page, "Close filters").click();
  await feedReports(page, [usaCW("K1STALE", 1_000_000), ...fill(30_000)]);
  await waitForAllCount(page, "30k");
  assert.equal(await allSub(page).count(), 0);
  assert.doesNotMatch(await bandTile(page, "All").getAttribute("title"), /buffer full/);
});

test("an evicted future-dated report does not pin the coverage note", async t => {
  const page = await editor(t);
  const now = new Date("2026-12-09T12:00:00Z");
  await page.clock.setFixedTime(now);
  await button(page, "Close filters").click();
  // Dated an hour ahead, it counts as evicted at the time it is dropped.
  await feedReports(page, [usaCW("K1FUTURE", -3_600_000), ...fill(30_000)]);
  assert.equal(await page.evaluate(() => cluster.sample.some(s => s.dxCall === "K1FUTURE")), false);
  await allSub(page).getByText("1 min", { exact: true }).waitFor();
  await page.clock.setFixedTime(new Date(Number(now) + 16 * 60e3));
  await allSub(page).waitFor({ state: "detached" });
});

test("the band strip and Openings decide each retained report once, and search does not re-decide", async t => {
  const page = await editor(t);
  await feedReports(page, [...fill(200), tenEU("DL1AA", 1000, 28010)]);
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").waitFor();
  await page.evaluate(() => {
    const decide = GC.decideRules;
    window.decideCalls = 0;
    GC.decideRules = (...args) => { window.decideCalls++; return decide(...args); };
  });
  const calls = () => page.evaluate(() => window.decideCalls);
  await feedReports(page, Array.from({ length: 10 }, (_, i) => tenEU(`DL${i}NEW`, 1000, 28020 + i)));
  await openingsCell(page, "10m to Europe: 11 stations. DL: Favorable, 11 stations").waitFor();
  await page.waitForTimeout(1200);
  assert.equal(await calls(), 10, "new reports are decided once across the strip and Openings");

  const search = page.getByRole("searchbox", { name: "Find a call, prefix or country", exact: true });
  await search.fill("DL1AA");
  await openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station").waitFor();
  await search.fill("");
  await openingsCell(page, "10m to Europe: 11 stations. DL: Favorable, 11 stations").waitFor();
  assert.equal(await calls(), 10, "search applies to cached decisions");

  // A replaced buffer (reset, grid change) decides again.
  const size = await page.evaluate(() => { cluster.sample = cluster.sample.slice(); notify(true); return cluster.sample.length; });
  await page.waitForFunction(n => window.decideCalls >= 10 + n, size);
  await page.waitForTimeout(1200);
  assert.equal(await calls(), 10 + size);

  // A draft keystroke during the pause re-decides nothing: counts keep the settled rules.
  const held = await page.evaluate(() => {
    const before = window.decideCalls;
    editDraft(d => { d.switches = { ...d.switches, beacon: !switchOn(d.switches, "beacon") }; });
    const dirty = isDirty(), preview = previewDraft(dirty), profile = stripProfile(preview, dirty);
    stripActivity(profile, stripBands(profile.set), Date.now());
    openingsMatches();
    const delta = window.decideCalls - before;
    discardDraft();
    return delta;
  });
  assert.equal(held, 0);

  // Cached passes reproduce decideWith for every switch setting, with and without SELF.
  const mismatches = await page.evaluate(() => {
    const base = cluster.sample.at(-1), set = workingSet().set, bad = [];
    const spots = [false, true].flatMap(beacon => [false, true].flatMap(toxic => [false, true].map(self =>
      ({ ...base, id: 1e9 + Math.random(), beacon, toxic, dxCall: self ? cluster.baseCall : base.dxCall }))));
    for (const rules of [set, null]) {
      const passes = rulePasses(rules);
      for (const beacon of [true, false, "DEFAULT"]) for (const self of [true, false, "DEFAULT"]) for (const toxic of [true, false, "DEFAULT"]) {
        const sw = { beacon, self, toxic };
        for (const s of spots) for (const allowSelf of [true, false]) {
          if (passesWith(passes, sw, s, allowSelf) !== decideWith(rules, sw, s, allowSelf).pass) bad.push({ sw, allowSelf, s: [s.beacon, s.toxic, s.dxCall] });
        }
      }
    }
    return bad;
  });
  assert.deepEqual(mismatches, []);
});

test("an unreadable draft neither reads nor fills the rule-decision cache", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW")] });
  await feedReports(page, [tenEU("DL1AA", 1000, 28010)]);
  await editRule(page, 1, "MODE=");
  await button(page, "Close filters").click();
  await openOpenings(page);
  await openingsCell(page, "10m to Europe: 0 stations").waitFor();
  assert.equal(await page.evaluate(() => ruleContexts.some(c => c.key === "")), false);
});

test("draft edits reach the band strip and Openings once typing pauses; other changes apply at once", async t => {
  const page = await editor(t, undefined, undefined, page => page.clock.install({ time: new Date("2026-12-09T12:00:00Z") }));
  await feedReports(page, [usaCW("K1AA"), usaCW("K2AA"), usaCW("K3AA"),
    ["W1BCN", "20m", "CW", 1000, true, usaDX, { path: "MEDIUM" }], ["W2BCN", "20m", "CW", 1000, true, usaDX, { path: "MEDIUM" }]]);
  await page.evaluate(() => set({ drawer: null }));
  await pauseClock(page);
  const all = () => bandTile(page, "All").locator(".bc").textContent();
  const edit = sw => page.evaluate(sw => editDraft(d => { d.switches = { ...d.switches, ...sw }; }), sw);
  // Renders are throttled; start each timed step with no frame already queued.
  async function idle() {
    for (let i = 0; i < 20 && await page.evaluate(() => renderQueued); i++) await page.clock.runFor(50);
  }
  // The pause plus at most one throttled frame.
  const afterPause = () => page.clock.runFor(700);
  assert.equal(await all(), "3");

  // The first edit creates the draft and still waits for the pause.
  await idle();
  await edit({ beacon: true });
  await page.clock.runFor(100);
  assert.equal(await all(), "3");
  await afterPause();
  assert.equal(await all(), "5");

  // Continued edits keep the previous counts until 0.3 s after the last one.
  await idle();
  await edit({ beacon: false });
  await page.clock.runFor(200);
  assert.equal(await all(), "5");
  await edit({ toxic: true });
  await page.clock.runFor(200);
  assert.equal(await all(), "5");
  await afterPause();
  assert.equal(await all(), "3");

  // Slow typing: each pause refreshes once.
  await edit({ beacon: true });
  await afterPause();
  assert.equal(await all(), "5");

  // Discard applies at once, even with an edit pending.
  await idle();
  await edit({ beacon: false });
  await page.evaluate(() => discardDraft());
  await page.clock.runFor(50);
  assert.equal(await all(), "3");

  // A server revision while an edit is pending applies at once (the stale draft no longer previews).
  await edit({ beacon: true });
  await afterPause();
  assert.equal(await all(), "5");
  await idle();
  await edit({ toxic: true });
  await page.evaluate(async () => { peer.revision++; await cluster.refreshConfig(); });
  await page.clock.runFor(50);
  assert.equal(await all(), "3");
});

test("the first keystroke of a new draft does not blank Openings before the pause", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW")] }, undefined, page => page.clock.install({ time: new Date("2026-12-09T12:00:00Z") }));
  await feedReports(page, [tenEU("DL1AA", 1000, 28010)]);
  await page.evaluate(() => { set({ drawer: null }); location.hash = "openings"; showView("openings"); });
  await pauseClock(page);
  const cell = openingsCell(page, "10m to Europe: 1 station. DL: Favorable, 1 station");
  assert.equal(await cell.count(), 1);
  await page.evaluate(() => editDraft(d => { d.cards = d.cards.map(c => ({ ...c, expert: true, expr: "MODE=" })); }));
  await page.clock.runFor(100);
  assert.equal(await cell.count(), 1);
  await page.clock.runFor(700);
  assert.equal(await cell.count(), 0);
  assert.equal(await openingsCell(page, "10m to Europe: 0 stations").count(), 1);
});

test("recentSample selects eligible arrivals in order across gaps without changing the buffer", async t => {
  const page = await editor(t);
  await page.clock.setFixedTime(new Date("2026-12-27T12:00:00Z"));
  const cases = await page.evaluate(() => {
    const now = Date.now(), original = cluster.sample;
    function sample(times) {
      const rows = times.map((t, id) => Object.freeze({ t, id }));
      cluster.sample = Object.freeze(rows);
      const selected = recentSample();
      if (cluster.sample !== rows) throw new Error("Preview replaced the retained reports");
      return { ids: selected.map(row => row.id), capped: selected.capped };
    }
    const expired = now - 900001, recent = now - 1000;
    const invalid = [NaN, Infinity, -Infinity, null, undefined, String(now)];
    const full = Array(4000).fill(recent);
    try {
      return [
        sample([]), sample(Array(30000).fill(expired)),
        sample([now, now - 899999, now - 900000, now + 1, ...invalid]),
        sample([expired, ...full, expired]),
        sample([now, expired, ...full, expired]),
        sample(Array.from({ length: 30000 }, (_, i) => [recent, expired, NaN, now + 1, now][i % 5])),
      ];
    } finally { cluster.sample = original; }
  });
  const ids = first => Array.from({ length: 4000 }, (_, i) => first + i);
  assert.deepEqual(cases, [
    { ids: [], capped: false }, { ids: [], capped: false },
    { ids: [0, 1], capped: false },
    { ids: ids(1), capped: false }, { ids: ids(2), capped: true },
    { ids: Array.from({ length: 2000 }, (_, i) => [20000 + i * 5, 20004 + i * 5]).flat(), capped: true },
  ]);
});

test("Live filter meter keeps recent arrivals when the last report expires", async t => {
  const page = await editor(t);
  const time = Date.parse("2026-12-27T12:00:00Z");
  await page.clock.setFixedTime(time);
  await page.evaluate(() => {
    const send = cluster.session.send.bind(cluster.session);
    window.sent = [];
    cluster.session.send = command => { sent.push(command); return send(command); };
  });
  await feedReports(page, [...fill(50), ...fill(50, 1000, "40m")]);
  await page.waitForFunction(() => cluster.sample.length === 100);
  await feedReports(page, [usaCW("K1LATE", 240000)]);
  await page.waitForFunction(() => cluster.sample.length === 101);
  await page.clock.setFixedTime(time + 5000);
  const meter = page.locator(".meter");
  await meter.getByText("101 of 101", { exact: true }).waitFor();
  await editRule(page, 1, "MODE=CW AND BAND=20m");
  await meter.getByText("51 of 101", { exact: true }).waitFor();
  await page.clock.setFixedTime(time + 661000);
  await meter.getByText("50 of 100", { exact: true }).waitFor();
  assert.equal(await card(page, 1).locator(".rc-count").textContent(), "+50");
  assert.equal(await meter.locator(".delta").textContent(), "-50vs applied");
  assert.deepEqual(await page.evaluate(() => [previewStats().current, cluster.sample.length, sent]), [100, 101, []]);
  await page.evaluate(() => discardDraft());
  await meter.getByText("100 of 100", { exact: true }).waitFor();
});

test("Live filter meter waits for future timestamps and uses receipt for missing wire times", async t => {
  const time = Date.parse("2026-12-27T12:00:00Z");
  const page = await editor(t);
  await page.clock.setFixedTime(time);
  await feedReports(page, [usaCW("K1FAST", -10000), ["K1MISS", "20m", "CW", 0, false, usaDX, { timeNs: null }]]);
  await page.waitForFunction(() => cluster.sample.length === 2);
  await page.clock.setFixedTime(time + 5000);
  await page.locator(".meter").getByText("1 of 1", { exact: true }).waitFor();
  await page.clock.setFixedTime(time + 10000);
  await page.locator(".meter").getByText("2 of 2", { exact: true }).waitFor();
});

test("Replay filter meter ages the same delayed reports from receipt", async t => {
  const time = Date.parse("2026-12-27T12:00:00Z");
  const page = await browser.newPage();
  t.after(() => page.close());
  await page.clock.install({ time: time - 1000 });
  await page.clock.pauseAt(time);
  await page.goto(site);
  await page.evaluate(records => {
    const wire = records.find(r => r[0] === "s");
    const rows = Array.from({ length: 101 }, (_, i) => {
      const row = [...wire];
      row[1] = i + 1;
      row[2] = String(BigInt(Date.now() - (i === 100 ? 240000 : 1000)) * 1000000n);
      return row;
    });
    cluster.startReplay([...records.filter(r => ["hello", "schema"].includes(r[0])), ...rows]
      .map(r => JSON.stringify(r)).join("\n"), "delayed.jsonl");
    set({ connectOpen: false, drawer: "filters", filterTab: "rules" });
  }, capture);
  await page.clock.runFor(42000);
  const meter = page.locator(".meter .big");
  assert.equal(await meter.textContent(), "101 of 101");
  await page.clock.fastForward(660000);
  await page.clock.runFor(1000);
  assert.equal(await meter.textContent(), "101 of 101");
  await page.clock.fastForward(240000);
  await page.clock.runFor(1000);
  assert.equal(await meter.textContent(), "0 of 0");
});

test("the filter meter keeps reading the newest 4,000 reports and says so when capped", async t => {
  const page = await editor(t);
  const meter = page.getByRole("region", { name: "Rule preview", exact: true });
  const time = Date.parse("2026-12-27T12:00:00Z");
  await page.clock.setFixedTime(time);
  // An expired report separates the 4,001st eligible arrival from the newest 4,000.
  await feedReports(page, [usaCW("K1EARLY"), usaCW("K1OLD", 901000), ...fill(4000)]);
  await page.waitForFunction(() => cluster.sample.length === 4002);
  await page.clock.setFixedTime(time + 5000);
  const capped = meter.getByText("of the newest 4,000 spots in the last 15 minutes would reach you", { exact: true });
  await capped.waitFor();
  assert.equal(await meter.locator(".big").textContent(), "4,000 of 4,000");
  await page.clock.setFixedTime(time + 900000);
  await meter.getByText("recent spots would reach you (last 15 minutes)", { exact: true }).waitFor();
  assert.equal(await meter.locator(".big").textContent(), "0 of 0");
  await feedReports(page, fill(5000));
  await page.waitForFunction(() => cluster.sample.length === 9002);
  await page.clock.setFixedTime(time + 905000);
  await capped.waitFor();
  assert.match(await meter.locator(".big").textContent(), /of 4,000$/);
});

// ADR-0440. Live mode holds only spots the node already let through, so a
// draft that can let in more shows a note instead of a "vs applied" delta.
// Drafts that only narrow keep today's meter.
const WIDEN_NOTE = "This draft can also let in spots your current filters block. The browser never received those, so they can't be counted until you apply.";
async function meterState(page, dirty = true) {
  const meter = page.getByRole("region", { name: "Rule preview", exact: true });
  // A changed draft shows either the delta or the note once the meter renders.
  if (dirty) await page.waitForFunction(() => document.querySelector(".meter .delta, .meter .widen-note"));
  else await page.waitForFunction(() => !document.querySelector(".meter .delta, .meter .widen-note"));
  return meter.evaluate(el => ({
    note: el.querySelector(".widen-note")?.innerText.trim() || "",
    delta: !!el.querySelector(".delta"),
    label: el.querySelector(".meter-top .muted.small").innerText.trim(),
  }));
}
async function draftCase(page, edit) {
  // Wait for the clean meter first, so the next read cannot see the last case.
  await page.evaluate(() => discardDraft());
  await page.waitForFunction(() => document.querySelector(".meter") && !document.querySelector(".meter .delta, .meter .widen-note"));
  await page.evaluate(edit);
  return meterState(page);
}

test("the filter meter notes drafts that can let in more and keeps the delta for narrowing drafts", async t => {
  const page = await editor(t, { rules: [rule(1, "MODE=CW,FT8"), rule(10, "DXDXCC=230", "reject")], include_beacons: false });
  await feedReports(page, fill(20));
  const meter = page.getByRole("region", { name: "Rule preview", exact: true });
  await meter.getByText("recent spots would reach you (last 15 minutes)", { exact: true }).waitFor();
  const widening = {
    "add a Show rule": () => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 2, action: "pass", expr: "MODE=FT4" })); }),
    "widen a Show rule": () => editDraft(d => { d.cards = d.cards.map(c => c.slot === 1 ? RULES.cardFromRule({ slot: 1, action: "pass", expr: "MODE=CW,FT8,RTTY" }) : c); }),
    "delete every Show rule": () => editDraft(d => { d.cards = d.cards.filter(c => c.action !== "pass"); }),
    "remove a Hide rule": () => editDraft(d => { d.cards = d.cards.filter(c => c.slot !== 10); }),
    "turn on beacons": () => editDraft(d => { d.switches.beacon = true; }),
  };
  for (const [name, edit] of Object.entries(widening)) {
    const state = await draftCase(page, edit);
    assert.equal(state.note, WIDEN_NOTE, name);
    assert.equal(state.delta, false, name);
    assert.equal(state.label, "of the recent spots you already receive would still reach you (last 15 minutes)", name);
  }
  // Regression guards: these only narrow, so the meter is as before.
  const narrowing = {
    "add a Hide rule": () => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 11, action: "reject", expr: "MODE=RTTY" })); }),
    "remove a value from a Show rule": () => editDraft(d => { d.cards = d.cards.map(c => c.slot === 1 ? RULES.cardFromRule({ slot: 1, action: "pass", expr: "MODE=CW" }) : c); }),
    "turn off toxic spots": () => editDraft(d => { d.switches.toxic = false; }),
    "Hide a country from a spot": () => hideFromSpot("DXDXCC", "291"),
  };
  for (const [name, edit] of Object.entries(narrowing)) {
    const state = await draftCase(page, edit);
    assert.equal(state.note, "", name);
    assert.equal(state.delta, true, name);
    assert.equal(state.label, "recent spots would reach you (last 15 minutes)", name);
  }
  // The spot shortcut added the country to the existing Hide rule.
  assert.deepEqual(await page.evaluate(() => S.draft.cards.find(c => c.slot === 10).items[0].values), ["230", "291"]);
  // A clean profile has neither.
  await page.evaluate(() => discardDraft());
  assert.deepEqual(await meterState(page, false), { note: "", delta: false, label: "recent spots would reach you (last 15 minutes)" });
});

test("the widen note compares canonical rules and skips profiles without Show rules", async t => {
  // The node stores its own spelling; the browser compares canonical forms.
  // "<>" rules have no conditions, so only canonical text equality covers them.
  const spelled = await editor(t, { rules: [rule(1, "mode <> ft8"), rule(10, "dxdxcc <> 230", "reject")] });
  await feedReports(spelled, fill(5));
  const unrelated = await draftCase(spelled, () => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 11, action: "reject", expr: "MODE=RTTY" })); }));
  assert.deepEqual([unrelated.note, unrelated.delta], ["", true]);
  // With no applied Show rule everything not hidden passes: a new Show rule only narrows.
  const hideOnly = await editor(t, { rules: [rule(10, "DXDXCC=230", "reject")] });
  await feedReports(hideOnly, fill(5));
  const first = await draftCase(hideOnly, () => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 1, action: "pass", expr: "MODE=CW" })); }));
  assert.deepEqual([first.note, first.delta], ["", true]);
  // A node running another dialect cannot be compared.
  const cc = await editor(t, { rules: [cw] });
  await cc.evaluate(async () => { peer.dialect = "cc"; await cluster.refreshConfig(); });
  await feedReports(cc, fill(5));
  const other = await draftCase(cc, () => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 11, action: "reject", expr: "MODE=RTTY" })); }));
  assert.deepEqual([other.note, other.delta], [WIDEN_NOTE, false]);
});

test("only plain = conditions and NEARBY become comparable conditions", async t => {
  const page = await editor(t);
  const conds = await page.evaluate(() => Object.fromEntries(
    ["MODE<>FT8", "MODE=CW OR BAND=20M", "SNR>10", "NOT MODE=CW", "MODE=CW AND (BAND=20M OR BAND=40M)", "MODE=CW,FT8 AND NOT NEARBY"]
      .map(expr => [expr, widenRule(RULES.checkCard(RULES.cardFromRule({ slot: 1, action: "pass", expr })).canonical).conds])));
  for (const expr of ["MODE<>FT8", "MODE=CW OR BAND=20M", "SNR>10", "NOT MODE=CW", "MODE=CW AND (BAND=20M OR BAND=40M)"]) assert.equal(conds[expr], null, expr);
  assert.deepEqual(conds["MODE=CW,FT8 AND NOT NEARBY"], [{ type: "cond", field: "MODE", op: "=", values: ["CW", "FT8"] }, { type: "pred", negate: true }]);
  // End to end: a "<>" Show rule cannot be shown to cover a new "=" rule.
  await page.evaluate(async () => { peer.filters.rules = [{ slot: 1, action: "pass", expr: "MODE<>FT8" }]; peer.revision++; await cluster.refreshConfig(); });
  const state = await draftCase(page, () => editDraft(d => { d.cards = d.cards.map(c => c.slot === 1 ? RULES.cardFromRule({ slot: 1, action: "pass", expr: "MODE=CW" }) : c); }));
  assert.deepEqual([state.note, state.delta], [WIDEN_NOTE, false]);
});

test("Replay keeps the plain meter for a new Show rule", async t => {
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.goto(site);
  await page.evaluate(records => {
    cluster.startReplay(records.map(record => JSON.stringify(record)).join("\n"), "Local fixture");
    showView("stream", { connectOpen: false });
  }, capture);
  await page.waitForFunction(() => S.snap.conn.mode === "replay" && cluster.sample.length > 0);
  await page.evaluate(() => set({ drawer: "filters" }));
  const state = await draftCase(page, () => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 2, action: "pass", expr: "MODE=FT4" })); }));
  assert.deepEqual([state.note, state.delta], ["", true]);
});

test("the Filters header and stale warning carry no revision code", async t => {
  const page = await editor(t);
  const head = page.locator(".drawer.left .dr-head .muted.small");
  assert.equal(await head.innerText(), "Applied on GoCluster for TEST-1");
  assert.equal(await head.getAttribute("title"), "Revision 1");
  await page.evaluate(() => editDraft(d => { d.cards.push(RULES.cardFromRule({ slot: 2, action: "pass", expr: "MODE=FT4" })); }));
  await revise(page, { rules: [rule(1, "MODE=FT8")] });
  await button(page, "Keep my edits").waitFor();
  const warning = page.locator(".lint.warn").filter({ hasText: "The profile changed after you started editing." });
  assert.equal(await warning.locator("span").innerText(), "The profile changed after you started editing. Review your edits against the latest version.");
  assert.equal(await head.getAttribute("title"), "Revision 2");
  assert.doesNotMatch(await head.innerText(), /revision/i);
});

test("the folded console bar shows no request lines, the open log keeps them", async t => {
  const page = await editor(t);
  await page.evaluate(() => set({ drawer: null }));
  assert.ok(await page.evaluate(() => S.lines.some(l => l.dir === "out" && /^GET YAML CONFIG SCHEMA 7 ID /.test(l.text))));
  const bar = page.locator(".console .con-in");
  assert.equal(await bar.locator(".last").count(), 0);
  assert.doesNotMatch(await bar.innerText(), /GET YAML|SCHEMA 7|\bID\b/);
  // Regression guard: the open log still lists the request.
  await page.evaluate(() => set({ consoleOpen: true }));
  await page.locator(".con-log").getByText(/^GET YAML CONFIG SCHEMA 7 ID /).first().waitFor();
});

test("five-digit band counts show whole thousands, fit desktop tiles and are no wider than four digits", async t => {
  const page = await editor(t);
  await feedReports(page, fill(12_999, 1000, "160m"));
  await button(page, "Close filters").click();
  await waitForAllCount(page, "12k");
  assert.equal(await bandTile(page, "160m").locator(".bc").textContent(), "12k");
  assert.match(await bandTile(page, "160m").getAttribute("title"), /^160m: 12999 spots in 15 minutes$/);
  assert.match(await bandTile(page, "All").getAttribute("title"), /^All bands: 12999 spots in 15 minutes/);
  const overflow = await page.locator(".bandstrip .bt").evaluateAll(tiles => tiles.filter(tile => {
    const box = tile.getBoundingClientRect(), label = tile.querySelector(".bl"), count = tile.querySelector(".bc");
    const l = label.getBoundingClientRect(), c = count.getBoundingClientRect();
    return c.right > box.right + 0.5 || (count.textContent && l.right > c.left + 0.5);
  }).map(tile => tile.textContent));
  assert.deepEqual(overflow, [], "tiles fit on the desktop");
  // Narrow tiles already overflowed with four-digit counts; a compact count is never wider.
  await page.setViewportSize({ width: 320, height: 900 });
  const widths = await bandTile(page, "160m").locator(".bc").evaluate(count => {
    const compact = count.getBoundingClientRect().width, text = count.textContent;
    count.textContent = "1500";
    const four = count.getBoundingClientRect().width;
    count.textContent = text;
    return { compact, four };
  });
  assert(widths.compact <= widths.four, JSON.stringify(widths));
});

// ---------------------------------------------------------------- band buttons: equal width and "Only with spots" (ADR-0432)
const BAND_FREQ = { "160m": 1825, "80m": 3525, "60m": 5357, "40m": 7025, "30m": 10120, "20m": 14025, "17m": 18080, "15m": 21025, "12m": 24900, "10m": 28025, "6m": 50100, "2m": 144100 };
const bandReports = (counts, age = 1000, mode = "CW") => Object.entries(counts).flatMap(([band, n]) =>
  Array.from({ length: n }, (_, i) => [`K${i % 500}B${band.slice(0, -1)}`, band, mode, age, false, usaDX, { freq: BAND_FREQ[band], path: "MEDIUM" }]));
const frames = page => page.evaluate(() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r))));
// Feeds while the page clock is paused: the arrival flush runs on a timer.
async function feedPaused(page, reports) {
  let finished = false;
  const done = feedReports(page, reports).then(() => { finished = true; });
  while (!finished) await page.clock.runFor(100);
  await done;
}
// The 1 s refresh was scheduled before the clock was paused and still runs on
// real time, so a paused test renders explicitly after advancing.
async function advance(page, ms) {
  await page.clock.runFor(ms);
  await page.evaluate(() => notify(true));
  await page.clock.runFor(400);
}
async function tightPage(t, filters, width = 1440) {
  const page = await editor(t, filters);
  await page.setViewportSize({ width, height: 900 });
  await page.evaluate(() => setPrefs({ tightSpotsHeader: true }));
  await button(page, "Close filters").click();
  await page.locator(".app.tight-spots-header").waitFor();
  return page;
}
// A heard-you snapshot for the given bands, without the polling exchange.
const stubEars = (page, bands) => page.evaluate(list => {
  const view = list && { windowMin: 10, labels: {}, bands: new Map(list.map(b => [b, { total: 3, byAdif: new Map(), conts: new Map() }])) };
  cluster.whoView = () => view;
  notify(true);
}, bands);
// Measured here rather than with the console's own helper: the natural width is
// label + 6 px gap + count + padding + border, and the requirement uses the
// same +1 px rounding allowance as ADR-0432.
const stripGeometry = page => page.evaluate(() => {
  const strip = document.querySelector(".bandstrip"), all = strip.querySelector(".bt.all");
  const px = v => parseFloat(v) || 0, sc = getComputedStyle(strip), gap = px(sc.columnGap);
  const tiles = [...strip.querySelectorAll(".bt-group > .bt")];
  const natural = tiles.map(tile => {
    const c = getComputedStyle(tile);
    return tile.querySelector(".bl").offsetWidth + 6 + tile.querySelector(".bc").offsetWidth
      + px(c.paddingLeft) + px(c.paddingRight) + px(c.borderLeftWidth) + px(c.borderRightWidth);
  });
  const w = Math.max(...natural) + 1;
  return {
    eq: strip.querySelector(".bt-group").hasAttribute("data-eq"),
    bands: tiles.map(tile => tile.dataset.band),
    widths: tiles.map(tile => tile.offsetWidth), natural,
    need: tiles.length * w + (tiles.length - 1) * gap,
    avail: strip.clientWidth - px(sc.paddingLeft) - px(sc.paddingRight) - all.offsetWidth - gap,
    overflow: strip.scrollWidth - strip.clientWidth,
    clipped: tiles.filter(tile => tile.scrollWidth > tile.clientWidth + 1).map(tile => tile.dataset.band),
    overlap: tiles.filter(tile => {
      const count = tile.querySelector(".bc");
      return count.textContent && tile.querySelector(".bl").getBoundingClientRect().right > count.getBoundingClientRect().left + 0.5;
    }).map(tile => tile.dataset.band),
    // Distance from each count to its tile's content edge, in layout px.
    rightGap: tiles.filter(tile => tile.querySelector(".bc").textContent).map(tile => {
      const r = tile.getBoundingClientRect(), c = getComputedStyle(tile), z = r.width / tile.offsetWidth;
      return (r.right - (px(c.paddingRight) + px(c.borderRightWidth)) * z - tile.querySelector(".bc").getBoundingClientRect().right) / z;
    }),
  };
});
const sum = counts => Object.values(counts).reduce((a, b) => a + b, 0);

test("Tight band buttons share one width with right-aligned counts when all fit", async t => {
  const page = await tightPage(t, { rules: [rule(1, "BAND=HFCONTEST")] });
  const counts = { "80m": 5, "40m": 42, "20m": 345, "10m": 1 };
  await feedReports(page, bandReports(counts));
  await waitForAllCount(page, sum(counts));
  const check = async label => {
    await frames(page);
    const g = await stripGeometry(page);
    assert.equal(g.eq, true, label);
    assert.deepEqual(g.bands, ["160m", "80m", "40m", "20m", "15m", "10m"], label);
    assert(Math.max(...g.widths) - Math.min(...g.widths) <= 1, `${label}: ${g.widths}`);
    assert(new Set(g.natural).size > 1, `${label}: natural widths differ`);
    assert.deepEqual(g.clipped, [], label);
    assert.deepEqual(g.overlap, [], label);
    assert(g.rightGap.length && g.rightGap.every(d => Math.abs(d) <= 1), `${label}: ${g.rightGap}`);
    assert(g.overflow <= 1, `${label}: overflow ${g.overflow}`);
  };
  await check("normal text");
  await page.evaluate(() => setPrefs({ textSize: "xl" }));
  await page.waitForFunction(() => document.querySelector("[data-text]")?.getAttribute("data-text") === "xl");
  await check("extra large text");
  await page.evaluate(() => setPrefs({ textSize: "normal", contrast: "high" }));
  await page.waitForFunction(() => getComputedStyle(document.querySelector(".bt-group > .bt")).borderLeftWidth === "2px");
  await check("maximum contrast");
  await page.evaluate(() => setPrefs({ contrast: "standard" }));
  await stubEars(page, ["20m"]);
  await feedReports(page, bandReports({ "20m": 900 }));
  await waitForAllCount(page, sum(counts) + 900);
  await page.locator('.bt-group > .bt[data-band="20m"] .ear-mark').waitFor();
  await check("ear and four-digit count");
});

test("Tight band buttons keep their own widths when equal widths would not fit", async t => {
  const page = await tightPage(t, undefined, 1024);
  const counts = { "160m": 1234, "80m": 12, "60m": 3, "40m": 45, "30m": 6, "20m": 78, "17m": 9, "15m": 10, "12m": 11, "10m": 12, "6m": 13, "2m": 14 };
  await feedReports(page, bandReports(counts));
  await waitForAllCount(page, sum(counts));
  await frames(page);
  const g = await stripGeometry(page);
  assert.equal(g.bands.length, 12);
  assert(g.need > g.avail, JSON.stringify(g));
  assert.equal(g.eq, false);
  g.widths.forEach((w, i) => assert(Math.abs(w - g.natural[i]) <= 1, `${g.bands[i]}: ${w} vs ${g.natural[i]}`));
});

test("equal band widths stay off outside the desktop Tight Spots header", async t => {
  const page = await tightPage(t, { rules: [rule(1, "BAND=HFCONTEST")] });
  await feedReports(page, bandReports({ "20m": 5, "40m": 50 }));
  await waitForAllCount(page, 55);
  const state = async () => { await frames(page); return page.locator(".bt-group").evaluate(g => [g.hasAttribute("data-eq"), g.style.getPropertyValue("--bt-w"), getComputedStyle(g).display]); };
  assert.equal((await state())[0], true, "on in the desktop Tight header");
  for (const width of [760, 320]) {
    await page.setViewportSize({ width, height: 900 });
    assert.deepEqual(await state(), [false, "", "contents"], `${width}px`);
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  assert.equal((await state())[0], true, "back on at 1440px");
  for (const view of ["history", "openings"]) {
    await page.evaluate(v => { location.hash = v; }, view);
    await page.waitForFunction(v => S.view === v, view);
    assert.deepEqual(await state(), [false, "", "contents"], view);
  }
  // Returning to Spots reopens the gate and applies equal widths at once.
  await page.evaluate(() => { location.hash = "stream"; });
  await page.waitForFunction(() => S.view === "stream");
  assert.equal((await state())[0], true, "back in Spots");
  await page.evaluate(() => setPrefs({ tightSpotsHeader: false }));
  await page.locator(".app.tight-spots-header").waitFor({ state: "detached" });
  assert.deepEqual(await state(), [false, "", "contents"], "Standard");
});

test("equal band widths shrink with their content and return 30 s after a fallback", async t => {
  // All twelve bands, so the threshold sits at a desktop width.
  const page = await tightPage(t, undefined, 1800);
  await pauseClock(page);
  // 20m: 999 fresh reports and one that ages out about 2 s from now.
  await feedPaused(page, [...bandReports({ "20m": 999, "40m": 5 }), ...bandReports({ "20m": 1 }, 15 * 60e3 - 2000)]);
  await stubEars(page, ["40m"]);
  await advance(page, 400);
  await bandTile(page, "20m").locator(".bc").getByText("1000", { exact: true }).waitFor();
  const wide = await stripGeometry(page);
  assert.equal(wide.eq, true);
  // The count drops to three digits and the ear goes: still equal, all narrower.
  await advance(page, 3000);
  await stubEars(page, null);
  await advance(page, 400);
  await bandTile(page, "20m").locator(".bc").getByText("999", { exact: true }).waitFor();
  await page.locator(".bandstrip .ear-mark").waitFor({ state: "detached" });
  const narrow = await stripGeometry(page);
  assert.equal(narrow.eq, true);
  assert(Math.max(...narrow.widths) - Math.min(...narrow.widths) <= 1, String(narrow.widths));
  assert(narrow.widths[0] < wide.widths[0] - 4, `${narrow.widths[0]} vs ${wide.widths[0]}`);

  // Size the strip so three digits fit with room but a fourth does not.
  await page.setViewportSize({ width: 1800 + Math.round(narrow.need + 24 + 12 - narrow.avail), height: 900 });
  await advance(page, 400);
  assert.equal((await stripGeometry(page)).eq, true, "a resize that fits applies at once");
  await feedPaused(page, bandReports({ "20m": 1 }, 15 * 60e3 - 5000));
  await advance(page, 400);
  await bandTile(page, "20m").locator(".bc").getByText("1000", { exact: true }).waitFor();
  const over = await stripGeometry(page);
  assert(over.need > over.avail, `need ${over.need} avail ${over.avail}`);
  assert.equal(over.eq, false);
  assert(over.overflow <= 1, `overflow ${over.overflow}`);
  // The report ages out: the strip fits again but waits 30 s before switching.
  await advance(page, 5000);
  await bandTile(page, "20m").locator(".bc").getByText("999", { exact: true }).waitFor();
  const fits = await stripGeometry(page);
  assert(fits.need <= fits.avail - 24, `need ${fits.need} avail ${fits.avail}`);
  assert.equal(fits.eq, false, "not at once");
  await advance(page, 25_000);
  assert.equal((await stripGeometry(page)).eq, false, "still waiting");
  await advance(page, 7000);
  assert.equal((await stripGeometry(page)).eq, true, "back after 30 s");
});

test("equal band widths switch at most once per 30 s while a count flips between 999 and 1,000", async t => {
  const page = await tightPage(t);
  await pauseClock(page);
  // Everything is fed up front so the schedule follows the page clock alone:
  // 969 fresh 20m reports, 30 that age out at T0 + 5.7, 7.7 ... s and 30
  // future-dated ones that start counting at T0 + 4.7, 6.7 ... s. The count is
  // 999 until 4.7 s, then 1,000 and 999 in alternate seconds for a minute.
  const t0 = await page.evaluate(() => Date.now());
  const one = age => bandReports({ "20m": 1 }, age)[0];
  await feedPaused(page, [
    ...bandReports({ "20m": 969, "40m": 5 }),
    ...Array.from({ length: 30 }, (_, i) => one(15 * 60e3 - 5700 - 2000 * i)),
    ...Array.from({ length: 30 }, (_, i) => one(-(4700 + 2000 * i))),
  ]);
  await advance(page, 100);
  const base = await stripGeometry(page);
  await page.setViewportSize({ width: 1440 + Math.round(base.need + 24 + 12 - base.avail), height: 900 });
  await advance(page, 100);
  assert.equal(await bandTile(page, "20m").locator(".bc").textContent(), "999");
  assert.equal((await stripGeometry(page)).eq, true, "fits with room before the flipping starts");
  const modes = [], texts = [];
  for (let k = 0; k < 60; k++) {
    // Sample mid-way through each one-second phase.
    await page.clock.runFor(Math.max(0, t0 + 4800 + 1000 * k - await page.evaluate(() => Date.now())));
    await page.evaluate(() => notify(true));
    await page.clock.runFor(400);
    modes.push((await stripGeometry(page)).eq);
    texts.push(await bandTile(page, "20m").locator(".bc").textContent());
  }
  assert.deepEqual(texts, Array.from({ length: 60 }, (_, k) => k % 2 ? "999" : "1000"));
  const changes = modes.map((m, k) => (k ? modes[k - 1] : true) !== m ? k : -1).filter(k => k >= 0);
  assert.deepEqual(changes, [0], `modes ${modes.map(Number).join("")}`);
});

test("the equal-width rule matches the measured fit across a resize sweep", async t => {
  const page = await tightPage(t, undefined, 900);
  const counts = { "160m": 3, "80m": 12, "40m": 45, "30m": 6, "20m": 78, "17m": 9, "15m": 10, "10m": 12, "6m": 1 };
  await feedReports(page, bandReports(counts));
  await waitForAllCount(page, sum(counts));
  for (const size of ["normal", "xl"]) {
    await page.evaluate(s => setPrefs({ textSize: s }), size);
    await page.waitForFunction(s => document.querySelector("[data-text]")?.getAttribute("data-text") === s, size);
    const widths = [];
    for (let w = 900; w <= 1800; w += 15) widths.push(w);
    let prev = null, on = 0, off = 0;
    for (const w of [...widths, ...widths.slice().reverse()]) {
      await page.setViewportSize({ width: w, height: 900 });
      await frames(page);
      const g = await stripGeometry(page);
      const label = `${size} ${w}px: need ${g.need} avail ${g.avail} eq ${g.eq}`;
      if (g.eq) assert(g.overflow <= 1, label);
      if (g.need > g.avail + 1) assert.equal(g.eq, false, label);
      else if (g.need <= g.avail - 25) assert.equal(g.eq, true, label);
      else if (g.need <= g.avail - 1 && g.need > g.avail - 23 && prev !== null) assert.equal(g.eq, prev, label);
      prev = g.eq;
      g.eq ? on++ : off++;
    }
    assert(on > 0 && off > 0, `${size}: the sweep crosses the threshold (${on} on, ${off} off)`);
  }
});

test("Only with spots hides quiet band buttons, keeps the selected and heard-you bands, and leaves Openings alone", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=HFCONTEST")] });
  await feedReports(page, bandReports({ "20m": 3, "40m": 2 }));
  await button(page, "Close filters").click();
  await waitForAllCount(page, 5);
  assert.deepEqual(await bandNames(page), ["All", "160m", "80m", "40m", "20m", "15m", "10m"]);

  await button(page, "Settings").click();
  const settings = page.getByRole("dialog", { name: "Settings", exact: true });
  const choice = settings.getByRole("radiogroup", { name: "Band buttons", exact: true });
  assert.equal(await choice.getByRole("radio", { name: "All bands", exact: true }).getAttribute("aria-checked"), "true");
  await settings.getByText("The band you're viewing and bands showing the heard-you ear stay visible.", { exact: true }).waitFor();
  await choice.getByRole("radio", { name: "Only with spots", exact: true }).click();
  await button(settings, "Close settings").click();
  await page.waitForFunction(() => document.querySelectorAll(".bandstrip .bt").length === 3);
  assert.deepEqual(await bandNames(page), ["All", "40m", "20m"]);
  assert.equal(await page.evaluate(() => JSON.parse(localStorage.getItem("gcui.prefs")).bandsWithSpotsOnly), true);
  assert.equal(await bandTile(page, "All").locator(".bc").textContent(), "5");

  await page.evaluate(() => set({ focusBand: "15m" }));
  await bandTile(page, "15m").waitFor();
  await stubEars(page, ["10m"]);
  await page.waitForFunction(() => document.querySelectorAll(".bandstrip .bt").length === 5);
  assert.deepEqual(await bandNames(page), ["All", "40m", "20m", "15m", "10m"]);
  await page.evaluate(() => { cluster.whoView = () => null; set({ focusBand: "ALL" }); });
  await page.waitForFunction(() => document.querySelectorAll(".bandstrip .bt").length === 3);

  // Without counts, every eligible band stays.
  await page.evaluate(() => { window.realActivity = stripActivity; stripActivity = () => null; notify(true); });
  await page.waitForFunction(() => document.querySelectorAll(".bandstrip .bt").length === 7);
  await page.evaluate(() => { stripActivity = window.realActivity; notify(true); });
  await page.waitForFunction(() => document.querySelectorAll(".bandstrip .bt").length === 3);

  // Openings still lists every eligible band.
  await openOpenings(page);
  await page.waitForFunction(() => [...document.querySelectorAll(".op-table tbody th")].map(el => el.textContent).join() === "160m,80m,40m,20m,15m,10m");
});

test("Only with spots follows a valid draft preview and the age of reports", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=HFCONTEST")] });
  await page.evaluate(() => setPrefs({ bandsWithSpotsOnly: true }));
  await feedReports(page, [...bandReports({ "20m": 3 }), ...bandReports({ "40m": 2 }, 1000, "USB")]);
  await waitForAllCount(page, 5);
  assert.deepEqual(await bandNames(page), ["All", "40m", "20m"]);
  await editRule(page, 1, "BAND=HFCONTEST AND MODE=USB");
  await page.getByText("Previewing unapplied rules", { exact: true }).waitFor();
  await waitForAllCount(page, 2);
  assert.deepEqual(await bandNames(page), ["All", "40m"]);
  await page.evaluate(() => discardDraft());
  await waitForAllCount(page, 5);
  await button(page, "Close filters").click();

  // A band leaves when its last report ages out and returns with a new one.
  await pauseClock(page);
  await feedPaused(page, bandReports({ "15m": 1 }, 15 * 60e3 - 2000));
  await bandTile(page, "15m").waitFor();
  await advance(page, 3000);
  await bandTile(page, "15m").waitFor({ state: "detached" });
  await feedPaused(page, bandReports({ "15m": 1 }));
  await bandTile(page, "15m").waitFor();
});

test("the band-buttons choice is remembered, defaults to all bands and is forgotten with display settings", async t => {
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } });
  t.after(() => page.close());
  page.setDefaultTimeout(7000);
  await page.addInitScript(() => {
    if (sessionStorage.getItem("seeded")) return;
    sessionStorage.setItem("seeded", "1");
    localStorage.setItem("gcui.prefs", JSON.stringify({ theme: "dark" }));
  });
  await page.goto(site);
  assert.equal(await page.evaluate(() => S.prefs.bandsWithSpotsOnly), false);
  await page.evaluate(() => setPrefs({ bandsWithSpotsOnly: true }));
  await page.reload();
  assert.equal(await page.evaluate(() => S.prefs.bandsWithSpotsOnly), true);
  await page.evaluate(() => set({ connectOpen: false, drawer: "settings" }));
  await Promise.all([page.waitForEvent("load"), button(page, "Forget this browser's display settings").click()]);
  assert.equal(await page.evaluate(() => S.prefs.bandsWithSpotsOnly), false);
});

test("a band button that disappears while focused hands focus to All; focus elsewhere stays", async t => {
  const page = await editor(t, { rules: [rule(1, "BAND=HFCONTEST")] });
  await button(page, "Close filters").click();
  await page.evaluate(() => setPrefs({ bandsWithSpotsOnly: true }));
  await pauseClock(page);
  await feedPaused(page, [...bandReports({ "40m": 2 }), ...bandReports({ "20m": 1 }, 15 * 60e3 - 6000), ...bandReports({ "15m": 1 }, 15 * 60e3 - 12000)]);
  await advance(page, 400);
  const active = () => page.evaluate(() => document.activeElement.matches(".bt.all") ? "All" : document.activeElement.id || document.activeElement.dataset.band || document.activeElement.tagName);

  // Enter on the selected quiet band selects All and the band leaves.
  await page.evaluate(() => set({ focusBand: "160m" }));
  await advance(page, 400);
  await bandTile(page, "160m").focus();
  await bandTile(page, "160m").press("Enter");
  await advance(page, 400);
  await bandTile(page, "160m").waitFor({ state: "detached" });
  assert.equal(await active(), "All");
  assert.equal(await bandTile(page, "All").getAttribute("aria-selected"), "true");

  // A focused band whose last report ages out.
  await bandTile(page, "20m").focus();
  await advance(page, 4000);
  await bandTile(page, "20m").waitFor({ state: "detached" });
  assert.equal(await active(), "All");

  // Focus in the search box is never moved.
  await page.locator("#q").focus();
  await advance(page, 6000);
  await bandTile(page, "15m").waitFor({ state: "detached" });
  assert.equal(await active(), "q");
});

// ------------------------------------------------ Club Log on band badges (ADR-0438)
// The test capture has no Club Log fields: set ranks on the fed reports,
// then re-render explicitly.
async function setRanks(page, ranks) {
  await page.evaluate(ranks => {
    for (const s of cluster.sample) if (ranks[s.dxCall]) { s.clubRank = ranks[s.dxCall][0]; s.clubScope = ranks[s.dxCall][1]; }
    cluster.changed();
  }, ranks);
}
const badge = (page, band) => page.locator(`.bandstrip .bt[data-band="${band}"]`);
const badgeTier = (page, band) => badge(page, band).locator(".club-glyph").evaluateAll(els => els.map(el => el.className.replace("club-glyph ", "")));
const ranked = (call, band, mode = "CW", age = 1000) => [call, band, mode, age, false, [], {}];

test("band badges show the best Club Log rank among the spots they count", async t => {
  const page = await editor(t);
  await button(page, "Close filters").click();
  await feedReports(page, [
    ranked("A1EIGHT", "20m"), ranked("A1THIRTY", "20m"),
    ranked("B1THIRTY", "17m"), ranked("B1EIGHT", "17m"),
    ranked("C1HUNDRED", "15m"), ranked("D1OVER", "12m"),
    ranked("E1HIDDEN", "40m", "FT8"), ranked("E1PLAIN", "40m"),
    ranked("T1BAND", "30m"), ranked("T1WORLD", "30m"),
    ranked("U1OLDER", "60m"), ranked("U1NEWER", "60m"),
    ranked("V1WORLD", "80m"), ranked("V1BAND", "80m"),
  ]);
  await setRanks(page, {
    A1EIGHT: [8, "world"], A1THIRTY: [37, "world"], B1THIRTY: [37, "world"], B1EIGHT: [8, "world"],
    C1HUNDRED: [100, "world"], D1OVER: [101, "world"], E1HIDDEN: [5, "world"],
    T1BAND: [8, "band_mode"], T1WORLD: [8, "world"], V1WORLD: [8, "world"], V1BAND: [8, "band_mode"], U1OLDER: [8, "band_mode"], U1NEWER: [8, "band_mode"],
  });
  await badge(page, "20m").locator(".club-glyph").waitFor();
  // Lowest rank wins whatever the arrival order; 100 is in, 101 is out;
  // a ranked report the rules hide does not count; All gets nothing.
  assert.deepEqual(await badgeTier(page, "20m"), ["t10"]);
  assert.deepEqual(await badgeTier(page, "17m"), ["t10"]);
  assert.deepEqual(await badgeTier(page, "15m"), ["t100"]);
  assert.deepEqual(await badgeTier(page, "12m"), []);
  assert.deepEqual(await badgeTier(page, "40m"), []);
  assert.equal(await badge(page, "40m").locator(".bc").textContent(), "1");
  assert.equal(await page.locator(".bandstrip .bt.all .club-glyph").count(), 0);
  // The symbol is hidden from assistive technology and has no tooltip of its
  // own; the rank is in the badge's name and title.
  assert.equal(await badge(page, "20m").locator(".bt-club").getAttribute("aria-hidden"), "true");
  assert.equal(await badge(page, "20m").locator(".club-glyph").getAttribute("title"), null);
  assert.equal(await page.getByRole("tab", { name: /^20m ?, best Club Log #8 \(Top 10\) 2$/ }).count(), 1);
  assert.equal(await page.getByRole("tab", { name: /^15m ?, best Club Log #100 \(Top 100\) 1$/ }).count(), 1);
  assert.match(await badge(page, "20m").getAttribute("title"), /^20m: 2 spots in 15 minutes · best Club Log #8 \(Top 10 · World list\)$/);
  // Equal ranks prefer the World list, then the newer report.
  assert.match(await badge(page, "30m").getAttribute("title"), /best Club Log #8 \(Top 10 · World list\)$/);
  assert.match(await badge(page, "80m").getAttribute("title"), /best Club Log #8 \(Top 10 · World list\)$/);
  assert.match(await badge(page, "60m").getAttribute("title"), /best Club Log #8 \(Top 10 · Band & mode\)$/);
  // The symbol set preference applies to badges.
  const pathA = await badge(page, "20m").locator(".club-glyph path").first().getAttribute("d");
  await page.evaluate(() => setPrefs({ clubLogStyle: "C" }));
  await page.waitForFunction(a => document.querySelector('.bandstrip .bt[data-band="20m"] .club-glyph path').getAttribute("d") !== a, pathA);
  // With the heard-you ear the badge's name keeps both the ear and the rank.
  await page.evaluate(() => {
    cluster.whoView = () => ({ bands: new Map([["20m", { byAdif: new Map(), total: 3 }]]), labels: {}, windowMin: 10, countries: 1 });
    cluster.changed();
  });
  await badge(page, "20m").locator(".ear-mark").waitFor();
  assert.equal(await page.getByRole("tab", { name: /^20m Heard you on 20m: 3 reports in the last 10 minutes ?, best Club Log #8 \(Top 10\) 2$/ }).count(), 1);
});

test("band badge Club Log symbols follow drafts, age, the unknown profile and hidden bands", async t => {
  const page = await editor(t);
  await feedReports(page, [ranked("E1HIDDEN", "40m", "FT8"), ranked("E1PLAIN", "40m"), ranked("F1OLD", "10m", "CW", 960_000),
    ranked("F1NEW", "10m"), ranked("G1ONLY", "6m", "FT8")]);
  await setRanks(page, { E1HIDDEN: [5, "world"], F1OLD: [8, "world"], G1ONLY: [5, "world"] });
  // A valid draft that lets FT8 through shows the count and symbol together.
  await editRule(page, 1, "MODE=CW OR MODE=FT8");
  await page.waitForFunction(() => document.querySelector('.bandstrip .bt[data-band="40m"] .bc')?.textContent === "2");
  assert.deepEqual(await badgeTier(page, "40m"), ["t10"]);
  await button(page, "Discard").click();
  await page.waitForFunction(() => document.querySelector('.bandstrip .bt[data-band="40m"] .bc')?.textContent === "1");
  assert.deepEqual(await badgeTier(page, "40m"), []);
  await button(page, "Close filters").click();
  // A ranked report older than 15 minutes does not count.
  assert.equal(await badge(page, "10m").locator(".bc").textContent(), "1");
  assert.deepEqual(await badgeTier(page, "10m"), []);
  // A shown band with no counted spots never has a symbol, and hiding quiet
  // bands never brings it back for a rank.
  assert.equal(await badge(page, "6m").locator(".bc").textContent(), "");
  assert.deepEqual(await badgeTier(page, "6m"), []);
  await page.evaluate(() => setPrefs({ bandsWithSpotsOnly: true }));
  await badge(page, "6m").waitFor({ state: "detached" });
  await page.evaluate(() => setPrefs({ bandsWithSpotsOnly: false }));
  // Without a usable GO profile there are no counts and no symbols; they
  // return together when the profile settles.
  await setRanks(page, { E1PLAIN: [8, "world"] });
  await badge(page, "40m").locator(".club-glyph").waitFor();
  await page.evaluate(async () => { peer.dialect = "cc"; await cluster.refreshConfig(); });
  await page.waitForFunction(() => !document.querySelector(".bandstrip .club-glyph"));
  assert.equal(await badge(page, "40m").locator(".bc").textContent(), "");
  await page.evaluate(async () => { peer.dialect = "go"; await cluster.refreshConfig(); });
  await badge(page, "40m").locator(".club-glyph.t10").waitFor();
});

test("band badge Club Log symbols follow buffer eviction and replay", async t => {
  const page = await editor(t);
  await button(page, "Close filters").click();
  await feedReports(page, [usaCW("K1RANK", 1000, "15m")]);
  await setRanks(page, { K1RANK: [8, "world"] });
  await badge(page, "15m").locator(".club-glyph").waitFor();
  await feedReports(page, [...fill(29_999), usaCW("K1KEEP", 1000, "15m")]);
  assert.equal(await page.evaluate(() => cluster.sample.some(s => s.dxCall === "K1RANK")), false);
  await page.waitForFunction(() => !document.querySelector('.bandstrip .bt[data-band="15m"] .club-glyph'));
  assert.equal(await badge(page, "15m").locator(".bc").textContent(), "1");
  // Replay counts every report, ranked ones included.
  await page.evaluate(records => cluster.startReplay(records.map(record => JSON.stringify(record)).join("\n"), "Local fixture"), capture);
  await page.waitForFunction(() => S.snap.conn.mode === "replay" && cluster.sample.length > 0);
  const replayBand = await page.evaluate(() => cluster.sample[0].band);
  await page.evaluate(() => { Object.assign(cluster.sample[0], { t: Date.now() - 1000, clubRank: 42, clubScope: "world" }); cluster.changed(); });
  await badge(page, replayBand).locator(".club-glyph.t50").waitFor();
});

test("a band badge with the ear, a Club Log symbol and a large count fits every layout", async t => {
  const page = await editor(t);
  await button(page, "Close filters").click();
  await feedReports(page, [ranked("K1TOP", "160m"), ...fill(1233, 1000, "160m")]);
  await setRanks(page, { K1TOP: [3, "world"] });
  await page.evaluate(() => {
    cluster.whoView = () => ({ bands: new Map([["160m", { byAdif: new Map(), total: 3 }]]), labels: {}, windowMin: 10, countries: 1 });
    cluster.changed();
  });
  await badge(page, "160m").locator(".ear-mark").waitFor();
  await badge(page, "160m").locator(".club-glyph.t10").waitFor();
  const fits = () => badge(page, "160m").evaluate(el => {
    const r = el.getBoundingClientRect();
    const parts = [".bl", ".ear-mark", ".club-glyph", ".bc"].map(q => el.querySelector(q).getBoundingClientRect());
    const inside = parts.every(p => p.width > 0 && p.left >= r.left - .5 && p.right <= r.right + .5 && p.top >= r.top - .5 && p.bottom <= r.bottom + .5);
    const apart = parts[0].right <= parts[3].left + .5;
    return { inside, apart, overflow: el.scrollWidth - el.clientWidth, count: el.querySelector(".bc").textContent };
  });
  for (const width of [1400, 761, 390]) for (const textSize of ["normal", "large", "xl"]) for (const tight of [false, true]) for (const contrast of ["normal", "high"]) {
    await page.setViewportSize({ width, height: 900 });
    await page.evaluate(p => setPrefs(p), { textSize, tightSpotsHeader: tight, contrast });
    await page.waitForTimeout(60);
    const got = await fits();
    assert.ok(got.inside && got.apart && got.overflow <= 0, JSON.stringify({ width, textSize, tight, contrast, ...got }));
  }
});
