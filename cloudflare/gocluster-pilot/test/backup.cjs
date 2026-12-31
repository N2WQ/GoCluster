const assert = require("node:assert/strict");
const { before, after, test } = require("node:test");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

const site = pathToFileURL(path.resolve(__dirname, "../site/index.html")).href;
// From renderV7YAMLReadback, including empty mappings and two adjacent IDs
// that would merge if the UI round-tripped the bank through JS numbers.
const source = readFileSync(path.join(__dirname, "fixtures/backup.yaml"), "utf8").replace(/\r?\n/g, "\r\n");
const target = source.replace("W1ABC-1", "W1ABC-2").replaceAll("FN42", "EM73")
  .replaceAll("epoch-1", "dest-8").replace("MODE=CW", "MODE=FT8").replace("CW, FT8", "SSB");
const button = (p, name) => p.getByRole("button", { name, exact: true });
const review = p => p.getByRole("dialog", { name: "Restore this backup?" });
const error = p => p.locator(".backup [role=alert]");
let browser;
before(async () => { browser = await chromium.launch({ channel: process.env.CHROMIUM_CHANNEL || undefined }); });
after(async () => { await browser?.close(); });

async function openSettings(t, text = target) {
  const p = await browser.newPage({ viewport: { width: 1400, height: 950 } });
  t.after(() => p.close());
  p.setDefaultTimeout(5000);
  await p.goto(site);
  await p.evaluate(async text => {
    // Exercise the shipped socket decoder, YAML request correlation, profile
    // guards and page. Simulate just the node and keep every command for checks.
    const peer = window.peer = { text, sent: [] };
    const session = new GCP.Session({
      parseYaml: s => jsyaml.load(s, { schema: jsyaml.CORE_SCHEMA }),
      emit: (event, data) => cluster.onSession(session, event, data),
      send(message) {
        peer.sent.push(message);
        const [verb] = message.split(" ");
        const reply = yaml => queueMicrotask(() => session.feed(JSON.stringify(["yaml", yaml]) + "\n"));
        if (verb === "GET") {
          const id = message.split(" ").at(-1);
          if (peer.failRead) return reply(`schema_version: 7\nrequest_id: ${id}\nerror: {code: failed, message: Read failed}`);
          return reply(peer.text.replace("read-1", id));
        }
        const req = jsyaml.load(message.slice(message.indexOf("\n") + 1));
        const put = verb === "PUT";
        const response = { schema_version: 7, request_id: req.request_id, resource: "CONFIG",
          revision: peer.text.match(/revision: (\S+)/)[1], result: { operation: verb, valid: true, applied: put, persisted: put } };
        if (peer.fail === verb) response.error = { code: peer.code || "invalid", message: "Request refused" };
        else if (put) {
          const value = message.slice(message.indexOf("\nconfiguration:"), -3).trimEnd();
          response.revision = peer.identical ? response.revision : "dest-9";
          peer.text = peer.text.replace(/\nconfiguration:[\s\S]*?(?=\r?\nstatus:)/, () => value)
            .replace(/revision: \S+/, "revision: " + response.revision);
          if (peer.after) peer.text = peer.text.replace(...peer.after);
          peer.failRead = peer.loseRead;
        }
        if (peer.bad === verb) Object.assign(response, peer.badReply);
        if (peer.hold === verb) { peer.finish = () => reply(jsyaml.dump(response)); return; }
        reply(jsyaml.dump(response));
      },
    });
    session.state = cluster.mode = cluster.phase = "live";
    session.mode = "json";
    cluster.session = session;
    cluster.loginCall = text.match(/callsign: (\S+)/)[1];
    session.onHello(["hello", 1, { login: cluster.loginCall, goRuleMaxSlot: 15 }]);
    await cluster.refreshConfig();
    set({ connectOpen: false, drawer: "filters" });
  }, text);
  await button(p, "Backup & restore").click();
  return p;
}

async function choose(p, text = source) {
  const picker = p.waitForEvent("filechooser");
  await button(p, "Restore from file").click();
  await (await picker).setFiles({ name: "backup.yaml", mimeType: "application/yaml", buffer: Buffer.from(text) });
}
async function download(p, name = "Save backup") {
  const pending = p.waitForEvent("download");
  await button(p, name).click();
  const file = await pending;
  assert.match(file.suggestedFilename(), /^GoCluster-W1ABC-[12]-\d{4}-\d\d-\d\d.*\.yaml$/);
  return readFileSync(await file.path(), "utf8");
}
const uploads = p => p.evaluate(() => peer.sent.filter(line => !line.startsWith("GET ")));

test("download a fresh GET, review a different login, cancel, save previous and restore once", async t => {
  const a = await openSettings(t, source.replace("FN42", "FN31"));
  await a.evaluate(text => { peer.text = text; }, source);
  const file = await download(a);
  const get = await a.evaluate(() => peer.sent.at(-1));
  assert.equal(file, source.replace("read-1", get.split(" ").at(-1)));
  assert.deepEqual(await uploads(a), []);
  const p = await openSettings(t);
  await p.setViewportSize({ width: 320, height: 480 });
  await choose(p, file);
  await review(p).waitFor();
  assert.deepEqual(await review(p).locator("td").allTextContents(), ["W1ABC-2", "W1ABC-1", "EM73", "FN42", "1", "1"]);
  assert.match(await review(p).innerText(), /Different login\. Check the grid/);
  assert(await review(p).evaluate(el => el.scrollWidth <= el.clientWidth));
  await p.keyboard.press("Escape");
  await review(p).waitFor({ state: "hidden" });
  assert.equal((await uploads(p)).length, 1);
  await choose(p, file);
  assert.match(await download(p, "Save current backup first"), /MODE=FT8/);
  await button(p, "Restore backup").focus();
  await p.keyboard.press("Enter");
  await p.getByText(/restored for W1ABC-2/).waitFor();
  const commands = await uploads(p);
  assert.deepEqual(commands.map(s => s.split("\n")[0]), ["VALIDATE", "VALIDATE", "PUT"].map(v => v + " YAML CONFIG SCHEMA 7"));
  for (const text of commands) {
    assert.equal(text.slice(text.indexOf("configuration:")), file.slice(file.indexOf("configuration:"), file.indexOf("status:")).trimEnd() + "\n...");
    assert.doesNotMatch(text, /epoch-1|status:|read-1/);
  }
  assert.match(commands.at(-1), /if_revision: "dest-8"/);
  assert.deepEqual(await p.evaluate(() => [cluster.cfg.settings.grid, cluster.cfg.rules[0].expr,
    S.lines.some(l => l.text.includes("countries:"))]), ["FN42", "MODE=CW", false]);
});

test("reject unsafe, incomplete, wrong-resource and oversized files before any upload", async t => {
  const p = await openSettings(t);
  for (const text of ["", Buffer.from([255]), "x".repeat(262145), source + "---\na: b", source.replace("7", "6"),
    source.replace("CONFIG", "FILTER"), source.replace("grid: FN42", "grid: &bad FN42"),
    source.replace("FN42", "FN42\n    grid: EM73"), source.replace("cc:", "missing:"),
    source.replace("FN42", "!invalid FN42"), source.replace("FN42", "null")]) {
    await choose(p, text);
    await error(p).waitFor();
    assert.equal(await button(p, "Restore from file").isEnabled(), true);
  }
  assert.deepEqual(await uploads(p), []);
});

test("no restore for protected profiles or failed or mismatched validation", async t => {
  const p = await openSettings(t, target.replace("temporary_defaults: false", "temporary_defaults: true"));
  await choose(p);
  await error(p).getByText(/protected/).waitFor();
  assert.deepEqual(await uploads(p), []);
  await p.evaluate(text => { peer.text = text; peer.bad = "VALIDATE"; }, target);
  for (const reply of [{ request_id: "" }, { resource: "FILTER" }, { revision: "changed" },
    { result: { operation: "VALIDATE", valid: true, applied: true, persisted: true } },
    { error: { code: "browser_requires_go", message: "GO is active" } }]) {
    await p.evaluate(reply => { peer.badReply = reply; }, reply);
    await choose(p);
    await error(p).waitFor();
    assert.equal(await review(p).count(), 0);
  }
  assert.deepEqual((await uploads(p)).map(line => line.split(" ")[0]), Array(5).fill("VALIDATE"));
});

test("block a stale review and keep the draft safe", async t => {
  const p = await openSettings(t);
  await choose(p);
  await review(p).waitFor();
  await p.evaluate(async () => { peer.text = peer.text.replace("dest-8", "dest-11"); await cluster.refreshConfig(); });
  await review(p).getByText(/profile changed/).waitFor();
  assert(await button(p, "Restore backup").isDisabled());
  await button(p, "Cancel").click();
  await p.evaluate(() => { startDraft(); S.draft.switches.beacon = false; notify(true); });
  await p.getByText(/Apply or discard filter edits/).waitFor();
  assert(await button(p, "Restore from file").isDisabled());
  assert.equal((await uploads(p)).length, 1);
});

test("same login, automatic grid, temporary and unsaved warnings, and no-op PUT", async t => {
  const current = source.replaceAll("FN42", '""').replace("temporary_defaults: false", "temporary_defaults: false\r\n    unsaved_changes: true");
  const p = await openSettings(t, current);
  await choose(p, current.replace("temporary_defaults: false", "temporary_defaults: true"));
  assert.match(await review(p).innerText(), /temporary defaults/);
  assert.match(await review(p).innerText(), /unsaved changes/);
  assert.doesNotMatch(await review(p).innerText(), /Different login/);
  assert.equal(await review(p).getByText("Automatic").count(), 2);
  await button(p, "Cancel").click();
  await p.evaluate(() => {
    peer.text = peer.text.replace("    unsaved_changes: true\r\n", "");
    peer.identical = true;
  });
  await choose(p, current);
  await button(p, "Restore backup").click();
  await p.getByText(/restored for W1ABC-1/).waitFor();
  assert.equal(await p.evaluate(() => cluster.cfg.revision), "epoch-1");
});

test("a lost PUT reply is never resent, even after a late success", async t => {
  const p = await openSettings(t);
  await choose(p);
  await review(p).waitFor();
  await p.evaluate(() => {
    peer.hold = "PUT";
    peer.loseRead = true;
    const session = cluster.session;
    const timer = session.timer.bind(session);
    session.timer = (name, ms, fn) => {
      if (name.startsWith("yaml:put-")) peer.expire = fn;
      else timer(name, ms, fn);
    };
  });
  await button(p, "Restore backup").click();
  assert(await button(p, "Restoring…").isDisabled());
  await p.evaluate(() => { peer.expire(); peer.finish(); });
  await error(p).getByText(/Nothing was resent/).waitFor();
  const banner = await p.locator(".conn-banner").innerText();
  assert.match(banner, /Reload your profile/);
  assert.doesNotMatch(banner, /has been reloaded|connection dropped/);
  assert.equal(await p.evaluate(() => cluster.cfgError), "Read failed");
  assert.equal((await uploads(p)).length, 2);
});

test("leave a pending validation and switch to Replay without a write", async t => {
  const p = await openSettings(t);
  await p.evaluate(() => { peer.hold = "VALIDATE"; });
  await choose(p);
  await p.waitForFunction(() => !!peer.finish);
  await p.evaluate(() => {
    cluster.closeSocket();
    cluster.mode = "replay";
    cluster.setPhase("replaying");
    peer.finish();
  });
  await p.getByText("Replay is read-only.", { exact: true }).waitFor();
  assert(await button(p, "Save backup").isDisabled());
  assert(await button(p, "Restore from file").isDisabled());
  assert.equal(await review(p).count(), 0);
  assert.equal((await uploads(p)).length, 1);
});

test("use the node's normalized login and reject a mismatched profile", async t => {
  const p = await openSettings(t, target.replace("W1ABC-2", "W1ABC"));
  await p.evaluate(() => { cluster.loginCall = "W1ABC/P"; });
  await choose(p);
  assert.equal(await review(p).locator("td").first().innerText(), "W1ABC");
  await button(p, "Restore backup").click();
  await p.getByText("Filters and station settings restored for W1ABC.").waitFor();
  await p.evaluate(() => { peer.text = peer.text.replace("W1ABC", "W1ABC-3"); });
  await choose(p);
  await error(p).getByText(/does not match this login/).waitFor();
  assert.equal((await uploads(p)).length, 2);
});

test("a different live session cannot confirm a review even at the same revision", async t => {
  const p = await openSettings(t);
  await choose(p);
  await review(p).waitFor();
  await p.evaluate(() => {
    cluster.closeSocket();
    cluster.session = new GCP.Session({ send: text => peer.sent.push(text) });
    cluster.session.state = "live";
    cluster.session.mode = "json";
    cluster.loginCall = "W1ABC-3";
    cluster.changed();
  });
  await review(p).waitFor({ state: "hidden" });
  assert.equal((await uploads(p)).length, 1);
});

for (const [name, options] of [
  ["PUT refused", { fail: "PUT", code: "persistence_failed" }],
  ["stale revision", { fail: "PUT", code: "revision_conflict" }],
  ["wrong operation", { bad: "PUT", badReply: { result: { operation: "PATCH", valid: true, applied: true, persisted: true } } }],
  ["unsaved result", { bad: "PUT", badReply: { result: { operation: "PUT", valid: true, applied: true, persisted: "false" } } }],
  ["missing readback", { loseRead: true }],
  ["different inactive bank", { after: ["9007199254740993", "9007199254740992"] }],
  ["different revision", { after: ["dest-9", "dest-10"] }],
]) test("never claim success or retry after " + name, async t => {
  const p = await openSettings(t);
  await p.evaluate(options => Object.assign(peer, options), options);
  await choose(p);
  await button(p, "Restore backup").click();
  await error(p).waitFor();
  assert.equal((await uploads(p)).length, 2);
  assert.doesNotMatch(await p.locator(".backup").innerText(), /restored for/);
});
