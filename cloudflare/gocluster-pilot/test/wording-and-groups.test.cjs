// Local checks that need no browser: whole-number rule wording and grouped-row Via/UTC choices.
// The bundle is a browser script, so the rule engine (the `GC` block, which is
// DOM free) is run as is and the three small group helpers are cut from the same
// file by name. This tests the bundle text, not a copy kept in this test.
const assert = require("node:assert/strict");
const { test } = require("node:test");
const { readdirSync, readFileSync } = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const assets = path.join(__dirname, "..", "site", "assets");
const [bundle] = readdirSync(assets).filter(name => /^app\.[0-9a-f]{10}\.js$/.test(name));
const source = readFileSync(path.join(assets, bundle), "utf8");

function functionSource(name) {
  const start = source.indexOf(`function ${name}(`);
  assert.notEqual(start, -1, `${name} not found in ${bundle}`);
  let depth = 0;
  for (let i = source.indexOf("{", start); i < source.length; i++) {
    if (source[i] === "{") depth++;
    else if (source[i] === "}" && --depth === 0) return source.slice(start, i + 1);
  }
  throw new Error(`${name} is not closed`);
}

const gcEnd = source.indexOf('if (typeof module !== "undefined") module.exports = { GC };');
assert.notEqual(gcEnd, -1);
const GC = vm.runInNewContext(`${source.slice(0, gcEnd)}\nGC;`, {});
const helpers = vm.runInNewContext(
  ["viaLabel", "viaSummary", "newestReport"].map(functionSource).join("\n") + "\n({ viaLabel, viaSummary, newestReport });",
  {});

const OVERFLOW = "9223372036854775808"; // 2^63
const WHOLE_NUMBER_FIELDS = ["SNR", "DXZONE", "DEZONE", "DXDXCC", "DEDXCC", "CLUBLOG"];

test("whole-number fields give operator wording with the Go column", () => {
  const cases = [
    ["1.5", `"1.5" is not a whole number`],
    ["1e2", `"1E2" is not a whole number`], // Operands are upper-cased before compiling, as in Go.
    ["--5", `"--5" is not a whole number`],
    ["1_0", `"1_0" is not a whole number`],
    [OVERFLOW, `"${OVERFLOW}" is too large`],
    ["99999999999999999999", `"99999999999999999999" is too large`],
  ];
  for (const field of WHOLE_NUMBER_FIELDS) {
    for (const [value, message] of cases) {
      assert.throws(() => GC.compileRule(`${field}=${value}`), error => {
        assert.equal(error.message.includes("strconv"), false, error.message);
        assert.equal(error.message.includes("Atoi"), false, error.message);
        assert.match(error.message, new RegExp(message.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")));
        return true;
      }, `${field}=${value}`);
    }
  }
});

test("accepted whole-number forms still compile", () => {
  for (const rule of ["SNR=-0", "SNR=007", "DXZONE=014", "CLUBLOG<=0007", "DXDXCC=291"]) {
    assert.doesNotThrow(() => GC.compileRule(rule), rule);
  }
  assert.doesNotThrow(() => GC.compileRule("SNR=9223372036854775807"));
});

const row = (id, source, node, timeNs) => ({ s: { id, source, node, feed: source, timeNs, t: Number(BigInt(timeNs) / 1000000n) } });

test("Via lists each source with its count only when sources differ", () => {
  // Live groups seen on ui.n2wq.com: KB9VXJ, G0CLH and KC9RXM.
  const kb9vxj = [row(1, "PSKREPORTER", "", "1"), row(2, "RBN", "", "2"), row(3, "PSKREPORTER", "", "3"), row(4, "PSKREPORTER", "", "4")];
  assert.deepEqual({ ...helpers.viaSummary(kb9vxj) }, { text: "PSKr 3 · RBN 1", title: "4 reports: PSKr 3, RBN 1" });
  const g0clh = [row(1, "RBN", "", "1"), row(2, "RBN", "", "2"), row(3, "FT8", "", "3"), row(4, "PSKREPORTER", "", "4"), row(5, "PSKREPORTER", "", "5")];
  assert.equal(helpers.viaSummary(g0clh).text, "RBN 3 · PSKr 2");
  const kc9rxm = [row(1, "PSKREPORTER", "", "1"), row(2, "RBN", "", "2"), row(3, "RBN", "", "3")];
  assert.equal(helpers.viaSummary(kc9rxm).text, "RBN 2 · PSKr 1");
  // Equal counts order by name so the text is stable between renders.
  assert.equal(helpers.viaSummary([row(1, "RBN", "", "1"), row(2, "PEER", "EA2CW-1", "2")]).text, "EA2CW-1 1 · RBN 1");
  // One source, including one reported by several digital modes, keeps the ordinary label.
  assert.equal(helpers.viaSummary([row(1, "RBN", "", "1"), row(2, "FT8", "", "2")]), null);
  assert.equal(helpers.viaSummary([row(1, "PSKREPORTER", "", "1"), row(2, "PSKREPORTER", "", "2")]), null);
});

test("a group takes its newest report time even when it arrived earlier", () => {
  const second = 1000000000n;
  // Arrival order 1..3; the last arrival carries the oldest time (a late PSKr report).
  const late = [row(1, "RBN", "", String(60n * second)), row(2, "RBN", "", String(43n * second)), row(3, "PSKREPORTER", "", String(1n * second))];
  assert.equal(helpers.newestReport(late).id, 1);
  // Equal times fall back to the latest arrival.
  const tie = [row(1, "RBN", "", "5"), row(2, "RBN", "", "5"), row(3, "RBN", "", "5")];
  assert.equal(helpers.newestReport(tie).id, 3);
  // In order arrival is unchanged.
  const ordered = [row(1, "RBN", "", "1"), row(2, "RBN", "", "2")];
  assert.equal(helpers.newestReport(ordered).id, 2);
  // A missing time never beats a real one (unreachable for grouped rows, kept defensive).
  const missing = [row(1, "RBN", "", "9"), { s: { id: 2, source: "RBN", feed: "RBN", timeNs: null, t: null } }];
  assert.equal(helpers.newestReport(missing).id, 1);
});
