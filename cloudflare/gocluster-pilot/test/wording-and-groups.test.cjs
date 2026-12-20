// Local checks that need no browser: whole-number rule wording and grouped-row Via choices.
// The bundle is a browser script, so the rule engine (the `GC` block, which is
// DOM free) is run as is and the two small group helpers are cut from the same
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
  ["viaLabel", "viaSummary"].map(functionSource).join("\n") + "\n({ viaLabel, viaSummary });",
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

// ADR-0440: the filter meter's widen check. Sides are already resolved: rule
// canonical text, "=" conditions or null, switches after DEFAULT, dialect.
test("draftMayWiden never reports narrowing for a draft that can let in more", () => {
  const widen = vm.runInNewContext(
    ["condImplied", "ruleImplies", "draftMayWiden"].map(functionSource).join("\n") + "\ndraftMayWiden;", {});
  const cond = (field, ...values) => ({ type: "cond", field, op: "=", values });
  const near = (negate = false) => ({ type: "pred", negate });
  const r = (canonical, conds = null) => ({ canonical, conds });
  const side = (show, hide, extra = {}) => ({ show, hide, broken: false, beacon: false, toxic: true, self: true, loaded: true, dialect: "go", ...extra });
  const showCwSsb = r("MODE=CW,USB", [cond("MODE", "CW", "USB")]);
  const hideDl = r("DXDXCC=230", [cond("DXDXCC", "230")]);
  const applied = side([showCwSsb], [hideDl]);
  const may = (draft, base = applied) => widen(base, draft);

  // Narrowing or identical drafts.
  assert.equal(may(side([showCwSsb], [hideDl])), false, "identical");
  assert.equal(may(side([r("MODE=CW", [cond("MODE", "CW")])], [hideDl])), false, "fewer Show values");
  assert.equal(may(side([r("MODE=CW,USB AND BAND=20M", [cond("MODE", "CW", "USB"), cond("BAND", "20M")])], [hideDl])), false, "extra Show condition");
  assert.equal(may(side([showCwSsb], [r("DXDXCC=230,291", [cond("DXDXCC", "230", "291")])])), false, "more Hide values");
  assert.equal(may(side([showCwSsb], [hideDl, r("MODE=RTTY", [cond("MODE", "RTTY")])])), false, "extra Hide rule");
  assert.equal(may(side([showCwSsb], [hideDl], { toxic: false, self: false })), false, "switches off");
  assert.equal(may(side([r("MODE=CW")], []), side([], [])), false, "first Show rule when none applied");
  assert.equal(may(side([], []), side([], [])), false, "both empty");
  const nearShow = r("NEARBY AND MODE=CW", [near(), cond("MODE", "CW")]);
  assert.equal(may(side([nearShow], []), side([r("NEARBY", [near()])], [])), false, "predicate kept");

  // Drafts that can let in more.
  assert.equal(may(side([showCwSsb, r("MODE=FT8", [cond("MODE", "FT8")])], [hideDl])), true, "new Show rule");
  assert.equal(may(side([r("MODE=CW,USB,RTTY", [cond("MODE", "CW", "USB", "RTTY")])], [hideDl])), true, "more Show values");
  assert.equal(may(side([], [hideDl])), true, "no Show rules left");
  assert.equal(may(side([showCwSsb], [])), true, "Hide rule removed");
  assert.equal(may(side([showCwSsb], [r("DXDXCC=230 AND BAND=20M", [cond("DXDXCC", "230"), cond("BAND", "20M")])])), true, "narrower Hide rule");
  assert.equal(may(side([showCwSsb], [hideDl], { beacon: true })), true, "beacons on");
  assert.equal(may(side([showCwSsb], [hideDl]), side([showCwSsb], [hideDl], { toxic: false })), true, "toxic on");
  assert.equal(may(side([showCwSsb], [hideDl]), side([showCwSsb], [hideDl], { self: false })), true, "self on");
  assert.equal(may(side([showCwSsb], [hideDl]), { ...applied, dialect: "cc" }), true, "other dialect");
  assert.equal(may(side([showCwSsb], [hideDl]), { ...applied, dialect: "" }), true, "dialect not known");
  assert.equal(may(side([showCwSsb], [hideDl]), { ...applied, loaded: false }), true, "profile not loaded");
  assert.equal(may(side([showCwSsb], [hideDl]), { ...applied, broken: true }), true, "applied rule does not compile");
  assert.equal(may(side([r("NOT NEARBY", [near(true)])], []), side([r("NEARBY", [near()])], [])), true, "predicate negation differs");
  // Cards with "<>" or "any" groups have no conditions, so only equal text covers them.
  assert.equal(may(side([r("MODE=CW", [cond("MODE", "CW")])], []), side([r("MODE<>FT8")], [])), true, "applied Show with <>");
  assert.equal(may(side([r("MODE=CW", [cond("MODE", "CW")])], []), side([r("MODE=CW OR BAND=20M")], [])), true, "applied Show with any group");
  assert.equal(may(side([showCwSsb], [r("MODE<>FT8")])), true, "draft Hide with <>");
  assert.equal(may(side([showCwSsb], [r("DXDXCC=230 OR BAND=20M")])), true, "draft Hide with any group");
  assert.equal(may(side([r("MODE<>FT8")], []), side([r("MODE<>FT8")], [])), false, "equal text still covers");
});
