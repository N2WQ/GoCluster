// One scale for text and corners, and a name for every colour (ADR-0451).
// Reads the shipped stylesheet; no browser needed.
const assert = require("node:assert/strict");
const { test } = require("node:test");
const { readdirSync, readFileSync } = require("node:fs");
const path = require("node:path");

const assets = path.join(__dirname, "..", "site", "assets");
const [sheet] = readdirSync(assets).filter(name => /^app\.[0-9a-f]{10}\.css$/.test(name));
const css = readFileSync(path.join(assets, sheet), "utf8");

const COLOUR = /#[0-9a-f]{3,8}\b|\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color)\(/i;
// CSS named colours that could stand in for a token. System colours (Canvas,
// Highlight), transparent and currentColor carry a meaning and stay.
const NAMED = new RegExp("(?<![\\w-])(?:aliceblue|chartreuse|gainsboro|linen|moccasin|peru|rebeccapurple|seashell|thistle|bisque|burlywood|cadetblue|honeydew|cornsilk|oldlace|papayawhip|peachpuff|aqua|azure|beige|black|blue|brown|coral|crimson|cyan|fuchsia|gold|goldenrod|gray|green|grey|indigo|ivory|khaki|lavender|lime|magenta|maroon|navy|olive|orange|orangered|orchid|pink|plum|purple|red|salmon|sienna|silver|skyblue|slategray|slategrey|snow|tan|teal|tomato|turquoise|violet|wheat|white|whitesmoke|yellow|(?:dark|light|medium|pale|deep|hot|dodger|royal|steel|forest|sea|spring|lawn|midnight|cornflower|powder|rosy|sandy|fire|floral|ghost|antique|navajo|misty|dim)[a-z]*(?:blue|green|gr[ae]y|red|pink|orange|yellow|white|brick|cyan|violet|purple|magenta|salmon|khaki|orchid|turquoise|goldenrod|rose|brown))(?![\\w-])", "i");
const SIZE = /^(?:var\(--(?:fs-(?:xs|s|m|l|xl|xxl)|data-size)\)|inherit|max\(16px, 1em\))$/;

function literals(text) {
  const bad = [];
  const plain = text.replace(/\/\*[\s\S]*?\*\//g, "").replace(/"[^"]*"|'[^']*'|url\([^)]*\)/g, "");
  for (const [, name, raw] of plain.matchAll(/(?<![\w-])([\w-]+)\s*:\s*([^;{}]+)(?=[;}])/g)) {
    if (name.startsWith("--")) continue;
    const value = raw.replace(/!important/, "").trim();
    const report = kind => bad.push(`${kind}: ${name}: ${value}`);
    if (name === "font-size" && !SIZE.test(value)) report("size");
    if (name === "font" && value !== "inherit" && !/^(?:\d+ )?var\(--(?:fs-(?:xs|s|m|l|xl|xxl)|data-size)\)(?:\/[\d.]+)? var\(--(?:font|mono)\)$/.test(value)) report("size");
    if (/^border(-\w+-\w+)?-radius$/.test(name)) {
      const odd = value.split(/[\s/]+/).filter(part => !/^(0|50%|999px|inherit|var\(--r(-sm|-xs)?\))$/.test(part) && !(/^[\d.]+px$/.test(part) && parseFloat(part) <= 3.5));
      if (odd.length) report("radius");
    }
    if (COLOUR.test(value) || NAMED.test(value)) report("colour");
  }
  return bad;
}

test("the stylesheet uses the scale and named colours", () => {
  assert.deepEqual(literals(css), []);
  const scale = [...css.matchAll(/--(?:fs-\w+|r(?:-\w+)?):\s*(\d+)px/g)].map(m => Number(m[1]));
  assert.deepEqual(scale, [12, 13, 14, 16, 20, 28, 12, 8, 4]);
});

test("every custom property the stylesheet reads without a fallback is set somewhere", () => {
  const script = readFileSync(path.join(assets, readdirSync(assets).find(name => /^app\.[0-9a-f]{10}\.js$/.test(name))), "utf8");
  const set = new Set([...(css + script).matchAll(/(--[\w-]+)["'`]?\s*[:,\]]/g)].map(m => m[1]));
  const missing = [...new Set([...css.matchAll(/var\((--[\w-]+)\)/g)].map(m => m[1]))].filter(name => !set.has(name));
  assert.deepEqual(missing, []);
});

test("the check itself catches each kind of literal", () => {
  for (const rule of ["font-size: 13px", "font-size: 12px !important", "font-size: .9em", "font-size: small", "font-size: 3cqw", "font: 600 small var(--font)", "color: rebeccapurple", "font: 600 12px var(--font)", "font: 600 1rem/1 var(--mono)",
    "border-radius: 6px", "border-top-left-radius: 9px", "border-radius: 0 7px 7px 0", "color: #fff", "background: rgba(0, 0, 0, .1)", "color: oklch(0.8 0.1 80)",
    "border: 1px solid white", "color: color-mix(in srgb, darkorange 20%, transparent)"]) {
    assert.equal(literals(`a { ${rule}; }`).length, 1, rule);
    assert.equal(literals(`@media print { a { top: 0; ${rule} } }`).length, 1, rule);
  }
  assert.deepEqual(literals(`a { --x: #fff; font: inherit; font-size: max(16px, 1em); font: 700 var(--fs-s)/1.2 var(--mono);
    border-radius: 0 3px 3px 0; border-radius: 50%; color: currentColor; background: Highlight; white-space: nowrap; /* color: #fff; */ }`), []);
});
