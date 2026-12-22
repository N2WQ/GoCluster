// Writes site/replay/session.jsonl: made-up traffic for "Replay the pilot capture".
//
//   node scripts/generate-replay.mjs          write the file
//   node scripts/generate-replay.mjs --check  fail if the file differs
//
// The seed is fixed, so the output is always the same. No station here is real:
// every call ends in QRA to QUZ, which administrations do not normally issue
// because those letters are Q codes. Countries, zones and grid squares are real
// places; activity, signal reports and path ratings are invented (ADR-0452).
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const SPOT = ["type", "id", "time", "freq", "obsFreq", "band", "mode", "modeProv", "report", "comment", "cwSpeeds", "events", "source", "node", "human", "beacon", "conf", "confPct", "dx", "de", "toxic", "path", "glyph", "clubRank", "clubScope"];
const STATION = ["call", "adif", "country", "cont", "cq", "itu", "state", "grid", "gridDerived", "grid2", "iaru"];
const GLYPH = { HIGH: ">", MEDIUM: "=", LOW: "<", UNLIKELY: "-", CLOSED: "#", INSUFFICIENT: " " };

// Call area, DXCC number, country, continent, CQ zone, ITU zone, state, grid, IARU region, Club Log rank.
const PLACES = [
  ["K1", 291, "United States", "NA", 5, 8, "MA", "FN42", 2, 330], ["W3", 291, "United States", "NA", 5, 8, "PA", "FN20", 2, 330],
  ["N4", 291, "United States", "NA", 5, 8, "NC", "FM05", 2, 330], ["W6", 291, "United States", "NA", 3, 6, "CA", "CM87", 2, 330],
  ["K9", 291, "United States", "NA", 4, 8, "IL", "EN61", 2, 330], ["VE3", 1, "Canada", "NA", 4, 4, "ON", "FN03", 2, 325],
  ["KP4", 202, "Puerto Rico", "NA", 8, 11, null, "FK68", 2, 255], ["PY2", 108, "Brazil", "SA", 11, 15, null, "GG66", 2, 300],
  ["LU5", 100, "Argentina", "SA", 13, 14, null, "GF05", 2, 285], ["CE3", 112, "Chile", "SA", 12, 14, null, "FF46", 2, 262],
  ["VP8", 141, "Falkland Islands", "SA", 13, 16, null, "GD18", 2, 142], ["G4", 223, "England", "EU", 14, 27, null, "IO91", 1, 329],
  ["DL5", 230, "Fed. Rep. of Germany", "EU", 14, 28, null, "JO62", 1, 334], ["F6", 227, "France", "EU", 14, 27, null, "JN18", 1, 328],
  ["I2", 248, "Italy", "EU", 15, 28, null, "JN45", 1, 333], ["EA5", 281, "Spain", "EU", 14, 37, null, "IM99", 1, 332],
  ["SP7", 269, "Poland", "EU", 15, 28, null, "KO01", 1, 327], ["OK2", 503, "Czech Republic", "EU", 15, 28, null, "JN89", 1, 324],
  ["SM5", 284, "Sweden", "EU", 14, 18, null, "JO89", 1, 316], ["OH2", 224, "Finland", "EU", 15, 18, null, "KP20", 1, 312],
  ["UT5", 288, "Ukraine", "EU", 16, 29, null, "KO50", 1, 326], ["CN8", 446, "Morocco", "AF", 33, 37, null, "IM63", 1, 236],
  ["5Z4", 430, "Kenya", "AF", 37, 48, null, "KI88", 1, 188], ["V51", 464, "Namibia", "AF", 38, 57, null, "JG87", 1, 176],
  ["ZS6", 462, "Republic of South Africa", "AF", 38, 57, null, "KG33", 1, 268], ["JA1", 339, "Japan", "AS", 25, 45, null, "PM95", 3, 331],
  ["HL2", 137, "Republic of Korea", "AS", 25, 44, null, "PM37", 3, 245], ["VU2", 324, "India", "AS", 22, 41, null, "MK82", 3, 238],
  ["HS0", 387, "Thailand", "AS", 26, 49, null, "OK03", 3, 232], ["VK3", 150, "Australia", "OC", 30, 59, null, "QF22", 3, 310],
  ["ZL2", 170, "New Zealand", "OC", 32, 60, null, "RE78", 3, 290], ["KH6", 110, "Hawaii", "OC", 31, 61, null, "BL11", 2, 280],
  ["YB1", 327, "Indonesia", "OC", 28, 54, null, "OI33", 3, 265],
];
// Band, share of traffic, segments [mode, share, low kHz, high kHz], and how well each continent is heard (0 closed to 5 favorable).
const BANDS = [
  ["160m", 3, [["CW", 1, 1812, 1838]], { NA: 4.2, EU: 2.6, SA: 1.8, AF: 1.2, AS: 0.4, OC: 0.6 }],
  ["80m", 7, [["CW", 5, 3505, 3560], ["FT8", 2, 3573, 3575.5], ["LSB", 1, 3700, 3790]], { NA: 4.6, EU: 3.4, SA: 2.6, AF: 2.0, AS: 0.8, OC: 1.4 }],
  ["60m", 1, [["FT8", 1, 5357, 5359]], { NA: 4, EU: 3, SA: 2, AF: 2, AS: 1, OC: 1 }],
  ["40m", 16, [["CW", 7, 7002, 7038], ["RTTY", 1, 7040, 7046], ["FT8", 3, 7074, 7076.5], ["LSB", 2, 7130, 7195]], { NA: 4.6, EU: 4.0, SA: 3.2, AF: 2.6, AS: 1.6, OC: 2.4 }],
  ["30m", 7, [["CW", 4, 10103, 10125], ["FT8", 2, 10136, 10138.5]], { NA: 4.2, EU: 4.0, SA: 3.2, AF: 2.8, AS: 2.0, OC: 2.4 }],
  ["20m", 26, [["CW", 7, 14003, 14060], ["FT8", 4, 14074, 14076.5], ["RTTY", 1, 14082, 14092], ["USB", 4, 14155, 14290]], { NA: 3.6, EU: 4.6, SA: 4.0, AF: 3.6, AS: 2.8, OC: 2.8 }],
  ["17m", 9, [["CW", 4, 18070, 18092], ["FT8", 2, 18100, 18102.5], ["USB", 1, 18120, 18160]], { NA: 3.0, EU: 4.4, SA: 4.2, AF: 3.8, AS: 2.6, OC: 2.8 }],
  ["15m", 14, [["CW", 5, 21005, 21055], ["FT8", 3, 21074, 21076.5], ["USB", 3, 21210, 21330]], { NA: 2.6, EU: 4.2, SA: 4.6, AF: 4.0, AS: 2.0, OC: 3.0 }],
  ["12m", 5, [["CW", 2, 24892, 24912], ["FT8", 2, 24915, 24917.5]], { NA: 1.8, EU: 3.4, SA: 4.2, AF: 3.6, AS: 1.4, OC: 2.4 }],
  ["10m", 11, [["CW", 3, 28005, 28055], ["FT8", 3, 28074, 28076.5], ["USB", 4, 28420, 28590]], { NA: 1.6, EU: 3.2, SA: 4.4, AF: 3.8, AS: 0.8, OC: 2.2 }],
  ["6m", 1, [["FT8", 1, 50313, 50315.5]], { NA: 2.4, EU: 0.6, SA: 1.6, AF: 0.4, AS: 0, OC: 0 }],
];
const TALK = ["", "", "UP 2", "loud here", "CQ DX", "5 and 9", "QSX 2 up", "nice signal", "weak but clear"];

// mulberry32: small, repeatable and good enough for sample data.
export function random(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6D2B79F5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Records for `count` spots, `stepMs` apart from `start` (Unix ms). `history` puts a page of older spots after that many live ones. */
export function traffic({ seed = 452, count = 360, start = Date.UTC(2026, 11, 20, 14, 0, 0), stepMs = 350, login = "K1ABC-9", node = "G0CLTR-1", history = 40 } = {}) {
  const next = random(seed), int = n => Math.floor(next() * n), pick = list => list[int(list.length)];
  const weighted = (list, weight) => { let x = next() * list.reduce((sum, item) => sum + weight(item), 0); return list.find(item => (x -= weight(item)) < 0) || list.at(-1); };
  const suffix = () => "Q" + "RSTU"[int(4)] + String.fromCharCode(65 + int(26));
  const station = (place, skimmer) => ({ rank: place[9], cont: place[3], rec: [place[0] + suffix() + (skimmer ? "-#" : ""), place[1], place[2], place[3], place[4], place[5], place[6], place[7], false, place[7].slice(0, 2), place[8]] });
  const ns = t => String(BigInt(Math.round(t)) * 1000000n);
  const spotters = Array.from({ length: 48 }, (_, i) => station(PLACES[i % PLACES.length], i % 4 !== 3));
  const skimmers = spotters.filter(s => s.rec[0].endsWith("-#")), people = spotters.filter(s => !s.rec[0].endsWith("-#"));
  let active = [];

  function signal(t) {
    active = active.filter(s => t - s.last < 45000);
    // A little over a third of reports are another spotter hearing the same station.
    if (active.length > 6 && next() < 0.38) { const s = pick(active); s.last = t; s.heard++; return s; }
    const [band, , segments, reach] = weighted(BANDS, b => b[1]);
    const [mode, , low, high] = weighted(segments, s => s[1]);
    // One place per country area, with the common ones heard more often.
    const dx = station(weighted(PLACES, p => p[9] > 300 ? 3 : 1), false);
    const freq = mode === "FT8" ? low + next() * (high - low) : Math.round((low + next() * (high - low)) * (mode === "CW" ? 10 : 2)) / (mode === "CW" ? 10 : 2);
    const level = reach[dx.cont] + (next() - 0.5) * 1.8;
    const path = next() < 0.04 ? "INSUFFICIENT" : level < 0.6 ? "CLOSED" : level < 1.6 ? "UNLIKELY" : level < 2.8 ? "LOW" : level < 3.9 ? "MEDIUM" : "HIGH";
    const s = { band, mode, dx, path, level, freq: Number(freq.toFixed(2)), wpm: 18 + int(18), last: t, heard: 1 };
    active.push(s);
    return s;
  }
  function report(t, id, old) {
    const s = signal(t), human = s.mode === "USB" || s.mode === "LSB" || next() < 0.05;
    const de = pick(human ? people : skimmers).rec, ft8 = s.mode === "FT8";
    const snr = human ? null : Math.round(ft8 ? -20 + s.level * 5 + next() * 6 : 4 + s.level * 4 + next() * 10);
    const conf = human ? (s.heard > 1 ? "S" : "?") : next() < 0.025 ? "C" : next() < 0.02 ? "B" : s.heard > 2 ? "V" : s.heard > 1 ? "P" : weighted([["V", 5], ["P", 3], ["S", 3], ["?", 1]], c => c[1])[0];
    const pct = { V: 95, P: 78, S: 55, C: 88, B: 30, "?": 20 }[conf];
    const source = human ? "MANUAL" : ft8 ? (next() < 0.5 ? "FT8" : "PSKREPORTER") : "RBN";
    return [old ? "h" : "s", old ? null : id, ns(t), s.freq, null, s.band, s.mode, human ? "comment_explicit" : "source", snr,
      human ? pick(TALK) : s.mode === "FT8" ? "" : "CQ", s.mode === "CW" && !human ? [s.wpm + " WPM"] : [], [], source, node, human, false,
      conf, old ? null : pct, s.dx.rec, de, false, old ? null : s.path, old ? null : GLYPH[s.path], s.dx.rank, "world"];
  }
  const page = Array.from({ length: 25 }, (_, i) => report(start - 3600000 + i * 97000, null, true));
  active = [];
  const out = [
    ["hello", 1, { node, login, server: "GoCluster", time: ns(start), limits: { spotBytes: 4726748, nodeBytes: 256, dxCountryBytes: 256, deCountryBytes: 256 } }],
    ["schema", "s", 2, SPOT], ["schema", "station", 1, STATION],
  ];
  for (let i = 0; i < count; i++) {
    out.push(report(start + (i + 1) * stepMs, i + 1, false));
    if (i + 1 === history) out.push(["hb", { count: page.length, older: false }], ...page, ["he", "exhausted", null, { unreadable: false, hadMatches: true }]);
  }
  return out;
}

const text = () => traffic().map(record => JSON.stringify(record)).join("\n") + "\n";
if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const file = new URL("../site/replay/session.jsonl", import.meta.url);
  if (!process.argv.includes("--check")) writeFileSync(file, text());
  else if (readFileSync(file, "utf8") !== text()) { console.error("site/replay/session.jsonl is not what this script writes. Run it without --check."); process.exit(1); }
}
