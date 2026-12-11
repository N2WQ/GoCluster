// GoCluster Filter Lab bootstrap.
// Runs the real GoCluster web console (same filter builder, rule engine and
// spot views) against generated sample spots instead of a live connection.
// Nothing is sent anywhere; changes live only in this browser tab.
"use strict";
(function () {
  const LOGIN = "K1LAB";
  const GRID = "FN31";
  const rnd = (a, b) => a + Math.random() * (b - a);
  const ri = (a, b) => Math.floor(rnd(a, b + 1));
  const pick = arr => arr[Math.floor(Math.random() * arr.length)];
  function wpick(pairs) { let t = 0; for (const p of pairs) t += p[1]; let r = Math.random() * t; for (const p of pairs) { if ((r -= p[1]) <= 0) return p[0]; } return pairs[pairs.length - 1][0]; }
  const LETTERS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";

  window.GC_LAB_MAKE = function () {
    const G = GC;
    function latLon(g) {
      const s = (g || "").toUpperCase();
      if (!/^[A-R]{2}[0-9]{2}/.test(s)) return null;
      return { lat: (s.charCodeAt(1) - 65) * 10 - 90 + Number(s[3]) + 0.5, lon: (s.charCodeAt(0) - 65) * 20 - 180 + Number(s[2]) * 2 + 1 };
    }
    // Same in-browser approximation the console uses for its rule preview.
    function nearbyFor(userGrid) {
      const u = latLon(userGrid);
      return spot => {
        if (!u) return false;
        const lim = ["160m", "80m", "60m"].includes(spot.band) ? 6 : 2.2;
        for (const g of [spot.dxGrid, spot.deGrid]) { const p = latLon(g); if (p && Math.abs(p.lat - u.lat) <= lim && Math.abs(p.lon - u.lon) <= lim * 2) return true; }
        return false;
      };
    }
    function km(a, b) {
      const p = latLon(a), q = latLon(b); if (!p || !q) return 0;
      const r = Math.PI / 180, d = Math.sin((q.lat - p.lat) * r / 2) ** 2 + Math.cos(p.lat * r) * Math.cos(q.lat * r) * Math.sin((q.lon - p.lon) * r / 2) ** 2;
      return 12742 * Math.asin(Math.sqrt(d));
    }

    // ------------------------------------------------------------ sample world
    const ENT = DATA.ENTITIES;
    const iaruOf = cont => (cont === "EU" || cont === "AF") ? 1 : (cont === "NA" || cont === "SA") ? 2 : 3;
    function station(e, call, gi) {
      const g = e[5][gi == null ? ri(0, e[5].length - 1) : gi];
      return { call, adif: e[1], country: e[2], cont: e[3], cq: g[1], itu: null, state: g[2] || null, grid: g[0], gridDerived: false, grid2: g[0].slice(0, 2), iaru: iaruOf(e[3]) };
    }
    function newCall(e) {
      const p = pick(e[4]);
      const needsDigit = !/\d$/.test(p);
      let suffix = "";
      const n = ri(1, 3);
      for (let i = 0; i < n; i++) suffix += LETTERS[ri(0, 25)];
      return p + (needsDigit ? ri(0, 9) : "") + suffix;
    }
    const entWeights = ENT.map(e => [e, e[6]]);
    const DX_POOL = [];
    for (let i = 0; i < 420; i++) { const e = wpick(entWeights); DX_POOL.push(station(e, newCall(e))); }
    const SKIMMERS = [];
    const skimmerHomes = ["K", "K", "K", "K", "VE", "DL", "DL", "G", "OH", "SM", "JA", "VK", "PY", "ZS", "EA", "I", "UA", "HA", "OK", "4X"];
    for (let i = 0; i < 48; i++) { const label = pick(skimmerHomes); const e = ENT.find(x => x[0] === label); SKIMMERS.push(station(e, newCall(e) + "-#")); }
    const HUMANS = [];
    for (let i = 0; i < 160; i++) { const e = wpick(entWeights); HUMANS.push(station(e, newCall(e))); }
    const PSKR = [];
    for (let i = 0; i < 80; i++) { const e = wpick(entWeights); PSKR.push(station(e, newCall(e))); }

    const BANDS = [["20m", 24], ["40m", 18], ["15m", 12], ["10m", 9], ["80m", 9], ["17m", 6], ["30m", 6], ["12m", 3], ["160m", 4], ["6m", 5], ["60m", 1.5], ["2m", 1.5]];
    const FT8 = { "160m": 1840, "80m": 3573, "60m": 5357, "40m": 7074, "30m": 10136, "20m": 14074, "17m": 18100, "15m": 21074, "12m": 24915, "10m": 28074, "6m": 50313, "2m": 144174 };
    const FT4 = { "80m": 3575.5, "40m": 7047.5, "30m": 10140, "20m": 14080, "17m": 18104, "15m": 21140, "12m": 24919, "10m": 28180, "6m": 50318 };
    function segFreq(band, kind) {
      const segs = (DATA.SEGMENTS[band] || []).filter(s => s[2] === kind);
      const s = segs.length ? pick(segs) : (DATA.SEGMENTS[band] || [[DATA.BAND_PLAN[band][0], DATA.BAND_PLAN[band][1]]])[0];
      return Math.round(rnd(s[0] + 1, s[1] - 1) * 10) / 10;
    }
    const PATH_CLASSES = ["HIGH", "MEDIUM", "LOW", "UNLIKELY", "CLOSED", "INSUFFICIENT"];
    function pathFor(dx, band) {
      if (Math.random() < 0.18) return "INSUFFICIENT";
      const d = km(GRID, dx.grid);
      const low = ["160m", "80m", "60m"].includes(band), high = ["10m", "12m", "6m", "2m"].includes(band);
      let score = 3.4 - d / 6000 - (low ? 0.6 : 0) - (high && d > 3000 ? 0.8 : 0) + rnd(-0.9, 0.9);
      if (score > 2.6) return "HIGH"; if (score > 1.7) return "MEDIUM"; if (score > 0.8) return "LOW"; if (score > 0.1) return "UNLIKELY"; return "CLOSED";
    }
    const EVENT_COMMENTS = { POTA: () => `POTA ${pick(["K", "VE", "G", "DL", "I"])}-${ri(1000, 9999)}`, SOTA: () => `SOTA ${pick(["W1/HA", "W7A/MN", "G/LD", "HB/BE", "VK3/VC"])}-${String(ri(1, 99)).padStart(3, "0")}`, IOTA: () => `IOTA ${pick(["NA", "EU", "OC", "AF", "AS"])}-${String(ri(1, 199)).padStart(3, "0")}`, WWFF: () => `WWFF ${pick(["KFF", "DLFF", "GFF", "ONFF"])}-${String(ri(1, 9999)).padStart(4, "0")}` };

    let seq = 0;
    function makeSpot(t) {
      const band = wpick(BANDS);
      const kind = wpick([["skimmer", 58], ["pskr", 17], ["human", 23], ["beacon", 1.2], ["self", 0.8]]);
      let dx, de, mode, freq, snr = null, comment = "", source, human = false, beacon = false, events = [], cwSpeeds = [], wpm = 0;
      if (kind === "beacon") {
        const b = pick(DATA.BEACONS);
        const e = ENT.find(x => x[1] === b[3]) || ENT[0];
        dx = { ...station(e, b[0], 0), grid: b[2], grid2: b[2].slice(0, 2) };
        de = pick(SKIMMERS); mode = "CW"; freq = b[1] + Math.round(rnd(-0.2, 0.2) * 10) / 10; snr = ri(4, 30); source = "RBN"; beacon = true; comment = "NCDXF B";
        return finish();
      }
      dx = kind === "self" ? station(ENT.find(x => x[0] === "K"), LOGIN, 0) : pick(DX_POOL);
      if (kind === "skimmer" || kind === "self") {
        de = pick(SKIMMERS); source = "RBN";
        mode = wpick([["CW", 86], ["RTTY", 14]]);
        if (["2m"].includes(band) && Math.random() < 0.5) mode = "CW";
        freq = segFreq(band, mode === "CW" ? "cw" : (DATA.SEGMENTS[band] || []).some(s => s[2] === "data") ? "data" : "cw");
        snr = ri(3, 42); wpm = mode === "CW" ? ri(16, 38) : 0; cwSpeeds = wpm ? [String(wpm)] : [];
        comment = pick(["CQ", "CQ", "CQ", "DX", "TEST", ""]);
      } else if (kind === "pskr") {
        de = pick(PSKR); source = "PSKREPORTER";
        mode = band === "6m" && Math.random() < 0.15 ? "MSK144" : wpick([["FT8", 76], ["FT4", 18], ["FT2", 2], ["JS8", 2], ["PSK", 2]]);
        if (mode === "FT8") freq = FT8[band] + Math.round(rnd(0.2, 2.9) * 10) / 10;
        else if (mode === "FT4" && FT4[band]) freq = FT4[band] + Math.round(rnd(0.2, 2.8) * 10) / 10;
        else freq = segFreq(band, "data");
        if (mode === "FT4" && !FT4[band]) mode = "FT8";
        snr = ri(-24, 12);
      } else {
        de = pick(HUMANS); human = true; source = wpick([["PEER", 70], ["UPSTREAM", 20], ["MANUAL", 10]]);
        mode = wpick([["CW", 34], ["SSB", 38], ["FT8", 9], ["", 12], ["RTTY", 4], ["SSTV", 1], ["FT4", 2]]);
        if (mode === "SSB") { mode = ["160m", "80m", "60m", "40m"].includes(band) ? "LSB" : "USB"; if (band === "60m") mode = "USB"; }
        if (mode === "FT8") freq = FT8[band] + Math.round(rnd(0.3, 2.8) * 10) / 10;
        else if (mode === "FT4") { if (FT4[band]) freq = FT4[band] + 1; else { mode = "FT8"; freq = FT8[band] + 1; } }
        else freq = segFreq(band, mode === "CW" ? "cw" : mode === "RTTY" ? "data" : mode === "" ? pick(["cw", "phone"]) : "phone");
        comment = pick(DATA.HUMAN_COMMENTS);
        if (mode && Math.random() < 0.15) snr = ri(-20, 30);
        if (Math.random() < 0.09) { const ev = wpick([["POTA", 60], ["SOTA", 20], ["IOTA", 12], ["WWFF", 8]]); events = [ev]; comment = EVENT_COMMENTS[ev](); }
        if (!mode) mode = "UNKNOWN";
      }
      return finish();

      function finish() {
        const fband = G.freqToBand(freq) === "???" ? band : G.freqToBand(freq);
        const exempt = mode === "MSK144" || mode === "PSK";
        let conf = "", confPct = null;
        if (!exempt) {
          conf = beacon ? "V" : human ? wpick([["?", 30], ["S", 34], ["P", 18], ["V", 14], ["C", 2], ["B", 2]]) : wpick([["V", 44], ["P", 20], ["S", 12], ["?", 11], ["C", 8], ["B", 5]]);
          confPct = conf === "V" ? ri(80, 99) : conf === "P" ? ri(55, 79) : conf === "S" ? ri(35, 54) : conf === "?" ? ri(5, 34) : null;
        }
        const path = pathFor(dx, fband);
        const glyph = (DATA.PATH[path] || DATA.PATH.INSUFFICIENT)[0];
        seq++;
        const ms = Math.round(t);
        // Sample ranks are synthetic and stable for the same entity and list.
        const group = mode === "CW" ? 1 : mode === "USB" || mode === "LSB" ? 2 :
          ["FT8", "FT4", "FT2", "RTTY", "PSK", "JS8", "MSK144", "WSPR"].includes(mode) ? 3 : 0;
        const bandIndex = ["160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m", "6m"].indexOf(fband);
        const clubScope = dx.adif > 0 && dx.adif % 11 !== 0 ? (group && bandIndex >= 0 ? "band_mode" : "world") : null;
        const listKey = clubScope === "band_mode" ? bandIndex * 3 + group : 0;
        const clubRank = clubScope !== null ? 1 + (dx.adif * 13 + listKey) % 340 : null;
        return {
          id: seq, kind: "live", wireId: seq, timeNs: String(BigInt(ms) * 1000000n), t: ms,
          freq, obsFreq: null, band: fband, mode, modeProv: human ? "comment_explicit" : "source_explicit", snr, clubRank, clubScope,
          comment, cwSpeeds, wpm, events, source, feed: { MANUAL: "Local", RBN: "RBN", PSKREPORTER: "PSKReporter", UPSTREAM: "Upstream", PEER: "Peer" }[source] || source,
          node: window.GC_SHOT ? "" : "LAB", human, automated: !human, beacon, conf, confPct, toxic: false, path, glyph, dx, de,
          dxCall: dx.call, dxAdif: dx.adif, dxEntity: dx.country, dxCont: dx.cont, dxZone: dx.cq, dxState: dx.state, dxGrid: dx.grid,
          deCall: de.call, deCallStripped: de.call.replace(/-#$/, ""), deAdif: de.adif, deEntity: de.country, deCont: de.cont, deZone: de.cq, deState: de.state, deGrid: de.grid,
        };
      }
    }

    // ------------------------------------------------------------ the lab cluster
    class LabCluster extends CONN.Cluster {
      constructor() {
        super();
        // GC_SHOT renders the ordinary console chrome on the sample feed for
        // documentation screenshots; it is never set on the published lab.
        const shot = window.GC_SHOT || null;
        this.lab = !shot;
        this.mode = "live"; this.phase = "live";
        this.loginCall = shot ? shot.login : LOGIN; this.nodeCall = shot ? shot.node : "FILTER-LAB"; this.buildVersion = shot ? shot.version || "" : "";
        this.rev = 1;
        const defaultExpr = G.defaultRuleExpr();
        this.cfg = {
          revision: shot ? "1" : "lab-1",
          rules: [{ slot: 0, action: "pass", expr: defaultExpr }],
          switches: { beacon: "DEFAULT", self: "DEFAULT", announce: "DEFAULT", wwv: "DEFAULT", wcy: "DEFAULT", toxic: "DEFAULT" },
          settings: { dialect: "go", grid: GRID, noise: "SUBURBAN", dedupe: "SLOW", pathSamples: 0, solar: 0, cwSpeed: true },
          activeDialect: "go", effective: { grid: GRID }, session: {}, server: { path_min_observation_count: 21 },
          preset: { name: "", modified: false }, ccPreserved: false,
        };
        this.labPresets = new Map();
        this.presets = []; this.presetsLoaded = true;
        this.applyGeo();
        this.tryReport = this.applyTry();
      }
      // Strip recipe annotations only outside quoted rule operands. Preserve
      // trailing expression bytes for the same raw limits as the GO reader.
      recipeLine(raw) {
        let quoted = false;
        for (let i = 0; i < raw.length; i++) {
          if (raw[i] === '"') quoted = !quoted;
          if (!quoted && raw[i] === "#" && (i === 0 || /\s/.test(raw[i - 1]))) {
            return raw.slice(0, i).trim();
          }
        }
        return raw.trimStart();
      }
      recipeSlot(word) {
        const slot = Number(word);
        if (String(slot) !== word || slot < 0 || slot >= G.LIM.Slots) {
          throw new Error("Rule numbers must be 0–15.");
        }
        return slot;
      }
      // Recipe links open the Lab with "#try=" and one telnet command per line.
      applyTry() {
        const m = /(?:^#|&)try=([^&]*)/.exec(location.hash || "");
        if (!m) return null;
        let text = "";
        try { text = decodeURIComponent(m[1]); } catch (e) { return { ok: 0, errors: ["The recipe link could not be read."] }; }
        let set = this.appliedSet();
        const errors = [], done = [];
        const SW = { BEACON: "beacon", SELF: "self", ANNOUNCE: "announce", PC93: "announce", WWV: "wwv", WCY: "wcy" };
        for (const raw of text.split(/\r?\n/)) {
          const line = this.recipeLine(raw);
          if (!line || line.startsWith("#")) continue;
          const U = line.trimEnd().toUpperCase();
          let mm;
          try {
            if (U === "RESET FILTER" || U === "RESET FILTER RULE ALL") { set = null; done.push(line); }
            else if ((mm = /^RESET FILTER RULE ([0-9]{1,2})$/.exec(U))) { set = G.withoutRule(set, this.recipeSlot(mm[1])); done.push(line); }
            else if ((mm = /^(PASS|REJECT) +RULE(?: +([0-9]{1,2}))? +(.+)$/i.exec(line))) {
              const action = mm[1].toLowerCase();
              if (action === "reject" && mm[2] == null) throw new Error("REJECT RULE needs a rule number.");
              if (mm[2] == null && set?.some(r => r.def.slot === 0 && r.def.action === "reject")) {
                throw new Error("rule 0 is a REJECT; use PASS RULE 0 with your expression to replace it.");
              }
              const slot = mm[2] == null ? 0 : this.recipeSlot(mm[2]);
              // Only a successfully admitted whole-bank edit replaces the preview.
              set = G.withRule(set, { slot, action, expr: mm[3] }, RULES.resolve);
              done.push(line);
            }
            else if ((mm = /^(PASS|REJECT) (BEACON|SELF|ANNOUNCE|PC93|WWV|WCY)(?: ALL)?$/.exec(U))) { this.cfg.switches[SW[mm[2]]] = mm[1] === "PASS"; done.push(line); }
            else if ((mm = /^SET GRID ([A-R]{2}[0-9]{2}(?:[A-X]{2})?)$/i.exec(line))) { this.cfg.settings.grid = mm[1].toUpperCase(); this.cfg.effective.grid = this.cfg.settings.grid; done.push(line); }
            else if ((mm = /^SET NOISE (QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL)$/.exec(U))) { this.cfg.settings.noise = mm[1]; done.push(line); }
            else if (/^(SHOW|SH)\b|^RESUME$|^SAVE PRESET\b|^LOAD PRESET\b|^LIST PRESET$/.test(U)) { /* readbacks and presets: nothing to simulate */ }
            else throw new Error("not simulated here");
          } catch (e) { errors.push(`${line}: ${e.message}`); }
        }
        this.cfg.rules = (set || []).map(rule => rule.def);
        this._set = set;
        this.applyGeo();
        return { ok: done.length, errors };
      }
      get live() { return true; }
      get canWrite() { return true; }
      get ruleSlotCapacity() { return G.LIM.Slots; }
      applyGeo() {
        this.nearby = nearbyFor(this.cfg.settings.grid || GRID);
        this.operating = { cont: "NA", dxcc: 291 };
      }
      bump() { this.rev++; this.cfg.revision = (window.GC_SHOT ? "" : "lab-") + this.rev; this._set = undefined; }
      appliedSet() {
        if (this._set !== undefined) return this._set;
        let set = null;
        try { for (const r of this.cfg.rules) set = G.withRule(set, r, RULES.resolve); } catch (e) { set = null; }
        this._set = set; return set;
      }
      markModified() { if (this.cfg.preset.name) this.cfg.preset.modified = true; }
      async refreshConfig() { this.changed(); return this.cfg; }
      async patchFilter({ rules, switches }) {
        if (rules) this.cfg.rules = rules.map(r => ({ slot: r.slot, action: r.action, expr: r.expr })).sort((a, b) => a.slot - b.slot);
        if (switches) Object.assign(this.cfg.switches, switches);
        this.bump(); this.markModified(); this.changed();
        return { confirmed: true, cfg: this.cfg };
      }
      async patchSettings(patch) {
        const send = {};
        for (const [k, v] of Object.entries(patch)) if (v !== this.cfg.settings[k]) send[k] = v;
        if (send.dialect && send.dialect !== "go") throw new Error("The Filter Lab simulates the GO dialect only.");
        Object.assign(this.cfg.settings, send);
        if (send.grid != null) { this.cfg.effective.grid = send.grid; this.applyGeo(); this.sample = this.sample.slice(); }
        this.bump(); this.markModified(); this.changed();
        return { ...this.snapshot(), confirmed: true };
      }
      switchToGo() { return Promise.resolve(this.snapshot()); }
      listPresets() { this.presets = [...this.labPresets.keys()].sort().map(name => ({ name, dialect: "go" })); }
      async savePreset(n) {
        if (!this.labPresets.has(n) && this.labPresets.size >= 20) throw new Error("Preset limit reached (20).");
        this.labPresets.set(n, JSON.parse(JSON.stringify({ rules: this.cfg.rules, switches: this.cfg.switches, settings: this.cfg.settings })));
        this.cfg.preset = { name: n, modified: false }; this.listPresets(); this.bump(); this.changed();
        return { ok: true };
      }
      async loadPreset(n) {
        const p = this.labPresets.get(n); if (!p) throw new Error(`No preset named ${n}.`);
        const c = JSON.parse(JSON.stringify(p));
        this.cfg.rules = c.rules; this.cfg.switches = c.switches; Object.assign(this.cfg.settings, c.settings);
        this.cfg.effective.grid = this.cfg.settings.grid; this.applyGeo();
        this.cfg.preset = { name: n, modified: false }; this.bump(); this.changed();
        return { ok: true };
      }
      async deletePreset(n) {
        this.labPresets.delete(n); if (this.cfg.preset.name === n) this.cfg.preset = { name: "", modified: false };
        this.listPresets(); this.bump(); this.changed(); return { ok: true };
      }
      configYaml() {
        const r = this.cfg.rules.map(x => `      - slot: ${x.slot}\n        action: ${x.action}\n        expr: ${JSON.stringify(x.expr)}`).join("\n");
        return `# Filter Lab sample profile (not from a node)\nconfiguration:\n  filters:\n    go:\n      rules:\n${r || "      []"}\n`;
      }
      historySearch() { throw new Error("History search needs a live cluster. Open the console at ui.n2wq.com, or type SHOW DX 10 in telnet."); }
      historyCommand() { return this.historySearch(); }
      historyOlder() { return this.historySearch(); }
      async postSpot() { throw new Error("The Filter Lab does not post spots. Use the console at ui.n2wq.com or the DX command in telnet."); }
      pause(sec) { this.pausedUntil = Date.now() + sec * 1000; this.line("sys", `Live spots paused for ${sec} seconds. Missed spots are not replayed.`); this.changed(); }
      resume() { this.pausedUntil = 0; this.line("sys", "Live spots resumed."); this.changed(); }
      command(raw) {
        const line = String(raw || "").trim(); if (!line) return;
        this.line("out", line);
        const U = line.toUpperCase();
        if (/^PAUSE\b/.test(U)) { const n = parseInt(U.split(/\s+/)[1] || "30", 10); this.pause(Math.min(300, Math.max(1, n || 30))); return; }
        if (U === "RESUME") { this.resume(); return; }
        this.line("sys", "The Filter Lab doesn't run telnet commands. Build rules in the Filters panel; its Review step shows the matching PASS RULE and REJECT RULE commands to paste into telnet.");
      }
      connectLive() { this.line("sys", "This is the Filter Lab. Open https://ui.n2wq.com to connect to the live cluster."); }
      disconnect() {}
      retryNow() {}
      startReplayFromUrl() { this.line("sys", "Replay is not available in the Filter Lab."); }
      startReplay() { this.startReplayFromUrl(); }
      prop() { return null; }
      // ---------------------------------------------------------- spot flow
      deliver(batch) {
        this.sample.push(...batch);
        if (this.sample.length > 4000) this.sample.splice(0, this.sample.length - 4000);
        const set = this.appliedSet(), sw = this.cfg.switches, live = [];
        for (const s of batch) { const d = decideWith(set, sw, s); s.by = d.by; if (d.pass) live.push(s); }
        this.emit("sample", batch);
        if (live.length && !(this.pausedUntil > Date.now())) this.emit("spots", live);
      }
      startFeed() {
        const now = Date.now(), pre = [];
        for (let i = 0; i < 1100; i++) pre.push(makeSpot(now - 15 * 60e3 + (i / 1100) * 15 * 60e3 - rnd(0, 400)));
        pre.sort((a, b) => a.t - b.t);
        this.deliver(pre);
        const tick = () => {
          const n = wpick([[1, 60], [2, 28], [3, 12]]), b = [];
          for (let i = 0; i < n; i++) b.push(makeSpot(Date.now()));
          this.deliver(b);
          setTimeout(tick, ri(350, 1000));
        };
        setTimeout(tick, 600);
      }
    }
    return new LabCluster();
  };

  window.GC_LAB_START = function () {
    cluster.listPresets();
    S.snap = cluster.snapshot();
    S.connectOpen = false;
    const shot = window.GC_SHOT;
    S.drawer = shot ? shot.drawer || null : window.innerWidth > 760 ? "filters" : null;
    S.filterTab = "rules";
    if (!shot) cluster.line("sys", "Filter Lab: sample spots only. Nothing here is sent to a cluster.");
    cluster.startFeed();
    // The startup batch stands in for history, not arrivals: keep it out of the spots-per-minute rate.
    if (Array.isArray(S.rate)) S.rate.length = 0;
    const r = cluster.tryReport;
    if (r) {
      if (r.ok) toast(`Recipe loaded: ${r.ok} command${r.ok === 1 ? "" : "s"} applied to the sample feed.`);
      for (const e of r.errors) toast(e, "error");
    }
    notify(true);
  };

  window.GC_LAB_BANNER = function (html) {
    return html`<div class="conn-banner info lab-banner" role="status">
      <a class="lab-exit" href=${window.GC_LAB_HOME || "../"} target="_top">← Back to the GoCluster site</a>
      <span class="cb-text"><b>Filter Lab.</b> Spots and Club Log ranks are synthetic, and your rules stay in this browser tab. Build rules in <b>Filters</b>, apply them to see the feed change, then copy the matching commands from the review step into telnet, or use the same builder on the live cluster at <a href="https://ui.n2wq.com/" target="_blank" rel="noopener">ui.n2wq.com</a>.</span>
    </div>`;
  };
})();
