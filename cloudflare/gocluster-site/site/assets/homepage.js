/* Homepage only: grey-line map and the labelled sample spot feed.
   The page is complete without this script: the feed's first rows are in the
   HTML, and the grey-line labels stay hidden until the shading is drawn. */
(function () {
  "use strict";
  var map = document.getElementById("grey-map");
  var feed = document.getElementById("sample-feed");
  if (!map || !feed) return;

  var R = Math.PI / 180;
  var reduce = window.matchMedia && matchMedia("(prefers-reduced-motion: reduce)").matches;
  var canvas = document.getElementById("grey-night");
  var arcs = document.getElementById("grey-arcs");
  var tag = document.getElementById("grey-tag");

  /* ---------- grey line ----------
     Solar declination (Spencer series) and the equation of time. The fractional
     year is counted from 00:00 UTC on 1 January plus half a day; with that
     origin the results agree with NOAA's Solar Calculator to within 0.05
     degrees of declination across the year. The subsolar longitude follows
     from the equation of time. */
  function sunPosition(date) {
    var dayOfYear = (date - Date.UTC(date.getUTCFullYear(), 0, 0)) / 864e5; // 1.0 at 1 Jan 00:00Z
    var g = 2 * Math.PI / 365 * (dayOfYear - 0.5);
    var decl = 0.006918 - 0.399912 * Math.cos(g) + 0.070257 * Math.sin(g) - 0.006758 * Math.cos(2 * g)
      + 0.000907 * Math.sin(2 * g) - 0.002697 * Math.cos(3 * g) + 0.00148 * Math.sin(3 * g);
    var eotMinutes = 229.18 * (0.000075 + 0.001868 * Math.cos(g) - 0.032077 * Math.sin(g)
      - 0.014615 * Math.cos(2 * g) - 0.040849 * Math.sin(2 * g));
    var utcMinutes = date.getUTCHours() * 60 + date.getUTCMinutes() + date.getUTCSeconds() / 60;
    var lon = 180 - (utcMinutes + eotMinutes) / 4;
    lon = ((lon + 540) % 360) - 180;
    return { declination: decl / R, longitude: lon };
  }

  // Night shading on a 360x180 equirectangular grid: clear in daylight,
  // deepening through civil and nautical twilight to full night at -12 degrees.
  function drawNight() {
    var now = new Date();
    var sun = sunPosition(now);
    var ctx = canvas.getContext("2d");
    var img = ctx.createImageData(360, 180);
    var sd = Math.sin(sun.declination * R), cd = Math.cos(sun.declination * R);
    for (var y = 0; y < 180; y++) {
      var lat = (89.5 - y) * R, sl = Math.sin(lat), cl = Math.cos(lat);
      for (var x = 0; x < 360; x++) {
        var elev = Math.asin(sl * sd + cl * cd * Math.cos((x - 179.5 - sun.longitude) * R)) / R;
        var dark = elev > 0 ? 0 : elev < -12 ? 1 : -elev / 12;
        var i = (y * 360 + x) * 4;
        img.data[i] = 8; img.data[i + 1] = 12; img.data[i + 2] = 16;
        img.data[i + 3] = Math.round(dark * 190);
      }
    }
    ctx.putImageData(img, 0, 0);
    var hh = String(now.getUTCHours()).padStart(2, "0"), mm = String(now.getUTCMinutes()).padStart(2, "0");
    document.getElementById("grey-time").textContent =
      now.toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" }) + ", " + hh + ":" + mm + " UTC";
    document.getElementById("grey-label").hidden = false;
    document.getElementById("grey-note").hidden = false;
  }

  /* ---------- sample spots ----------
     Fixed sample data in the shipped 76-character telnet layout. Not live. */
  var SPOTS = [
    { de: "DL1ABC-#", from: [51, 10], fq: "14023.40", dx: "K1ABC", to: [41.7, -72.7], m: "CW", r: "22 dB", p: ">", g: "FN31", c: "V", t: "1826Z" },
    { de: "W3ABC-#", from: [39, -77], fq: "7012.00", dx: "JA1XYZ", to: [35.7, 139.7], m: "CW", r: "14 dB", p: "=", g: "PM95", c: "V", t: "1827Z" },
    { de: "PY2XYZ", from: [-23.5, -46.6], fq: "28074.00", dx: "EA8XYZ", to: [28.1, -15.4], m: "FT8", r: "-8 dB", p: ">", g: "IL18", c: "P", t: "1828Z" },
    { de: "VE3XYZ-#", from: [44, -79], fq: "21025.00", dx: "ZS6ABC", was: "ZS6ADC", to: [-26, 28], m: "CW", r: "18 dB", p: "=", g: "KG44", c: "C", t: "1829Z" },
    { de: "G4ABC", from: [52, -1], fq: "14195.00", dx: "VK2XYZ", to: [-33.9, 151], m: "SSB", r: "", p: "<", g: "QF56", c: "S", t: "1830Z" },
    { de: "JA1ABC-#", from: [35.7, 139.7], fq: "10115.00", dx: "9V1XYZ", to: [1.3, 103.8], m: "CW", r: "25 dB", p: ">", g: "OJ11", c: "?", t: "1831Z" },
    { de: "K9ABC-#", from: [41.9, -87.6], fq: "3525.00", dx: "LU1ABC", to: [-34.6, -58.4], m: "CW", r: "9 dB", p: "<", g: "GF05", c: "V", t: "1832Z" },
    { de: "OH2ABC-#", from: [60.2, 24.9], fq: "18072.00", dx: "VE3XYZ", to: [44, -79], m: "CW", r: "16 dB", p: "=", g: "FN03", c: "P", t: "1833Z" }
  ];
  var CONF = { V: "Stronger result", P: "Probable or contested", S: "Single-level result", C: "Corrected", "?": "Unconfirmed", B: "Correction rejected" };
  var SHOWN = 6;

  function esc(s) { return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;"); }
  function spaces(n) { return n > 0 ? new Array(n + 1).join(" ") : ""; }

  // Columns (0-based): frequency ends at 25, DX call at 27, mode at 39,
  // path symbol at 62, grid at 64, confidence at 69, time at 71.
  function spotHTML(s) {
    var prefix = "DX de " + s.de + ":";
    var head = prefix + spaces(25 - prefix.length - s.fq.length);
    var mid = spaces(39 - 27 - s.dx.length);
    var comment = s.m + (s.r ? " " + s.r : "");
    var tail = spaces(62 - 39 - comment.length);
    var cls = s.c === "?" ? "q" : s.c;
    var line =
      '<span class="dim">' + esc(head) + '</span><span class="fq">' + s.fq + "</span>  " +
      '<span class="dx">' + s.dx + "</span>" + mid + esc(s.m) +
      (s.r ? '<span class="dim"> ' + esc(s.r) + "</span>" : "") + tail +
      '<span class="pth">' + esc(s.p) + '</span> <span class="dim">' + s.g + "</span> " +
      '<abbr class="badge b-' + cls + '" title="' + CONF[s.c] + '">' + esc(s.c) + '</abbr> <span class="dim">' + s.t + "</span>";
    var note = s.was ? '<span class="was">corrected from ' + s.was + "</span>" : "";
    return '<div class="spot"><span class="line">' + line + "</span>" + note + "</div>";
  }

  // Great-circle path in map coordinates (x = lon + 180, y = 90 - lat),
  // split where it crosses the antimeridian.
  function greatCircle(a, b) {
    function v(p) { return [Math.cos(p[0] * R) * Math.cos(p[1] * R), Math.cos(p[0] * R) * Math.sin(p[1] * R), Math.sin(p[0] * R)]; }
    var p = v(a), q = v(b);
    var w = Math.acos(Math.min(1, p[0] * q[0] + p[1] * q[1] + p[2] * q[2]));
    var pts = [];
    for (var i = 0; i <= 64; i++) {
      var t = i / 64, k1 = Math.sin((1 - t) * w) / Math.sin(w), k2 = Math.sin(t * w) / Math.sin(w);
      var x = k1 * p[0] + k2 * q[0], y = k1 * p[1] + k2 * q[1], z = k1 * p[2] + k2 * q[2];
      pts.push([Math.atan2(y, x) / R + 180, 90 - Math.atan2(z, Math.hypot(x, y)) / R]);
    }
    var segs = [[pts[0]]];
    for (var j = 1; j < pts.length; j++) {
      if (Math.abs(pts[j][0] - pts[j - 1][0]) > 180) segs.push([]);
      segs[segs.length - 1].push(pts[j]);
    }
    return segs.map(function (s) { return "M" + s.map(function (pt) { return pt[0].toFixed(1) + " " + pt[1].toFixed(1); }).join("L"); }).join("");
  }

  var NS = "http://www.w3.org/2000/svg";
  function svgEl(name, attrs) {
    var el = document.createElementNS(NS, name);
    for (var k in attrs) el.setAttribute(k, attrs[k]);
    return el;
  }

  function drawPath(s, animate) {
    arcs.querySelectorAll(".arc,.end").forEach(function (e) { e.classList.add("old"); });
    arcs.querySelectorAll(".src").forEach(function (e) { e.remove(); });
    while (arcs.querySelectorAll(".arc").length > 4) {
      arcs.querySelector(".arc").remove();
      arcs.querySelector(".end").remove();
    }
    var x = s.to[1] + 180, y = 90 - s.to[0];
    var arc = svgEl("path", { d: greatCircle(s.from, s.to), "class": "arc" });
    arcs.append(arc,
      svgEl("circle", { "class": "end", r: "1.6", cx: x, cy: y }),
      svgEl("circle", { "class": "src", r: "1.1", cx: s.from[1] + 180, cy: 90 - s.from[0] }));
    if (animate && arc.animate) {
      var len = arc.getTotalLength();
      arc.style.strokeDasharray = len;
      arc.animate([{ strokeDashoffset: len }, { strokeDashoffset: 0 }], { duration: 900, easing: "ease-out" });
    }
    tag.textContent = s.dx + " " + s.fq;
    tag.style.left = (x / 360 * 100) + "%";
    tag.style.top = (y / 180 * 100) + "%";
    tag.hidden = false;
  }

  var next = 0;
  function push(animate) {
    var s = SPOTS[next++ % SPOTS.length];
    feed.insertAdjacentHTML("beforeend", spotHTML(s));
    var rows = feed.querySelectorAll(".spot");
    rows.forEach(function (r) { r.classList.remove("new"); });
    rows[rows.length - 1].classList.add("new");
    while (feed.querySelectorAll(".spot").length > SHOWN) feed.firstElementChild.remove();
    drawPath(s, animate);
  }

  drawNight();
  setInterval(drawNight, 60000);

  // Replace the static rows with the same rows drawn by the script, then
  // keep the sample cycling unless the reader prefers reduced motion.
  feed.textContent = "";
  for (var k = 0; k < SHOWN; k++) push(false);
  if (!reduce) setInterval(function () { if (!document.hidden) push(true); }, 2600);
})();
