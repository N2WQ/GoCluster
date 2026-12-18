// Render the GoCluster brand PNGs and favicon.ico from their sources with
// headless Microsoft Edge. Run from cloudflare/gocluster-site/:
//   NODE_PATH=<dir with playwright-core 1.56.1> node brand/render.cjs
// Sources: site/favicon.svg (tab icon), brand/app-icon.svg (square app
// icons, which phones round themselves) and brand/og.html (link preview).
"use strict";
const fs = require("fs");
const path = require("path");
const { pathToFileURL } = require("url");
const { chromium } = require("playwright-core");

const root = path.resolve(__dirname, "..");
const site = path.join(root, "site");
const out = (p) => path.join(site, p);

async function svgPng(page, svgFile, size) {
  const svg = fs.readFileSync(svgFile, "utf8");
  await page.setViewportSize({ width: size, height: size });
  await page.setContent(
    `<style>html,body{margin:0;background:transparent}svg{display:block;width:${size}px;height:${size}px}</style>${svg}`
  );
  return page.screenshot({ omitBackground: true });
}

// An .ico may hold PNG images directly (Windows Vista and later, all browsers).
function ico(pngs) {
  const head = Buffer.alloc(6 + 16 * pngs.length);
  head.writeUInt16LE(0, 0);
  head.writeUInt16LE(1, 2);
  head.writeUInt16LE(pngs.length, 4);
  let offset = head.length;
  pngs.forEach(({ size, data }, i) => {
    const e = 6 + 16 * i;
    head.writeUInt8(size >= 256 ? 0 : size, e);
    head.writeUInt8(size >= 256 ? 0 : size, e + 1);
    head.writeUInt16LE(1, e + 4);
    head.writeUInt16LE(32, e + 6);
    head.writeUInt32LE(data.length, e + 8);
    head.writeUInt32LE(offset, e + 12);
    offset += data.length;
  });
  return Buffer.concat([head, ...pngs.map((p) => p.data)]);
}

(async () => {
  const browser = await chromium.launch({ channel: "msedge" });
  const page = await browser.newPage({ deviceScaleFactor: 1 });
  const tab = out("favicon.svg");
  const app = path.join(__dirname, "app-icon.svg");
  const icoImgs = [];
  for (const size of [16, 32, 48]) icoImgs.push({ size, data: await svgPng(page, tab, size) });
  fs.writeFileSync(out("favicon.ico"), ico(icoImgs));
  fs.writeFileSync(out("assets/apple-touch-icon.png"), await svgPng(page, app, 180));
  fs.writeFileSync(out("assets/icon-192.png"), await svgPng(page, app, 192));
  fs.writeFileSync(out("assets/icon-512.png"), await svgPng(page, app, 512));
  await page.setViewportSize({ width: 1200, height: 630 });
  await page.goto(pathToFileURL(path.join(__dirname, "og.html")).href);
  await page.evaluate(() => document.fonts.ready);
  fs.writeFileSync(out("assets/og.png"), await page.screenshot());
  await browser.close();
  console.log("wrote favicon.ico, apple-touch-icon.png, icon-192.png, icon-512.png, og.png");
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
