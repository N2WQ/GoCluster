# Publish the GoCluster website

The `gocluster-site` Worker serves the [GoCluster website](https://www.n2wq.com/).
Everything in `site/` is public. The console has its own Worker and release
procedure in the [console runbook](../gocluster-pilot/PRODUCTION.md).

## Source files

- `site/index.html` and nested `index.html` files provide the site pages.
- `site/assets/` holds shared scripts, styles, fonts, icons, and guide screenshots.
- `site/filter-lab/` contains the browser demo and its sample-data bundles.
  Keep the bundles together. Update the filenames and HTML references when
  changing an asset whose name contains a content hash.
- Pages load their stylesheets and scripts with a version query, such as
  `assets/site.css?v=2`. Increase the number on every page that loads a file
  whenever `site.css`, `app.js` or a page's own stylesheet or script changes,
  so browsers do not combine new pages with old cached styles.
- `brand/` holds the sources for the generated brand files. They are not
  published. `brand/make_land_svg.py` builds the homepage map outline
  `site/assets/land.<hash>.svg` from world-atlas 2.0.2 `land-110m.json`
  (Natural Earth 1:110m land, public domain; world-atlas is ISC licensed),
  available from `https://cdn.jsdelivr.net/npm/world-atlas@2.0.2/land-110m.json`
  with SHA-256 `ead5f68119c49a9250902e7da303bcb209341bbb8fefe7369a439b48b704658a`.
  The script refuses any other input and writes the same bytes each time. When
  the outline changes, update its file name in `site/index.html`.
  `brand/render.cjs` renders `favicon.ico`, the app icons and `og.png` from
  `site/favicon.svg`, `brand/app-icon.svg` and `brand/og.html` with headless
  Microsoft Edge and playwright-core 1.56.1. Filter Lab loads a copy of
  `favicon.svg` under a content-hashed name; replace that copy and its link
  when the icon changes.
- `site/_headers` and `site/_redirects` are parsed by Cloudflare. The redirects
  send `/console` to the live console and `/lab` to the Filter Lab.

## Page dates

Use the later of the page's first Cloudflare upload and its latest substantive
edit for its last-updated timestamp. Use a full ISO 8601 timestamp with a UTC
offset, such as `2026-11-28T17:56:51-05:00`.

Use the same timestamp in each page-level JSON-LD `dateModified` field, in the
visible date's `<time datetime>` attribute, in the sitemap's `lastmod`, and in
the `article:modified_time` meta tag on pages with `og:type` set to `article`.
The date printed for readers is the timestamp's calendar day in that offset,
formatted as `28 November 2026`.

When updating an existing page, review the content changes and Git author
timestamp for the edit. Include a page-specific asset change when it changes
what the page delivers. Rebuilds, redeployments, and date bookkeeping do not
advance a page's edit date. Where an article has `datePublished`, use its
first public publication timestamp. The application's own publication date
records the software release.

The initial site assets were uploaded at `2026-11-28T17:56:51-05:00` in Worker
version `f85893bf-e59f-45d5-87fb-e04dca967544`. The first verified public load
of those assets at `www.n2wq.com` was at `2026-11-28T18:07:23-05:00`.

The console pictures in the guide and on the home page come from
[`guide-pictures.cjs`](../gocluster-pilot/scripts/guide-pictures.cjs), which
uses made-up traffic and opens no network connection. After a visible console
change, retake them, look at each one, change the `?v=` on their links, and copy
the marker positions it prints into `assets/homepage.css`. Browsers keep guide
pictures for 7 days, so an unchanged link can show an old picture.

Run `python check-page-dates.py` from this directory before previewing. Review
the edited pages against their source history too. The checker compares the
published date fields and cannot tell whether a content edit left all of them
at the same old timestamp.

## Preview a release

From a clean checkout of the candidate commit, enter `cloudflare/gocluster-site/`.
Wrangler 4.167.0 serves the files directly. Use `npx wrangler@4.167.0 dev`
for local checks and `npx wrangler@4.167.0 preview` for the Cloudflare preview.
Verify account access with `npx wrangler@4.167.0 whoami`.

For a new Worker, enable its `workers.dev` Preview URL first. If bootstrapping
with Wrangler, deploy from a temporary copy of the release with the `[[routes]]`
block omitted. Then create the preview using the committed configuration.

Check the preview's HTTP status, `X-Robots-Tag: noindex`, and all sitemap pages.
Test missing URLs, the two redirects, and representative CSS, JavaScript, and
images. Open the desktop and mobile navigation. Follow a recipe into Filter Lab,
confirm it loads the recipe and shows sample spots, and check the browser Network
panel for attempted connections to the live cluster.

## Publish and verify

1. Confirm the Cloudflare account and the `gocluster-site` Worker. Record the
   Git commit and the currently serving version from
   `npx wrangler@4.167.0 deployments list` if the site is already live.
2. For the first release, inspect the `www.n2wq.com` record in Cloudflare DNS.
   Save its settings for rollback and coordinate removal of any existing CNAME
   immediately before attaching the Custom Domain. Cloudflare provisions the
   replacement record and HTTPS certificate through the deployment.
3. From the reviewed commit, run `npx wrangler@4.167.0 deploy` and record the
   deployed version. Check the public HTTPS site in a private browser window.
   Verify the sitemap and canonical URLs, compare representative asset bytes to
   the release commit, and follow the link to the live console.

## Roll back

For a first-launch routing failure, detach `www.n2wq.com` from this Worker and
restore the prior DNS record. For later releases, use
`npx wrangler@4.167.0 rollback <previous-version-id>` and repeat the public checks.
Reconcile the Git revision before deploying again.
