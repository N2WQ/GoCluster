# GoCluster production browser console

Open the [production console](https://ui.n2wq.com/). Choose **Live** and enter your callsign and SSID. Use the same callsign and SSID as your logger to share its profile. **Replay** plays made-up spots without a cluster connection. Live is public and uses the same callsign login as Telnet.

The [Privacy Policy](site/privacy.html) link below the callsign field opens in a new tab. You can read it before connecting or during Live or Replay.

The dot on the turquoise GoCluster signal at the top left shows your cluster connection state: white means not connected (including Replay), yellow means connecting, and green means connected. Select the signal to open the login dialog. The console uses locally served Atkinson Hyperlegible Mono for radio data and Atkinson Hyperlegible Next for controls and descriptive text. The blue globe beside the server version marks a browser-only session. Blue arrows mean a browser and a Telnet logger are connected on the same callsign and SSID and share one profile.

A second browser using the same callsign and SSID takes over the browser connection. The logger stays connected. The displaced browser offers **Reconnect** so you can take over manually. For an ordinary connection loss the browser tries to reconnect automatically, with up to eight attempts shared across short-lived reconnects. A connection that stays live for 60 seconds earns a fresh set of attempts.

If a connection fails to open, the console schedules the next attempt without checking the home page. The public console needs no Cloudflare sign-in. Only the older protected address offers **reopen the console** in the Connect dialog and connection banner. Use that link if you need to sign in again. It reloads the page in the same tab. You can also wait for the next retry or choose **Retry now** in the banner.

For routine changes, releases, verification and rollback, follow the [production update runbook](PRODUCTION.md). The setup instructions below are for provisioning or restoring the cluster host.

## Recent spots at login

On each Live login or reconnect the console requests one page of up to 250
matching reports across all bands (`SH DX 250`). Once the profile and page
arrive, reports less than 15 minutes old can fill Spots, the band buttons,
Openings and the vertical bandmap. Select a band to see its map. A busy
band can account for most of the page. A quiet band can still be empty.
If history is unavailable, live delivery continues.

A history clock beside a call marks an archived report. These reports appear
below the live rows, newest first, outside repeat groups. The live arrival
rate, draft Spots preview and filter meter use live traffic alone. The band
buttons and Openings still follow their own preview and filter rules.
History has no path ratings, so a local rule requiring a high rating may
exclude a report the node returned. Turning off SELF keeps your own archived
spots out of the four views. You can still see them in History.

The History tab keeps the original page. Searching or loading older pages
there won't add reports to the other views. The deployment setting
`gocluster-startup-history` defaults to 250. A smaller count limits the request
and 0 disables it. See [ADR-0472](../../docs/decisions/ADR-0472-console-startup-history.md).

## Save filter edits

Open **Filters** and review your unapplied changes before choosing **Apply**. If the profile changes while you are editing, choose **Keep my edits** to bring your draft up to date. For example, if you edited rule 1 and someone added rule 2, the review shows your edit to rule 1 and preserves rule 2. **Start over** discards the draft.

If both edits changed the same rule differently, the console shows the current rule and your earlier edit. Enter the expression you want and choose **Set rule** for that number, or choose **Delete rule** to remove it. For a conflicting switch, select **On**, **Off**, or **Node default**. Apply becomes available once every conflict is resolved and there is a valid change to save.

The console reads the profile back after saving. If confirmation fails, your draft stays open. Use **Reload profile** if prompted, review the latest values, and decide whether to apply again. A failed confirmation can occur after the node has already saved the change.

## Back up and restore filters and settings

Connect **Live**, finish any grid edits and apply or discard pending filter edits. Open **Settings → Backup & restore**, or choose **Backup & restore** in **Filters**.

- **Save backup** downloads the current profile as a dated YAML file. Keep it private. It includes your callsign, grid and profile information. A file marked `-unsaved` contains live changes that the node has yet to save. If offered temporary defaults, keep your previous backup until the node operator recovers the saved profile.
- **Restore from file** checks a backup with the node before changing anything. You can also use a complete schema 7 configuration previously copied from **Advanced** and saved as UTF-8 text. Compare the callsigns and grids. **Automatic** means the node will try to determine the grid for the destination callsign. Choose **Save current backup first** if you want a way back, then **Restore backup** or **Cancel**.

Restoring replaces both GO and CC filters, their switches and the station settings for the current callsign and SSID. A logger using the same login shares these changes. Named presets and browser preferences such as the theme, columns and watch list stay as they are. The web console requires GO. If a backup selects CC as the active dialect, disconnect the browser and use the [schema 7 Telnet restore](../../docs/cc-dialect.md#yaml-and-backups).

If the profile changes during review, select the file again and check the new comparison. If the connection drops during restore, the node might have saved the change. Reconnect, use **Settings → Advanced → Reload** and check the current configuration before trying again. The console never resends a restore automatically.

## Toolbar and band counts

The toolbar groups the three view icons (Spots, History and Openings) and the spot controls. Hover over an icon
or tab to it to read its label. The Pause icon changes to Resume while delivery
is paused, and its label shows the remaining time.

The row below the toolbar summarizes up to two Show or Hide rules. Selecting
the summary opens Filters. In **Settings → Readability → Show filter summary**,
select **Off** to free space above the band strip. The browser remembers your
choice. The toolbar funnel and **F** still open Filters. The row appears when
needed for a draft notice or a continent selection you can clear.

In **Settings → Readability → Spots header spacing**, choose **Tight** for a
shorter toolbar and one-line band buttons in the desktop Spots view. Counts,
the live rate and the pause indicator fit on the same line. When every band
button fits, they share one width with counts at the right edge; otherwise each
keeps its own width. After counts change, equal widths return only once they
have fitted for 30 seconds, so the strip does not flip back and forth. **Standard** shows
the band activity charts. Touch and narrow layouts use the standard band strip.
The browser remembers this preference alongside the separate **Row density**
setting for the spot list.

In **Settings → Readability → Band buttons**, choose **Only with spots** to
remove bands that have no matching reports in the counted window (normally the
last 15 minutes). The band you
are viewing and bands showing the heard-you ear stay. **All bands**, the
default, keeps every band your rules allow.

A band button shows the Club Log symbol of the best-ranked station among the
spots it counts, for ranks up to 100, in the same Top 10, Top 50 and Top 100
shapes as Spots and the bandmap. Hover the button to see the rank. The symbol
never keeps a band on the strip; only spots, the band you are viewing and the
heard-you ear do.

Choose **Small** under **Row density** for 28 px desktop Spots rows at Normal
text size, including in Replay. **Text size** controls text and interface scale.
At Normal, operational data uses 14 px in Spots, History rows, the band strip,
the bandmap and Openings on desktop and mobile. Row density changes spacing.
Large and Extra large still scale the console. Navigation, controls and branding
keep their own typography.
History, touch, and narrow layouts use your last **Comfortable** or **Compact**
selection.

A valid draft updates the summary and the band strip under **Previewing unapplied
rules**. An invalid, stale, or conflicting draft leaves both on the last confirmed
rules. The rule preview meter in **Filters** checks up to 4,000 reports
from the browser's buffer, choosing the most recent arrivals that are less
than 15 minutes old. It says **newest 4,000** when more reports qualify.
Live uses the reported time when available. Replay uses the time the spot
arrived in the browser. Future reports count only once their time arrives.
The meter can take about five seconds to reflect arrivals or expiry.

On a live connection the browser holds only spots your applied filters let through, so
when a draft can let in more (a new or wider Show rule, a removed or narrower
Hide rule, or a switch turned on) the meter drops its "vs applied" change and
says those spots can't be counted until you apply. Drafts that only narrow
keep the change. Replay has no applied profile and uses the same time and
report limits on the capture as it plays. See [ADR-0440](../../docs/decisions/ADR-0440-quiet-console-machinery.md)
and [ADR-0458](../../docs/decisions/ADR-0458-filter-preview-window.md).

During a valid draft preview, Spots automatically dims the received spots the
draft would hide and labels each with the reason. Apply or discard the draft to
return to the ordinary spots list. Replay previews work the same way using spots
from the capture. While Spots still shows an Openings cell's band and
continent, it hides those spots instead (see [Read the Openings grid](#read-the-openings-grid)).

The band strip hides a band when the Show/Hide rules rule out the entire band.
Quiet bands and bands whose eligibility depends on an actual spot stay in the
strip unless **Band buttons** is set to **Only with spots**. A count represents matching reports in the browser's buffer with
timestamps in the last 15 minutes. The buffer keeps the newest 30,000 received
reports, enough for 15 minutes at about 1,400 spots per minute with headroom.
**All** adds the displayed band counts and, while connected live, shows the
live spots-per-minute arrival rate (or `paused` while delivery is paused). The
rate is an average with a one-minute half-life, so recent spots count most and
it eases down rather than dropping when spots stop. It starts fresh when live
delivery starts, reconnects or resumes after a pause, and reads about right
within about 10 seconds.
Counts of 10,000 or more show in whole thousands rounded down, such as `21k`;
the tooltip has the exact number. When the buffer has had to drop reports from
the last 15 minutes, **All** shows how many minutes it still covers, such as
`9 min`, and the tooltips say the buffer is full. Otherwise **All** shows no
window; the tooltips say "in 15 minutes". While you edit
a draft, the counts follow it once you pause typing for 0.3 seconds; Apply,
Discard, presets and profile changes update them at once.
A spot that gets through solely because of **SELF** can still appear in Spots.
Band counts use ordinary matching with SELF bypass disabled and count only
matches even while Spots shows dimmed preview rows. When your selected band
becomes excluded, the display returns to **All**.

When the current filter profile is unavailable, the console keeps the band
buttons available and labels the counts unavailable. A native CC session shows
counts only when you preview a valid GO draft, which the preview notice labels as GO.
Replay plays its spots as if they were arriving now, so ages, band counts,
Openings and the bandmap fill as it runs. Spot details keep the recorded time in
the Time tooltip, and replayed History rows show their recorded times.

The bundled capture is about two minutes of made-up traffic written by
[`scripts/generate-replay.mjs`](scripts/generate-replay.mjs). Its callsigns end
in `QRA` to `QUZ`, which are not normally issued. After changing the script, run
it, then update the manifest's hash and size for `replay/session.jsonl`.

## Read the Band Map

In **Spots**, select one band to see the vertical bandmap and Openings
side by side on wider screens. On a phone (760 px wide or narrower) a
**Spots · Bandmap · Openings** switch under the band buttons shows one of them
at a time, and the browser remembers your choice. Both use the latest qualifying report per callsign from
the last 15 minutes, with room for 30,000 reports across all bands. Live reports have priority.
Your rules, search, range and map mode buttons apply to both panels.
CW and SSB start enabled. Unknown modes appear when any mode is on.
The total includes stations outside the visible scroll area. Antarctica
and Unknown appear when needed so every station belongs to one badge.
Click a badge to list its stations in Spots, subject to your row limit.
Clear the continent filter with ×.

A bold call marks a station active for three minutes. For live reports the
clock starts on arrival in your browser. For archived reports it starts at
the original report time. The row fades at three minutes and again at six. A newer spot brings it back. The header
counts the active stations, for example **18 of 43 active**; select that button
to see only those, and again to see all. Hover over a station to see when it was
last spotted. This shows who is being spotted and does not prove who is calling:
a station can look active for up to three minutes after it leaves, a weak one can
fade while still calling, and every row fades within three minutes if the
connection drops or live spots are paused. The frequency range beside the button
is left out where it does not fit; hover over the band name to read it. See
[ADR-0454](../../docs/decisions/ADR-0454-active-station-bolts.md) and
[ADR-0455](../../docs/decisions/ADR-0455-bandmap-fade-replaces-bolts.md).

Fold the Openings section to one line with its eye button, and use the button
again to show it. The browser remembers this for every band. The folded line
counts the stations on every continent card. A continent you clicked stays in
effect and its dot stays on the folded line; clear it with ×
in the bandmap header or the status line. On wider screens the rail's ‹ button
still collapses the whole rail.

Every station sits at its own frequency. Where stations are close together the
scale stretches to give each row room, and empty stretches get shorter; the
tick labels follow the stretch and a "≈" mark shows each shortened gap. With
no stations the scale is even. The − and + buttons set the overall size. Rows
are 20 pixels tall with a mouse on a wide window and 24 pixels on touch screens
or narrow windows, the same rule as the Spots list. A row takes a second line
only for a split or when its readings would crowd the call.

The thin strip beside the map shows the whole band on an even scale. Darker
marks mean more stations, and the box shows the part of the band in view.
Click the strip to glide there or drag it to move at once. With the strip
focused, the Up and Down arrows and Page Up and Page Down move one screen at a
time, and Home and End go to the band edges.

Select **10m** in the band strip to choose its frequency range. **Lower**
opens at 28.000–28.700 MHz and includes 28.700 MHz. **Upper** shows frequencies
above 28.700 through 29.700 MHz. Select a station on the map to see its spot details.

The standalone horizontal map has been retired. An old `#bandmap` bookmark
opens Spots in a fresh session. In an open console, an unknown view leaves
the current view in place.

## Read the Openings grid

Openings shows the bands your rules allow, including quiet bands, even when the
band strip shows only bands with spots. Each
cell covers one band and DX continent. The main number counts distinct spotted
callsigns in the last 15 minutes that pass your filters, counting each callsign
once at its latest passing spot on that band regardless of mode.

Use **Openings tags** above the grid to group the colored tags under each
number by **Country**, **CQ zone** or **ITU zone**. The browser remembers your
choice and starts with Country. **Country** shows rated DXCC entities (or CQ
zones for `K`, `VE`, `UA9`, `VK`, and `PY` when a zone is known). Sicily (`IT9`)
contributes to Italy (`I`) in Europe, and African Italy appears as `IG9` in
Africa. **CQ zone** and **ITU zone** show one tag per zone across every country
in the cell, such as `CQ14 12` or `ITU28 3`. A zone that spans two continents,
such as CQ 20 (Greece in Europe, Israel in Asia), appears in each column with
that continent's stations. Zones come from the callsign prefix database, not
the station's location: a W6 call operating from Florida still counts as CQ 3.
The console does not show a station's ITU zone anywhere else.

Each cell shows up to five rated tags, ordered best-rated first and then by
distinct station count (zone tags then by zone number), with `+N` when more
rated groups exist. Each tag's color uses the best path rating reached by at
least two of its rated stations (or the single station's rating when only one
is rated), in the same path colours as the Spots path tiles: in VOACAP order, pale blue,
blue, green, orange as the path opens, with Closed as a dashed outline
(ADR-0443).
Unrated stations appear in the `N not rated` footnote rather than as tags. A
rated station with no known zone, or no known country in Country mode, counts
in the main number without a tag.

Beside the switch, a note names the grid used for path ratings or asks you to
set one. While you have unapplied filter edits, the note adds **Using your
edited filters**, or **Edited filters can't be read yet** when an edited rule
can't be read and the grid is empty. The grid follows your edits even when the
summary says **Showing applied rules**. Draft edits reach the grid once you
pause typing, as for band counts. When the browser's buffer covers less than
15 minutes, the legend and cell lists say how many minutes it covers. Select a
cell to open Spots focused on that band and DX continent.

While Spots shows exactly the selected cell's band and continent, it lists the
stations that cell counted: one row per station at the same latest report,
from the same retained reports, filters, search, and 15-minute window. Reports
your filters reject are hidden rather than dimmed, rows age out with the grid,
and **Group repeats** has no effect. As in the grid, an edited draft governs
the list even when it is invalid, stale, or conflicting and the summary stays on
the last confirmed rules; an invalid draft leaves the list empty. A native CC
session applies the GO rules locally here. The footer says when any of these
apply, and the list shows the newest 250 rows (the Spots row limit) when more stations count.

When you select a continent in the grid or beside the vertical map, the
band strip and the `[` and `]` shortcuts keep that continent selected.
For example, after **10m to Europe**, choose **All** for ordinary European
spots across bands, or **20m** for European spots on 20m. A band count
can include reports from other continents even when the list is empty.

Return to **10m** to see the current stations from the original selection.
A grid cell covers the whole band. A continent card uses the map's current
range and modes. Reports that aged out while you were away stay out.

Clear **DX in Europe** to see all continents on the current band. To reset
both controls while a continent is selected, choose the **Spots** toolbar
icon. Leaving the view also clears the selection. Both keep your rules and
search. **Show all** in an empty list clears the search too.

## Adjust the spot table

The default desktop order is Time, Mode, DX, kHz, SNR, Conf, Path, Azimuth, Spotter, Where and Club Log. Via, Comment and Distance start hidden. Enable Comment to see inline CW speeds and split indicators when available. Saved column positions and explicit visibility choices take precedence.

On a desktop, drag the vertical separator on a resizable heading such as DX. Fixed columns such as kHz have no separator. Drag the label to reorder it. Spots and History share the layout in this browser. Use **Reset columns** in Settings to restore the default layout. On phones, spots use stacked rows.

On wider screens, Spots and History show the columns that fit the list. The rest are hidden in this order until there is room: Comment, Distance, Club Log, Via, Azimuth, Spotter, SNR, Time, Where, Conf, Mode, Path. DX and kHz always stay; if even they do not fit, the list scrolls sideways. A column you turn on can stay hidden for this reason, so close the details or Filters panel, or fold Openings with **‹**, to make room.

Columns you have widened shrink toward their normal minimum before any column hides, and return to your width when there is room. Dragging an edge saves only that column. Older versions saved every resizable width on the first drag; use **Reset columns** once to clear those.

While Spotter is hidden, or turned off, the count for a repeat group and the spotter of each expanded report appear in the DX column. Expanded reports then leave out the "watch" and "you" tags, which stay on the group's own row. A long callsign can be cut short there; its full form is in the tooltip and the spot details.

**Spotter** is the callsign that reported the spot. **Via** shows where GoCluster got the report, such as **RBN**, **PSKr** (PSK Reporter), **DXs** (DX Summit), a peer node's callsign, or **Local**. Use **Settings → Display → Columns** to show or hide each column independently.

The optional **Club Log** column shows a spot’s Most Wanted rank. A world rank uses the overall list when the band and mode have no separate list. The spot details identify which list supplied the rank. On nodes that advertise support, use a rule such as `CLUBLOG<=50` to show ranked spots in the top 50.

Under **Settings → Display → Columns**, show or hide **Azimuth** and **Distance** independently. Azimuth is on by default and shows the initial short-path bearing clockwise from true north. Distance is off by default. Use **Distance units** to switch between kilometers and miles. Both columns estimate the short path between your operating grid and the DX grid, using the center of each four- or six-character locator. A dash indicates an unavailable value, and `≈` marks an estimate that uses a derived locator.

On a short screen, scroll the page to move between the views and the command console. You can also scroll within the Spots list to read older rows. If new spots arrive while that list is paused, select the **newer spots** button to resume. Scroll within an open drawer or dialog to reach its actions. On a short window or a touch screen wider than a phone, a focused band's Openings rail and bandmap match the Spots list's height and scroll on their own.

At the top of Spots, new rows glide in together. A repeat moves its group to the top. Updates wait while you press a row so you can finish the click. Scroll down to pause and return to the top to resume. A large burst catches up in one movement. With reduced motion enabled on your device, updates appear immediately.

On the vertical bandmap, switching bands or 10m ranges takes you to the first plotted station, or the start of an empty range. When stations arrive, leave or move, the row at the top of the view stays where it is; if that station leaves, the next row you could see stays instead. A view at the very top stays at the top. Mouse wheel steps glide, while fine scrolling and touch gestures use the browser’s own scrolling. Ctrl+wheel zooms around the center frequency. Reduced motion disables the added glides.

The Time column in Spots shows a spot's age, such as `38s` or `4m`, for ten minutes, then the clock time. Hover for the full UTC time. A row that can group shows when its latest report arrived; reports inside an open group, and rows that never group, show the time the spotter's report carries, so `4s` can open to `3m`. Those ages follow this computer's clock. History always shows clock time.

In **History**, a search covers the band selected in the band strip, or every band with **All**, and the status line names it. Selecting a band button opens Spots, so return to History afterwards. Leaving an Openings cell, or a continent picked in the Openings rail, clears the band.

The call confidence badge shows `B` in red and `C` in blue. `V`, `P` and `S` are neutral badges, and `?` is a dashed outline with no fill. An unrated spot shows a neutral dot. Red is kept for faults, so it never marks a good path (ADR-0439).

In Spots, **Group repeats** combines human and automated reports of the same DX callsign, band and mode. Each matching arrival renews the 60-second window. Reports arriving at 0, 45 and 75 seconds can share a row. After more than 60 seconds of inactivity, a new report starts another row and the old one stays until it leaves the list. The whole group must fit within 250 Hz for CW and RTTY, 500 Hz for USB and LSB, or 100 Hz for other eligible modes. A series of small frequency changes cannot widen that span. If two groups fit, the one created more recently takes the report.

**Latest arrivals first** uses the time the browser received each eligible spot, including the first report. Replay uses playback arrivals. The row shows the latest frequency and spotter, even if a delayed report arrives. Click the DX callsign for that report's details. The best SNR, call confidence and path indicator are selected independently from reports still in the list. Their tooltips identify the contributing spotters. These values and the count can fall as reports leave the list.

Click **×3** to expand reports from three distinct spotter callsigns. **×1** means one spotter reported more than once. Expanded reports show their original times and individual frequencies. Human comments remain visible even when the Comment column is hidden. An expanded group stays open as it moves while at least two reports remain. Turn grouping off for individual spots with their original times in newest-first order. This browser remembers your choice.

## Read the spot card outlook

Click a DX callsign on a supported band in Live. The **Propagation clock**
compares the station's path to your grid in the spotted mode. It includes
all bands the node forecasts, even when your filters hide them. The shipped
configuration has ten rings from 160 m inside to 10 m outside, including
60 m. The spotted band has an outline. The Path tile above the clock
continues to show the spot's rating.

Read clockwise from 00 UTC at the top. The hand shows current UTC. Hover
or tap a cell to see its band, date, hour and both directions. With keyboard
focus on the clock, use left and right for hours and up and down for rings.
Escape returns to the spotted band and current hour. Touch controls also
let you step between adjacent cells. Switch between **Two-way**, **I hear
them** and **They hear me** without requesting another forecast.

The colours match Path. A dashed outline means predicted closed. A dotted
outline means no rating, including past hours and hours beyond the node's
forecast window. The default is 24 hours starting at the current UTC hour.
Reopen the spot to refresh an older forecast. Complete results are reused
until the next :00 or :30 UTC boundary for the same target, mode and
station settings. The node uses the spot's grid or, if missing, its callsign.

[See the illustrated clock and full spot drawer](https://www.n2wq.com/start/web-console/#details).
If you see the original single-band strip, reload the page and reconnect.
Check that the running node and console both support the clock. Upgrading
the Worker alone leaves the cluster executable unchanged. No new YAML
setting is needed for an existing working outlook.

Replay, unsupported modes and nodes without outlook support show neither.
See [ADR-0470](../../docs/decisions/ADR-0470-propagation-clock.md).

## See who hears you

On a live connection to a node that advertises it, the console asks the node
for its WHOSPOTSME summary once a minute while the page is visible. The
toolbar chip reads, for example, **Heard in 7 countries · 2 bands**. When
nobody has reported your call it shows a grey ear alone; hover it or use a
screen reader to hear **Heard in 0 countries**. Select it
to list each band with its report count and leading continents; select a band
to open it. Counts are reports of your call, not distinct spotters.

An ear beside a DX call in Spots, the vertical bandmap or a live spot card means
that the station's country reported your call on that band in the node's
window. Hover it to read, for example, `DL heard you 14 times on 20m in the
last 10 minutes`. Band tiles with reports show an ear too. History rows and
your own call never show one, and ears follow the latest summary.

In the single-band view, the Heard me block sits below the Openings cards.
Choose a continent to see its top five countries, and **+N** for the rest.
Select a country to list the spotters from spots of your call that this
browser received; the footer says how many of the node's reports that covers.
Choices in the block do not filter the spot list. Fold it to one line with its
eye button; the browser remembers this for every band. If the node stops
answering, the summary is dropped after two minutes and the chip shows
**Heard in —**. Replay and older nodes show none of this. See
[ADR-0428](../../docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md).

## Connect the production node

1. In the correct Cloudflare account, attach `ui.n2wq.com` to the `gocluster-pilot` Worker as a Custom Domain. Serve the public hostname without an Access sign-in. Keep Worker preview URLs disabled. [Cloudflare Workers Custom Domains](https://developers.cloudflare.com/workers/configuration/routing/custom-domains/)
2. Restore the WebSocket-capable GoCluster binary, private configuration and persistent data on the cluster host. The active runtime configuration uses `web.enabled: true`, `listen_address: "127.0.0.1:8080"`, and `hostname: "gocluster-pilot.n2wq-api.workers.dev"` under `web`. The Worker sends that hostname to GoCluster on the private tunnel. The shipped heartbeat is 30 seconds and the connection limit is 32. Restore the operator's values. Supply `GOCLUSTER_WEB_EDGE_SECRET` in the cluster process environment before starting it. The shared random value must be 32–256 printable non-space ASCII characters. Keep it in the operator's secret store. [Runtime configuration](../../data/config/README.md)
3. Reconnect the existing tunnel. In Cloudflare's tunnel settings select the connector instructions for the replacement host's OS and run the provided install command on the **cluster host**. Treat its token as a secret. Check connector health. Every connector for this tunnel must reach the production listener on its own loopback interface. The Worker uses a private VPC service. [Cloudflare connector installation](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/get-started/create-remote-tunnel/)
4. From this Worker directory, inspect and reuse the configured HTTP VPC service. If rebuilding it, register the service against the actual tunnel UUID. The account must have permission to manage the Connectivity Directory. [VPC service configuration](https://developers.cloudflare.com/workers-vpc/configuration/vpc-services/)

   ```powershell
   npx wrangler vpc service create gocluster-pilot-origin --type http --http-port 8080 --ipv4 127.0.0.1 --tunnel-id <TUNNEL_UUID>
   ```

5. If the service was recreated, use its returned service UUID in the deployment configuration.

   ```toml
   [[vpc_services]]
   binding = "CLUSTER_ORIGIN"
   service_id = "<ACTUAL_VPC_SERVICE_UUID>"
   ```

6. For provisioning or authorized rotation, supply the matching secret to the Worker at Wrangler's interactive prompt. Coordinate rotation with the cluster process because both ends must match. Ordinary console releases reuse the existing secret. Follow the [production update runbook](PRODUCTION.md) for testing and deployment.

   ```powershell
   npx wrangler secret put CLUSTER_EDGE_SECRET
   ```

To exercise the successful upgrade locally, run the Worker against a temporary loopback WebSocket server with the same workerd compatibility date. The test-only packages can live outside the checkout.

```powershell
$testDeps = Join-Path ([System.IO.Path]::GetTempPath()) "gocluster-worker-tests"
npm install --prefix $testDeps miniflare@5.20261123.0-beta ws@8.21.0
$env:NODE_PATH = Join-Path $testDeps "node_modules"
node --test test/worker.test.mjs test/workerd.cjs
```

## Verify the live session

The console header shows the build version followed by the IPv4 observed by
the Worker when the console connects. An IPv6-only visitor sees the build
version alone. The local launcher reports its forwarded loopback address.

Open the production hostname in a private browser window and confirm the console opens without an Access prompt. Select Live and connect with a dedicated test callsign and SSID. In the browser network panel, the same-host `/ws` request should receive HTTP 101. Confirm the profile loads, record a new spot with its timestamp and callsign, and request History. The cluster's client address for the connected callsign should match the visitor's actual public IP. A Telnet session with the same test callsign and SSID receives the browser's address in its connection notice. Check both IPv4 and IPv6 when available.

The Worker checks the browser's public Origin and sends the fixed private Host and Origin, the upgrade, the visitor address and the edge secret to GoCluster. GoCluster checks the two address headers for agreement and rejects malformed addresses and mismatches. If the live handshake fails, use the HTTP status to narrow the issue. A 403 can indicate an Origin, address or secret mismatch. A 503 can indicate a missing binding or secret. A 502 can indicate that the tunnel, HTTP origin or WebSocket handshake failed. Check the tunnel health and loopback listener on the cluster host. Capture only the status and sanitized diagnostics.

Use the [rollback procedure](PRODUCTION.md#rollback) for a failed site deployment.
