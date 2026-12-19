# Propagation capture

GoCluster can capture accepted path-reliability observations and space-weather
snapshots for offline analysis. Capture is disabled when `DXC_PROP_CAPTURE_DIR`
is unset or empty. To enable it, set that environment variable to a writable
directory in the cluster process environment before starting the server. A
startup warning reports an invalid or unwritable directory; the server continues
with capture disabled. Check for `Prop capture enabled` in the startup log.

The writer produces hourly UTC `spots-YYYY-MM-DD-HH.csv.gz` files and daily UTC
`spaceweather-YYYY-MM-DD.jsonl` files. Spot rows are accepted path observations,
not a complete record of all spots or attempted receptions. CSV includes raw
receiver callsigns and locator information; protect the directory and any copies
according to your operating environment. Weather snapshots provide the state
recorded by the capture, not independent proof of forecast accuracy.

The producer uses a nonblocking queue of 16,384 entries. If it fills, observations
are dropped and periodic warnings report queue drops. File-open or write failures
produce separate warnings; the queue-drop count does not count every file failure.
The bounded queue limits memory, not accumulated disk usage. The capture writer
appends files and does not remove old captures: the operator is responsible for
monitoring available space and managing retention. No capture is guaranteed to be
complete, and these records alone do not prove physical path closure or model
calibration.

For offline evaluation options and their interpretation, see the
[propagation evaluator guide](../cmd/prop_loro/README.md).

## Station comparisons

After restarting an updated binary with capture enabled, look under
`enriched/dx-YYYY-MM-DD-HH.csv.gz` in the capture directory. Each file uses
the UTC observation hour. The first accepted row for an hour creates the file.
The original files and the single daily weather stream keep their formats.
Continue pointing existing replay tools at the capture root.

Each companion row contains all 14 original fields followed by two decimal
integers. Keep the full unsigned 64-bit value of the hash when importing CSV.

| Field | Meaning |
| --- | --- |
| `dx_hash` | Stable FNV-1a 64 hash of the normalized DX callsign at path admission, after any corrections already applied. Zero means unavailable. |
| `frequency_hz` | Nearest whole hertz from the retained raw RBN CW CQ value, then the separately observed RF value, then the operational cluster frequency. Zero means no usable value. |

A callsign may be shared or normalized and the hash can collide. Treat it as
sensitive. Frequencies can reflect source rounding or prior correction. For
causal analysis use strictly earlier `arrived_unix` seconds. This is the
path-learning clock, with no ordering guarantee within a second. Do not join
files by row number. There is no backfill or change to live estimates.

## Capacity and recovery

Allow roughly double the previous spot storage or more, depending on compression.
Both streams share CPU and disk. The primary queue feeds a second nonblocking
16,384-row queue. Each writer retains up to two hourly files. Saturation of
the primary queue loses both copies. Secondary saturation drops the newest
companion copy. A file error in one stream can leave the other copy intact.

Check the enriched capture log for the affected UTC hour and periodic loss
summaries. The shutdown summary reports rows accepted by gzip, secondary
queue drops, skipped rows during backoff or after damage, and file errors.
Gzip acceptance does not guarantee durable storage. An open failure pauses
new companion attempts for one second. After a write, flush or close error,
treat that hour as suspect. This process skips that hour and earlier hours
and resumes with newer ones. Inspect and set aside damaged files with capture
stopped before restarting. Appending cannot repair a broken gzip member.

The companion requires Windows or Linux. Other builds continue original capture
and report unavailable link checks. Keep the directory private and use ordinary files on a filesystem that can
verify single links. Linked destinations are refused. Stop cleanly to drain
both queues and finish the gzip streams. Slow storage can delay shutdown.
To roll back, restart the previous binary after stopping cleanly. Existing
companion files remain on disk. Include them in retention and access controls.
