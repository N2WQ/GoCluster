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
