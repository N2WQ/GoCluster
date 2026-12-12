# Offline CW comparison

From the checkout root on Windows, build and replay one sealed UTC hour.

```powershell
go build -o .tmp/cw.exe ./cmd/prop_loro
.\.tmp\cw.exe -cw-comparison -capture-dir C:\src\gocluster\data\prop_capture_event2 -start 2026-12-11T14:00:00Z -fold 1 -out-dir .tmp/cw-results
```

The command prints the path of a new comparison.md next to comparison.json. Use only successful runs. Without the flag the ordinary LORO evaluator runs. No cluster process, network access, live configuration change or model training service is involved.

## Reading the comparison

- Lower mean absolute error in dB means closer estimates. Positive signed error means the estimate was too strong. Both use reports with two numeric predictions.
- Correct class uses all scored reports. A blank is incorrect. Average class distance uses two nonblank predictions.
- MEDIUM called HIGH uses actual MEDIUM reports as the denominator. HIGH predictions correct uses predicted HIGH as the denominator. Actual HIGH called weaker counts explicit lower classes, excluding blanks from the numerator.
- JSON confusion rows are actual HIGH, MEDIUM, LOW and UNLIKELY. Columns follow Labels including CLOSED and BLANK. For pooled rates add counts first. For dB means divide summed errors by summed PairedDB. Each case occurs once in Total, once by band and once by candidate evidence source. Avoid adding overlapping groups.
- Only decoded non-beacon CW reports on 80–10 m are scored. A lower error on these reports cannot establish that an unheard path was open, or that a contact would succeed. The captures do not identify transmissions. Related reports can share a transmitter or receiver. Treat windows as descriptive comparisons, not independent trials.

## Replay protocol

Select a completed hourly spots file and a stable daily spaceweather file. Use an exact UTC hour, default settings and receiver fold 0–4. The stored normalized ft8_db is the observation. Hold out receiver hashes modulo five and remove training aliases sharing a held-out callsign before the first hyphen. This protects known aliases but cannot identify every physical station. Only identities participate in the prepass.

Use arrivals from minute 10 through minute 49. Warm up for 30 minutes, then score at arrival before feeding any report from that second. Use the most recent earlier weather snapshot. Report cold exclusions and maximum snapshot age. Gaps between snapshots can leave older weather in use. Each run starts fresh. No replay can recover records lost before capture.

Compare the existing quiet-receiver result with CW observations when a CW median, at least three active units and two receivers are available. These thresholds select evidence only. Existing display gates and Bayesian fusion still apply. Otherwise adjust only the pooled live median. The prior alone stays unchanged.

For each completed five-minute UTC arrival bin, group accepted non-beacon reports by directed coarse path and band. Compare each receiver hash's CW mean with the median of at least three other receiver means across all modes including CW. Clip each difference to ±24 dB, round to hundredths, and divide their running sum by the residual count plus 100. This starts the adjustment near zero. The incomplete bin never contributes.

## Limits

Use the cluster writer's sanitized, unquoted format. One invocation accepts up to four million rows, under 384 MiB decompressed, lines under 4 KiB, and a weather file under 16 MiB with up to 20,000 snapshots. The selected file must contain observations from its named hour, with arrival delays from −120 through 599 seconds and traffic in every evaluated minute. The margins reduce hour-boundary losses under those clock bounds. Missing identities are counted and omitted. Malformed rows, invalid timestamps, gzip errors, missing weather fields, or no paired estimates stop the comparison. Successful reports include input and configuration hashes. State and memory are local to one process.
