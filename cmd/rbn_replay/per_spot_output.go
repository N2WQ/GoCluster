// File role: Optional per-spot JSONL output for scoring replay decisions
// against independent truth (contest logs).
// Crawler notes: -per-spot-output writes one record per accepted CW/RTTY row
// (spot class and mode admitted, chronologically accepted), including beacons
// and suppressed, license-rejected and end-of-file force-released rows, keyed by
// archive date and CSV ordinal. The file ends with a footer carrying the record
// count; finalize fails unless that count equals the accepted-row count. Write
// errors fail the run at the next replay boundary.
// Related docs: docs/rbn_replay.md, cmd/callcorr_truth/README.md.
// Related tests: cmd/rbn_replay/per_spot_output_test.go.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

const perSpotOutputName = "per_spot.jsonl"

// perSpotRecord is one accepted row's replay decision. Field names are short
// because a contest day produces millions of records.
type perSpotRecord struct {
	Date       string  `json:"date"`
	Ordinal    int64   `json:"ord"`
	TimeUnix   int64   `json:"t"`
	Spotter    string  `json:"de"`
	RawCall    string  `json:"raw"`
	FreqKHz    float64 `json:"f"`
	Report     int     `json:"snr"`
	HasReport  bool    `json:"has_snr"`
	Mode       string  `json:"mode"`
	Beacon     bool    `json:"beacon,omitempty"`
	Emitted    string  `json:"out,omitempty"`
	Glyph      string  `json:"glyph,omitempty"`
	Applied    bool    `json:"applied,omitempty"`
	Winner     string  `json:"winner,omitempty"`
	SnapshotOK bool    `json:"snap_ok,omitempty"`
	State      string  `json:"state,omitempty"`
	Support    int     `json:"sup"`
	Total      int     `json:"tot"`
	Percent    int     `json:"pct"`
	GateReason string  `json:"gate,omitempty"`
	GateAllow  bool    `json:"gate_allow,omitempty"`
	Temporal   string  `json:"temporal,omitempty"`
	Stabilizer string  `json:"stab,omitempty"`
	Terminal   string  `json:"term"`
	Retain     string  `json:"retain,omitempty"` // Safeguard that kept the original call.
	// Present only on rows -similar-call-trial examined. On a rename the
	// decision fields above describe the trial's comparison, not the slot.
	SimilarTrial  string `json:"trial,omitempty"`
	ShippedWinner string `json:"trial_over,omitempty"` // Winner the shipped path rejected.
	// New call that the established-call safeguard refused.
	EstablishedOver string `json:"established_over,omitempty"`
}

// perSpotFooter terminates a complete file; the scorer rejects files without it.
type perSpotFooter struct {
	Footer       bool   `json:"footer"`
	Date         string `json:"date"`
	Records      int64  `json:"records"`
	AcceptedRows int64  `json:"accepted_rows"`
}

// perSpotWriter owns the JSONL file. pending holds rows whose terminal
// decision is deferred by a temporal hold; it is bounded by the temporal
// decoder's own pending capacity and drained at end of file.
type perSpotWriter struct {
	path    string
	date    string
	file    *os.File
	buf     *bufio.Writer
	enc     *json.Encoder
	records int64
	pending map[*spot.Spot]*perSpotRecord
	err     error
}

func openPerSpotWriter(path, date string) (*perSpotWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open per-spot output: %w", err)
	}
	buf := bufio.NewWriterSize(f, 1<<20)
	return &perSpotWriter{path: path, date: date, file: f, buf: buf, enc: json.NewEncoder(buf),
		pending: make(map[*spot.Spot]*perSpotRecord)}, nil
}

// begin captures the raw row before correction can change the spot.
func (w *perSpotWriter) begin(s *spot.Spot, row rbnHistoryRow, ordinal int64) {
	if w == nil || s == nil {
		return
	}
	w.pending[s] = &perSpotRecord{
		Date:      w.date,
		Ordinal:   ordinal,
		TimeUnix:  row.Time.Unix(),
		Spotter:   strings.ToUpper(strings.TrimSpace(row.Spotter)),
		RawCall:   normalizedDXCall(s),
		FreqKHz:   row.FreqKHz,
		Report:    s.Report,
		HasReport: s.HasReport,
		Mode:      s.ModeNorm,
		Beacon:    s.IsBeacon,
	}
}

// noteTemporal records the hold or overflow action for a pending row.
func (w *perSpotWriter) noteTemporal(s *spot.Spot, action string) {
	if w == nil {
		return
	}
	if rec := w.pending[s]; rec != nil {
		rec.Temporal = action
	}
}

// finishBeacon writes a beacon row, which never reaches correction.
func (w *perSpotWriter) finishBeacon(s *spot.Spot) {
	if w == nil {
		return
	}
	rec := w.pending[s]
	delete(w.pending, s)
	if rec == nil {
		w.fail(errors.New("per-spot output: beacon row without begin"))
		return
	}
	rec.Terminal = "beacon"
	rec.Percent = -1
	w.write(rec)
}

// finish writes the terminal decision for one corrected/held row.
func (w *perSpotWriter) finish(s *spot.Spot, outcome replayResolverApplyOutcome, terminal, stabilizer string) {
	if w == nil {
		return
	}
	rec := w.pending[s]
	delete(w.pending, s)
	if rec == nil {
		w.fail(errors.New("per-spot output: terminal decision without begin"))
		return
	}
	emitted := normalizedDXCall(s)
	rec.Emitted = emitted
	rec.Glyph = outcome.Confidence.Final
	rec.Applied = outcome.Applied
	rec.Winner = outcome.Winner
	rec.Terminal = terminal
	rec.Stabilizer = stabilizer
	rec.Retain = outcome.retainReason
	rec.SimilarTrial, rec.ShippedWinner = outcome.similarTrial, outcome.shippedWinner
	rec.EstablishedOver = outcome.establishedOver
	if outcome.GateEvaluated {
		rec.GateReason, rec.GateAllow = outcome.Gate.Reason, outcome.Gate.Allow
	}
	rec.Percent = -1
	snapshot := outcome.Selection.Snapshot
	if outcome.Selection.SnapshotOK {
		rec.SnapshotOK = true
		rec.State = string(snapshot.State)
		rec.Support = correctionflow.ResolverSupportForCall(snapshot, emitted)
		rec.Total = snapshot.TotalReporters
		if pct, ok := correctionflow.ResolverCallConfidencePercent(snapshot, emitted); ok {
			rec.Percent = pct
		}
	}
	w.write(rec)
}

func (w *perSpotWriter) write(rec *perSpotRecord) {
	if w.err != nil {
		return
	}
	if err := w.enc.Encode(rec); err != nil {
		w.fail(fmt.Errorf("per-spot output write: %w", err))
		return
	}
	w.records++
}

func (w *perSpotWriter) fail(err error) {
	if w.err == nil {
		w.err = err
	}
}

// Err reports the first write or accounting failure.
func (w *perSpotWriter) Err() error {
	if w == nil {
		return nil
	}
	return w.err
}

// complete checks the row invariant, writes the footer and syncs the file.
func (w *perSpotWriter) complete(acceptedRows int64) error {
	if w == nil {
		return nil
	}
	if w.err != nil {
		return w.err
	}
	if len(w.pending) != 0 {
		return fmt.Errorf("per-spot output: %d rows without a terminal decision", len(w.pending))
	}
	if w.records != acceptedRows {
		return fmt.Errorf("per-spot output: %d records for %d accepted rows", w.records, acceptedRows)
	}
	if err := w.enc.Encode(perSpotFooter{Footer: true, Date: w.date, Records: w.records, AcceptedRows: acceptedRows}); err != nil {
		return fmt.Errorf("per-spot output footer: %w", err)
	}
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("per-spot output flush: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("per-spot output sync: %w", err)
	}
	return nil
}

// close releases the file; complete must run first for a valid output.
func (w *perSpotWriter) close() error {
	if w == nil || w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}
