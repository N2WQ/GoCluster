// File role: Owns the telnet SHOW PROP command parser, target resolution,
// band x hour grid formatter, and the ID-tagged machine outlook record.
// Crawler notes: Start here for CW defaulting, per-band mode normalization,
// command-triggered fallback refreshes, the closed-'.' glyph grid, and the
// JSON-only `SHOW PROP ... ID <id>` form that returns one ["prop"] record.
// Related docs: telnet/README.md, docs/OPERATOR_GUIDE.md,
// pathreliability/README.md, docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md.
// Related tests: telnet/show_prop_test.go.
package telnet

import (
	"bytes"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"dxcluster/cty"
	"dxcluster/pathreliability"
	"dxcluster/spot"
	"dxcluster/strutil"
)

const (
	showPropUsage        = "Usage: SHOW PROP <call|prefix|grid> [band] [mode]\n"
	showPropMachineUsage = "Usage: SHOW PROP <call|prefix|grid> <band> [mode] ID <id>"
	showPropIDTextOnly   = "ID form requires JSON output.\n"
	showPropClosedGlyph  = "."
	showPropHeaderWidth  = 80
	showPropMaxIDLen     = 32
	// maxShowPropRecordBytes bounds one pre-rendered machine record. Inputs are
	// bounded by the command line, configured noise classes and 24 hours.
	maxShowPropRecordBytes = 4096
)

// showPropCommand is one parsed request. id is set only for the machine form,
// which requires a physical band or the ALL clock selector and a JSON session.
type showPropCommand struct {
	target  string
	band    string
	mode    string
	id      string
	machine bool
	clock   bool
}

type showPropTarget struct {
	input  string
	grid   string
	source string
	cell   pathreliability.CellID
}

type showPropBandRows struct {
	band        string
	mode        string
	windowStart time.Time
	records     []pathreliability.VOACAPCachedForecast
	status      pathreliability.VOACAPForecastWindowStatus
}

// showPropOutlook is everything both output forms render.
type showPropOutlook struct {
	userGrid   string
	target     showPropTarget
	modeRaw    string
	noiseClass string
	hours      int
	hourStart  time.Time
	rows       []showPropBandRows
}

// showPropError carries the human text and the machine record code.
type showPropError struct {
	code    string
	message string
}

// handleShowPropCommand returns either human text or, for the machine form in
// a JSON session, one pre-rendered ["prop"] record for the control queue.
func (s *Server) handleShowPropCommand(client *Client, line string) (string, []byte, bool) {
	cmd, handled, parseErr := parseShowPropCommand(line)
	if !handled {
		return "", nil, false
	}
	if cmd.machine {
		if client == nil || !client.jsonRequested.Load() {
			return showPropIDTextOnly, nil, true
		}
		if parseErr.code != "" {
			return "", renderShowPropError(cmd.id, parseErr), true
		}
		outlook, err := s.buildShowPropOutlook(client, cmd)
		if err.code != "" {
			record := renderShowPropError(cmd.id, err)
			if cmd.clock && len(record) > maxShowPropRecordBytes {
				record = renderShowPropError(cmd.id, showPropError{"unavailable", "Propagation clock error too large."})
			}
			return "", record, true
		}
		if cmd.clock {
			return "", renderPropClock(cmd.id, outlook, s.pathPredictor.Config()), true
		}
		return "", renderShowPropRecord(cmd.id, outlook, s.pathPredictor.Config()), true
	}
	if parseErr.message != "" {
		return parseErr.message, nil, true
	}
	outlook, err := s.buildShowPropOutlook(client, cmd)
	if err.code != "" {
		return err.message, nil, true
	}
	return formatShowPropResponse(outlook, cmd.band != "", s.pathPredictor.Config()), nil, true
}

func (s *Server) showPropOutlookAvailable() bool {
	if s == nil || s.pathPredictor == nil || !s.pathPredictor.Config().Enabled || s.pathClosedFallback == nil {
		return false
	}
	_, window := s.pathClosedFallback.(pathreliability.VOACAPForecastWindowProvider)
	_, wait := s.pathClosedFallback.(pathreliability.VOACAPForecastWindowWaitProvider)
	return window || wait
}

func (s *Server) buildShowPropOutlook(client *Client, cmd showPropCommand) (showPropOutlook, showPropError) {
	if s == nil || s.pathPredictor == nil || !s.pathPredictor.Config().Enabled {
		return showPropOutlook{}, showPropError{"unavailable", "Path reliability is disabled.\n"}
	}
	if s.pathClosedFallback == nil {
		return showPropOutlook{}, showPropError{"unavailable", "Propagation fallback is disabled.\n"}
	}
	provider, providerOK := s.pathClosedFallback.(pathreliability.VOACAPForecastWindowProvider)
	waitProvider, waitProviderOK := s.pathClosedFallback.(pathreliability.VOACAPForecastWindowWaitProvider)
	if !providerOK && !waitProviderOK {
		return showPropOutlook{}, showPropError{"unavailable", "Propagation outlook is unavailable.\n"}
	}

	cfg := s.pathPredictor.Config()
	state := client.pathSnapshot()
	userGrid := strutil.NormalizeUpper(state.grid)
	userCell := state.gridCell
	if userCell == pathreliability.InvalidCell && userGrid != "" {
		userCell = pathreliability.EncodeCell(userGrid)
	}
	if userGrid == "" || userCell == pathreliability.InvalidCell {
		return showPropOutlook{}, showPropError{"no_grid", "Grid not set. Use SET GRID <4 or 6 character Maidenhead locator>.\n"}
	}

	target, ok := s.resolveShowPropTarget(cmd.target)
	if !ok {
		if cmd.clock {
			return showPropOutlook{}, showPropError{"bad_target", "Could not resolve target grid."}
		}
		return showPropOutlook{}, showPropError{"bad_target", fmt.Sprintf("Could not resolve target grid for %s.\n", strings.TrimSpace(cmd.target))}
	}
	bands, errMsg := showPropBands(cmd.band, cfg)
	if errMsg != "" {
		return showPropOutlook{}, showPropError{"bad_band", errMsg}
	}
	modeRaw := strutil.NormalizeUpper(cmd.mode)
	if modeRaw == "" {
		modeRaw = "CW"
	}
	// Preflight before inference. Do not expand the operator's mode list
	// into a clock error: extra threshold names have no aggregate byte cap.
	if cmd.clock {
		for _, band := range bands {
			if _, ok := normalizeShowPropModeForBand(modeRaw, band, cfg); !ok {
				return showPropOutlook{}, showPropError{"bad_mode", "Unsupported mode for propagation clock."}
			}
		}
	}
	now := s.now()
	noiseClass := strutil.NormalizeUpper(state.noiseClass)
	if noiseClass == "" {
		noiseClass = "QUIET"
	}
	noisePenalty := s.noisePenaltyForClass(noiseClass)
	out := showPropOutlook{
		userGrid:   userGrid,
		target:     target,
		modeRaw:    modeRaw,
		noiseClass: noiseClass,
		hours:      cfg.FallbackForecastHours(),
		hourStart:  now.UTC().Truncate(time.Hour),
		rows:       make([]showPropBandRows, 0, len(bands)),
	}
	for _, band := range bands {
		mode, ok := normalizeShowPropModeForBand(modeRaw, band, cfg)
		if !ok {
			return showPropOutlook{}, showPropError{"bad_mode", fmt.Sprintf("Unsupported mode for SHOW PROP: %s\nSupported: %s\n", modeRaw, showPropSupportedModes(cfg))}
		}
		req := pathreliability.VOACAPClosedRequest{
			UserCell:              userCell,
			DXCell:                target.cell,
			UserGrid:              userGrid,
			DXGrid:                target.grid,
			Band:                  band,
			Mode:                  mode,
			ReceiveNoisePenaltyDB: noisePenalty,
		}
		if waitProviderOK {
			window, status := waitProvider.CheckForecastWindowWait(req, now, 0)
			out.rows = append(out.rows, showPropBandRows{band: band, mode: mode, windowStart: window.WindowStartUTC, records: window.Records, status: status})
			continue
		}
		window, ok := provider.CheckForecastWindow(req, now)
		status := pathreliability.VOACAPForecastWindowReady
		if !ok {
			status = pathreliability.VOACAPForecastWindowRefreshing
		}
		out.rows = append(out.rows, showPropBandRows{band: band, mode: mode, windowStart: window.WindowStartUTC, records: window.Records, status: status})
	}
	return out, showPropError{}
}

func parseShowPropCommand(line string) (showPropCommand, bool, showPropError) {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return showPropCommand{}, false, showPropError{}
	}
	first := strutil.NormalizeUpper(fields[0])
	var args []string
	switch first {
	case "SHOW/PROP", "SH/PROP":
		args = fields[1:]
	case "SHOW", "SH":
		if len(fields) < 2 || strutil.NormalizeUpper(fields[1]) != "PROP" {
			return showPropCommand{}, false, showPropError{}
		}
		args = fields[2:]
	default:
		return showPropCommand{}, false, showPropError{}
	}
	// The machine form needs the ID pair plus a target and band before it, so
	// a target named ID and ordinary two-argument requests keep their meaning.
	if len(args) >= 4 && strutil.NormalizeUpper(args[len(args)-2]) == "ID" {
		return parseShowPropMachineArgs(args[:len(args)-2], args[len(args)-1])
	}
	usage := showPropError{code: "usage", message: showPropUsage}
	if len(args) < 1 || len(args) > 3 {
		return showPropCommand{}, true, usage
	}
	cmd := showPropCommand{target: args[0]}
	for _, arg := range args[1:] {
		if spot.IsValidBand(arg) {
			if cmd.band != "" {
				return showPropCommand{}, true, usage
			}
			cmd.band = spot.NormalizeBand(arg)
			continue
		}
		if cmd.mode != "" {
			return showPropCommand{}, true, usage
		}
		cmd.mode = arg
	}
	return cmd, true, showPropError{}
}

// parseShowPropMachineArgs parses `<target> <band|ALL> [mode]` with fixed
// positions. A malformed ID is reported before any other error.
func parseShowPropMachineArgs(args []string, id string) (showPropCommand, bool, showPropError) {
	if !validShowPropID(id) {
		return showPropCommand{machine: true}, true, showPropError{"bad_id", "ID must be 1-32 letters, digits or hyphens."}
	}
	cmd := showPropCommand{machine: true, id: id, target: args[0]}
	if len(args) > 3 {
		return cmd, true, showPropError{"bad_mode", showPropMachineUsage}
	}
	cmd.clock = strings.EqualFold(args[1], "ALL")
	if !cmd.clock && !spot.IsValidBand(args[1]) {
		return cmd, true, showPropError{"bad_band", "Unsupported SHOW PROP band: " + args[1]}
	}
	if !cmd.clock {
		cmd.band = spot.NormalizeBand(args[1])
	}
	if len(args) == 3 {
		if spot.IsValidBand(args[2]) || (cmd.clock && strings.EqualFold(args[2], "ALL")) {
			return cmd, true, showPropError{"bad_mode", showPropMachineUsage}
		}
		cmd.mode = args[2]
	}
	return cmd, true, showPropError{}
}

func validShowPropID(id string) bool {
	if len(id) == 0 || len(id) > showPropMaxIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func (s *Server) resolveShowPropTarget(raw string) (showPropTarget, bool) {
	input := strings.TrimSpace(raw)
	if input == "" {
		return showPropTarget{}, false
	}
	grid := strutil.NormalizeUpper(input)
	if _, _, ok := pathreliability.GridCenterLatLon(grid); ok {
		if target, ok := showPropTargetFromGrid(input, grid, "grid"); ok {
			return target, true
		}
	}
	lookup := spot.NormalizeCallsign(input)
	if lookup == "" {
		return showPropTarget{}, false
	}
	if s != nil && s.gridLookup != nil {
		if grid, derived, ok := s.gridLookup(lookup); ok {
			source := "gridstore"
			if derived {
				source = "gridstore-derived"
			}
			if target, ok := showPropTargetFromGrid(input, grid, source); ok {
				return target, true
			}
		}
	}
	if s == nil || s.ctyLookup == nil {
		return showPropTarget{}, false
	}
	db := s.ctyLookup()
	if db == nil {
		return showPropTarget{}, false
	}
	info, ok := db.LookupCallsignPortable(lookup)
	if !ok {
		return showPropTarget{}, false
	}
	grid, ok = cty.Grid4FromPrefixInfo(info)
	if !ok {
		return showPropTarget{}, false
	}
	return showPropTargetFromGrid(input, grid, "cty-derived")
}

func showPropTargetFromGrid(input string, grid string, source string) (showPropTarget, bool) {
	grid = strutil.LimitNormalizedMaidenheadGrid(strutil.NormalizeUpper(grid))
	cell := pathreliability.EncodeCell(grid)
	if cell == pathreliability.InvalidCell || pathreliability.EncodeCoarseCell(grid) == pathreliability.InvalidCell {
		return showPropTarget{}, false
	}
	return showPropTarget{
		input:  strings.TrimSpace(input),
		grid:   grid,
		source: source,
		cell:   cell,
	}, true
}

func showPropBands(raw string, cfg pathreliability.Config) ([]string, string) {
	if strings.TrimSpace(raw) != "" {
		band := spot.NormalizeBand(raw)
		if _, ok := cfg.OutlookCenterFrequencyMHz(band); !ok {
			return nil, fmt.Sprintf("Unsupported SHOW PROP band: %s\nSupported: %s\n", band, strings.Join(cfg.OutlookBands(), ", "))
		}
		return []string{band}, ""
	}
	bands := cfg.OutlookBands()
	if len(bands) == 0 {
		return nil, "No propagation fallback bands are configured.\n"
	}
	return bands, ""
}

func normalizeShowPropModeForBand(mode string, band string, cfg pathreliability.Config) (string, bool) {
	mode = spot.CanonicalMode(mode)
	if mode == "SSB" {
		if freq, ok := cfg.OutlookCenterFrequencyMHz(band); ok {
			mode = spot.NormalizeVoiceMode(mode, freq*1000)
		}
	}
	if mode == "" {
		return "", false
	}
	_, ok := cfg.ModeThresholds[strings.ToUpper(mode)]
	return strings.ToUpper(mode), ok
}

func showPropSupportedModes(cfg pathreliability.Config) string {
	modes := make([]string, 0, len(cfg.ModeThresholds)+1)
	for mode := range cfg.ModeThresholds {
		modes = append(modes, strings.ToUpper(mode))
	}
	sort.Strings(modes)
	return strings.Join(modes, ", ")
}

func formatShowPropResponse(o showPropOutlook, singleBand bool, cfg pathreliability.Config) string {
	var b strings.Builder
	writeShowPropHeaderLine(&b, "PROP "+o.userGrid+" -> "+o.target.grid+"  "+o.target.input+" ("+o.target.source+")")
	line2 := o.modeRaw
	if singleBand && len(o.rows) > 0 {
		line2 += "  " + o.rows[0].band
	}
	writeShowPropHeaderLine(&b, line2+"  noise "+strings.ToLower(o.noiseClass))
	if singleBand && (len(o.rows) == 0 || len(o.rows[0].records) == 0) {
		status := pathreliability.VOACAPForecastWindowRefreshing
		if len(o.rows) > 0 {
			status = o.rows[0].status
		}
		b.WriteString(showPropStatusMessage(status, false))
		b.WriteByte('\n')
		return b.String()
	}
	hours := min(max(o.hours, 0), 24)
	startHour := o.hourStart.Hour()
	b.WriteString("UTC  ")
	for i := range hours {
		fmt.Fprintf(&b, " %02d", (startHour+i)%24)
	}
	b.WriteByte('\n')
	for _, row := range o.rows {
		label := row.band
		if singleBand {
			label = "Both"
		}
		if len(row.records) == 0 {
			fmt.Fprintf(&b, "%-5s %s\n", label, showPropStatusMessage(row.status, false))
			continue
		}
		writeShowPropGridRow(&b, label, row, startHour, hours, cfg, func(f pathreliability.VOACAPCachedForecast) float64 { return f.EffectiveDB() })
		if singleBand {
			writeShowPropGridRow(&b, "Hear", row, startHour, hours, cfg, func(f pathreliability.VOACAPCachedForecast) float64 { return f.ReceiveDB() })
			writeShowPropGridRow(&b, "Heard", row, startHour, hours, cfg, func(f pathreliability.VOACAPCachedForecast) float64 { return f.TransmitDB() })
		}
		if row.status != pathreliability.VOACAPForecastWindowReady {
			message := showPropStatusMessage(row.status, true)
			if singleBand {
				b.WriteString(message)
				b.WriteByte('\n')
			} else {
				fmt.Fprintf(&b, "%-5s %s\n", row.band, message)
			}
		}
	}
	g := cfg.GlyphSymbols
	fmt.Fprintf(&b, "Key: %s favorable  %s workable  %s weak  %s poor  %s closed\n", g.High, g.Medium, g.Low, g.Unlikely, showPropClosedGlyph)
	if singleBand {
		b.WriteString("Hear = you hear them, Heard = they hear you\n")
	}
	return b.String()
}

// writeShowPropHeaderLine keeps operator-supplied header text within 80
// columns on terminals that wrap.
func writeShowPropHeaderLine(b *strings.Builder, line string) {
	if len(line) > showPropHeaderWidth {
		line = line[:showPropHeaderWidth-3] + "..."
	}
	b.WriteString(line)
	b.WriteByte('\n')
}

// writeShowPropGridRow places each record by its own UTC hour, so a window
// that starts later or ends early cannot shift columns. Missing cells are blank.
func writeShowPropGridRow(b *strings.Builder, label string, row showPropBandRows, startHour int, hours int, cfg pathreliability.Config, db func(pathreliability.VOACAPCachedForecast) float64) {
	var cells [24]string
	for i := range row.records {
		col := (row.records[i].Record.HourUTC - startHour + 24) % 24
		if col >= 0 && col < hours {
			cells[col] = showPropClassGlyph(showPropClass(db(row.records[i]), row.mode, cfg), cfg)
		}
	}
	line := make([]byte, 0, 5+3*24+1)
	line = append(line, label...)
	for len(line) < 5 {
		line = append(line, ' ')
	}
	for i := range hours {
		for pad := len(cells[i]); pad < 3; pad++ {
			line = append(line, ' ')
		}
		line = append(line, cells[i]...)
	}
	line = append(bytes.TrimRight(line, " "), '\n')
	b.Write(line)
}

// showPropClass rounds like live glyphs, then maps to the mode's class.
func showPropClass(db float64, mode string, cfg pathreliability.Config) string {
	rounded := float64(int(math.Round(db)))
	if pathreliability.ClosedForDB(rounded, mode, cfg) {
		return "CLOSED"
	}
	return pathreliability.ClassForDB(rounded, mode, cfg)
}

func showPropClassGlyph(class string, cfg pathreliability.Config) string {
	switch class {
	case "HIGH":
		return cfg.GlyphSymbols.High
	case "MEDIUM":
		return cfg.GlyphSymbols.Medium
	case "LOW":
		return cfg.GlyphSymbols.Low
	case "CLOSED":
		return showPropClosedGlyph
	default:
		return cfg.GlyphSymbols.Unlikely
	}
}

func showPropStatusToken(status pathreliability.VOACAPForecastWindowStatus) string {
	switch status {
	case pathreliability.VOACAPForecastWindowReady:
		return "ready"
	case pathreliability.VOACAPForecastWindowBusy:
		return "busy"
	case pathreliability.VOACAPForecastWindowFailed:
		return "failed"
	case pathreliability.VOACAPForecastWindowUnavailable:
		return "unavailable"
	default:
		return "computing"
	}
}

// renderShowPropRecord renders ["prop",id,{...}] for the single requested band.
func renderShowPropRecord(id string, o showPropOutlook, cfg pathreliability.Config) []byte {
	row := o.rows[0]
	buf := make([]byte, 0, 1536)
	buf = append(buf, `["prop",`...)
	buf, _ = appendJSONString(buf, id)
	buf = appendShowPropField(buf, `,{"target":`, o.target.input)
	buf = appendShowPropField(buf, `,"grid":`, o.target.grid)
	buf = appendShowPropField(buf, `,"source":`, o.target.source)
	buf = appendShowPropField(buf, `,"userGrid":`, o.userGrid)
	buf = appendShowPropField(buf, `,"noise":`, o.noiseClass)
	buf = appendShowPropField(buf, `,"band":`, row.band)
	buf = appendShowPropField(buf, `,"mode":`, row.mode)
	buf = append(buf, `,"engine":`...)
	switch {
	case len(row.records) == 0:
		buf = append(buf, "null"...)
	case showPropIsPropPrior(o.rows):
		buf = append(buf, `"propprior"`...)
	default:
		buf = append(buf, `"voacap"`...)
	}
	buf = append(buf, `,"start":`...)
	if len(row.records) == 0 {
		buf = append(buf, "null"...)
	} else {
		buf = append(buf, jsonTimeToken(row.windowStart)...)
	}
	buf = append(buf, `,"status":"`...)
	buf = append(buf, showPropStatusToken(row.status)...)
	buf = append(buf, `","hours":[`...)
	for i := range row.records {
		if i == 24 {
			break
		}
		f := row.records[i]
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, `{"h":`...)
		buf = strconv.AppendInt(buf, int64(f.Record.HourUTC), 10)
		buf = append(buf, `,"eff":"`...)
		buf = append(buf, showPropClass(f.EffectiveDB(), row.mode, cfg)...)
		buf = append(buf, `","rx":"`...)
		buf = append(buf, showPropClass(f.ReceiveDB(), row.mode, cfg)...)
		buf = append(buf, `","tx":"`...)
		buf = append(buf, showPropClass(f.TransmitDB(), row.mode, cfg)...)
		buf = append(buf, `"}`...)
	}
	buf = append(buf, "]}]\n"...)
	if len(buf) > maxShowPropRecordBytes {
		return renderShowPropError(id, showPropError{"unavailable", "Propagation outlook record too large."})
	}
	return buf
}

func appendShowPropField(buf []byte, key string, value string) []byte {
	buf = append(buf, key...)
	buf, _ = appendJSONString(buf, value)
	return buf
}

// renderShowPropError renders ["prop",id|null,null,{"code":...,"message":...}].
func renderShowPropError(id string, err showPropError) []byte {
	buf := make([]byte, 0, 256)
	buf = append(buf, `["prop",`...)
	if err.code == "bad_id" {
		buf = append(buf, "null"...)
	} else {
		buf, _ = appendJSONString(buf, id)
	}
	buf = append(buf, `,null,{"code":"`...)
	buf = append(buf, err.code...)
	buf = appendShowPropField(buf, `","message":`, strings.TrimRight(err.message, "\n"))
	buf = append(buf, "}]\n"...)
	return buf
}

func showPropStatusMessage(status pathreliability.VOACAPForecastWindowStatus, hasRecords bool) string {
	switch status {
	case pathreliability.VOACAPForecastWindowReady:
		if !hasRecords {
			return "Still computing; ask again shortly."
		}
		return ""
	case pathreliability.VOACAPForecastWindowBusy:
		return "Propagation outlook busy; ask again shortly."
	case pathreliability.VOACAPForecastWindowFailed:
		if hasRecords {
			return "Refresh failed; showing cached rows."
		}
		return "Propagation outlook failed; ask again shortly."
	case pathreliability.VOACAPForecastWindowUnavailable:
		return "Propagation outlook unavailable."
	default:
		if hasRecords {
			return "Refreshing; ask again shortly for full horizon."
		}
		return "Still computing; ask again shortly."
	}
}

func showPropIsPropPrior(rows []showPropBandRows) bool {
	for _, row := range rows {
		for i := range row.records {
			if row.records[i].PropPrior {
				return true
			}
		}
	}
	return false
}
