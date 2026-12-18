// File role: Owns the JSON-session `WHOSPOTSME ID <id>` form and its compact
// ["whospotsme"] machine record for the web console (ADR-0428).
// Crawler notes: Start here for the machine grammar, record field order,
// the ADIF/label/count bounds behind maxWhoSpotsMeRecordBytes, and the
// flush-acknowledged delivery that keeps one record per client queued.
// Plain `WHOSPOTSME [band]` stays in commands/processor.go.
// Related docs: telnet/README.md,
// docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md.
// Related tests: telnet/whospotsme_test.go.
package telnet

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"dxcluster/commands"
	"dxcluster/strutil"
)

const (
	// whoSpotsMeMaxADIF bounds record ADIFs; DXCC entity codes end far below
	// it (522 in current CTY data). Larger values are omitted from the record.
	whoSpotsMeMaxADIF = 999
	// whoSpotsMeMaxCount keeps every count at seven digits on the wire. A
	// rolling window of at most an hour cannot approach it in practice.
	whoSpotsMeMaxCount = 9_999_999
	// whoSpotsMeMaxLabel is the longest record label accepted as-is.
	whoSpotsMeMaxLabel = 16
	// maxWhoSpotsMeRecordBytes bounds one record. Worst case: 20 bands x 256
	// entries x 19 bytes ([999,"EU",9999999],) + 999 labels x 25 bytes
	// ("999":"<16 bytes>",) + band wrappers and header is about 124 KB.
	maxWhoSpotsMeRecordBytes = 160 << 10
)

// whoSpotsMeMachine is the parsed machine form. code is non-empty for a
// parse error that still belongs to the machine form.
type whoSpotsMeMachine struct {
	id      string
	code    string
	message string
}

// parseWhoSpotsMeMachine claims only lines whose arguments end in `ID <id>`.
// A bare `WHOSPOTSME ID` and every other line keep their text meaning.
func parseWhoSpotsMeMachine(line string) (whoSpotsMeMachine, bool) {
	fields := strings.Fields(line)
	if len(fields) == 0 || strutil.NormalizeUpper(fields[0]) != "WHOSPOTSME" {
		return whoSpotsMeMachine{}, false
	}
	args := fields[1:]
	if len(args) < 2 || strutil.NormalizeUpper(args[len(args)-2]) != "ID" {
		return whoSpotsMeMachine{}, false
	}
	id := args[len(args)-1]
	// As in ADR-0427, a malformed ID is reported before any other error.
	if !validShowPropID(id) {
		return whoSpotsMeMachine{code: "bad_id", message: "ID must be 1-32 letters, digits or hyphens."}, true
	}
	if len(args) != 2 {
		return whoSpotsMeMachine{id: id, code: "usage", message: "Usage: WHOSPOTSME ID <id>"}, true
	}
	return whoSpotsMeMachine{id: id}, true
}

// handleWhoSpotsMeCommand returns text for a text session or one pre-rendered
// record for a JSON session. Unclaimed lines fall through to the processor.
func (s *Server) handleWhoSpotsMeCommand(client *Client, line string) (string, []byte, bool) {
	cmd, handled := parseWhoSpotsMeMachine(line)
	if !handled {
		return "", nil, false
	}
	if client == nil || !client.jsonRequested.Load() {
		// Same wording as the SHOW PROP ID form (ADR-0427).
		return showPropIDTextOnly, nil, true
	}
	if cmd.code != "" {
		return "", renderWhoSpotsMeError(cmd.id, cmd.code, cmd.message), true
	}
	if s == nil || s.processor == nil {
		return "", renderWhoSpotsMeError(cmd.id, "unavailable", "WHOSPOTSME is not available."), true
	}
	summary, err := s.processor.WhoSpotsMeSummary(client.callsign, s.now())
	switch {
	case errors.Is(err, commands.ErrWhoSpotsMeNoCall):
		return "", renderWhoSpotsMeError(cmd.id, "no_call", "No logged user callsign."), true
	case err != nil:
		return "", renderWhoSpotsMeError(cmd.id, "unavailable", "WHOSPOTSME is not available."), true
	}
	return "", renderWhoSpotsMeRecord(cmd.id, summary), true
}

func (s *Server) whoSpotsMeAvailable() bool {
	return s != nil && s.processor != nil && s.processor.WhoSpotsMeAvailable()
}

// renderWhoSpotsMeRecord renders
// ["whospotsme",id,{"call":...,"window":<s>,"labels":{...},"bands":[...]}].
// Entries keep summary order; labels are keyed in ascending ADIF.
func renderWhoSpotsMeRecord(id string, summary commands.WhoSpotsMeSummary) []byte {
	var labels [whoSpotsMeMaxADIF + 1]string
	buf := make([]byte, 0, 1024)
	buf = append(buf, `["whospotsme",`...)
	buf, _ = appendJSONString(buf, id)
	buf = append(buf, `,{"call":`...)
	buf, _ = appendJSONString(buf, summary.Call)
	buf = append(buf, `,"window":`...)
	buf = strconv.AppendInt(buf, int64(summary.Window/time.Second), 10)
	buf = append(buf, `,"bands":[`...)
	firstBand := true
	for _, band := range summary.Bands {
		start := len(buf)
		if !firstBand {
			buf = append(buf, ',')
		}
		buf = append(buf, `{"band":`...)
		buf, _ = appendJSONString(buf, band.Band)
		buf = append(buf, `,"c":[`...)
		entries := 0
		for _, e := range band.Entries {
			if e.ADIF < 1 || e.ADIF > whoSpotsMeMaxADIF {
				continue
			}
			if entries > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '[')
			buf = strconv.AppendInt(buf, int64(e.ADIF), 10)
			buf = append(buf, `,"`...)
			buf = append(buf, e.Continent...) // One of the store's seven codes.
			buf = append(buf, `",`...)
			buf = strconv.AppendInt(buf, int64(min(e.Count, whoSpotsMeMaxCount)), 10)
			buf = append(buf, ']')
			labels[e.ADIF] = whoSpotsMeRecordLabel(e.ADIF, e.Label)
			entries++
		}
		if entries == 0 {
			buf = buf[:start]
			continue
		}
		buf = append(buf, "]}"...)
		firstBand = false
	}
	buf = append(buf, `],"labels":{`...)
	firstLabel := true
	for adif, label := range labels {
		if label == "" {
			continue
		}
		if !firstLabel {
			buf = append(buf, ',')
		}
		buf = append(buf, '"')
		buf = strconv.AppendInt(buf, int64(adif), 10)
		buf = append(buf, `":"`...)
		buf = append(buf, label...) // Restricted to [A-Z0-9/] by whoSpotsMeRecordLabel.
		buf = append(buf, '"')
		firstLabel = false
	}
	buf = append(buf, "}}]\n"...)
	if len(buf) > maxWhoSpotsMeRecordBytes {
		return renderWhoSpotsMeError(id, "unavailable", "WHOSPOTSME record too large.")
	}
	return buf
}

// whoSpotsMeRecordLabel keeps the record free of escaping: a CTY prefix that
// is not 1-16 of [A-Z0-9/] is replaced by ADIF<n>. Text output is unaffected.
func whoSpotsMeRecordLabel(adif int, label string) string {
	if len(label) >= 1 && len(label) <= whoSpotsMeMaxLabel {
		ok := true
		for i := 0; i < len(label); i++ {
			c := label[i]
			if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '/' {
				ok = false
				break
			}
		}
		if ok {
			return label
		}
	}
	return "ADIF" + strconv.Itoa(adif)
}

// renderWhoSpotsMeError renders ["whospotsme",id|null,null,{code,message}].
// A bad ID is never echoed.
func renderWhoSpotsMeError(id, code, message string) []byte {
	buf := make([]byte, 0, 160)
	buf = append(buf, `["whospotsme",`...)
	if code == "bad_id" {
		buf = append(buf, "null"...)
	} else {
		buf, _ = appendJSONString(buf, id)
	}
	buf = append(buf, `,null,{"code":"`...)
	buf = append(buf, code...)
	buf = append(buf, `","message":`...)
	buf, _ = appendJSONString(buf, message)
	buf = append(buf, "}]\n"...)
	return buf
}
