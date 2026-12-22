package telnet

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dxcluster/filter"
	"gopkg.in/yaml.v3"
)

// Exercise the real reader and session teardown: unlike a browser message,
// a Telnet stream must terminate its final YAML marker with LF or CRLF.
func TestV7TelnetUploadClosingMarkerWire(t *testing.T) {
	for _, transport := range []string{"native", "ziutek"} {
		for _, ending := range []struct {
			name, value string
			accepted    bool
		}{{"LF", "\n", true}, {"CRLF", "\r\n", true}, {"EOF", "", false}} {
			t.Run(transport+"/"+ending.name, func(t *testing.T) {
				s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
					opts.Transport, opts.EchoMode, opts.LoginGreeting = transport, "off", "READY\n"
					opts.CommandRatePerSecond, opts.CommandBurst = 1000, 1000
					opts.DedupeFastEnabled, opts.DedupeMedEnabled, opts.DedupeSlowEnabled = true, true, true
				})
				const call = "G0CLTR-88"
				conn, reader, done, _ := connectUpgradeSession(t, s, call)
				before, getFrame := upgradeWireGet(t, s, call, conn, reader, "")
				_, revisionTail, found := strings.Cut(getFrame, "\r\nrevision: ")
				revision, _, _ := strings.Cut(revisionTail, "\r\n")
				if !found || revision == "" {
					t.Fatalf("missing revision: %q", getFrame)
				}
				minutes := 15
				if before.Settings.SolarSummaryMinutes == minutes {
					minutes = 30
				}
				request := fmt.Sprintf("PATCH YAML SETTINGS SCHEMA 7\r\n---\r\nschema_version: 7\r\nrequest_id: Wire-End\r\nif_revision: %s\r\nconfiguration:\r\n  solar_summary_minutes: %d\r\n...%s", revision, minutes, ending.value)
				if _, err := io.WriteString(conn, request); err != nil {
					t.Fatal(err)
				}
				if ending.accepted {
					frame := readMachineTestFrame(t, reader)
					if !strings.Contains(frame, "persisted: true") {
						t.Fatalf("terminated upload not persisted: %s", frame)
					}
					after, _ := upgradeWireGet(t, s, call, conn, reader, "")
					if after.Settings.SolarSummaryMinutes != minutes {
						t.Fatalf("setting = %d, want %d", after.Settings.SolarSummaryMinutes, minutes)
					}
					return
				}
				if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("unterminated upload left session open")
				}
				record, err := filter.LoadV7UserRecord(call)
				if err != nil || record.Configuration.Settings.SolarSummaryMinutes != before.Settings.SolarSummaryMinutes {
					t.Fatalf("unterminated upload changed saved setting: %+v, %v", record, err)
				}
			})
		}
	}
}

func TestV7MachineRestoreOwnershipPresetsAndReconnectTCP(t *testing.T) {
	for _, transport := range []string{"native", "ziutek"} {
		t.Run(transport, func(t *testing.T) {
			s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
				opts.Transport, opts.EchoMode, opts.LoginGreeting = transport, "off", "READY\n"
				opts.CommandRatePerSecond, opts.CommandBurst = 1000, 1000
				opts.DedupeFastEnabled, opts.DedupeMedEnabled, opts.DedupeSlowEnabled = true, true, true
			})
			const call = "G0CLTR-88"
			conn, reader, done, _ := connectUpgradeSession(t, s, call)
			w := nativeTCPWitness{t: t, server: s, conn: conn, reader: reader}
			type envelope struct {
				Version       int                               `yaml:"schema_version"`
				RequestID     string                            `yaml:"request_id"`
				Resource      string                            `yaml:"resource"`
				Revision      string                            `yaml:"revision"`
				Configuration yaml.Node                         `yaml:"configuration"`
				Error         struct{ Code string }             `yaml:"error"`
				Result        struct{ Applied, Persisted bool } `yaml:"result"`
				Status        struct {
					Active  string                          `yaml:"active_dialect"`
					Presets map[string]readbackPresetStatus `yaml:"presets"`
					Rules   yaml.Node                       `yaml:"rules"`
				} `yaml:"status"`
			}
			serial, revision := 0, ""
			exchange := func(verb, resource string, version int, configuration any, errorCode string) envelope {
				t.Helper()
				serial++
				id := fmt.Sprintf("Machine-TCP-%d", serial)
				request := fmt.Sprintf("%s YAML %s", verb, resource)
				if verb == "GET" || version == 7 {
					request += fmt.Sprintf(" SCHEMA %d", version)
				}
				if verb == "GET" {
					request += " ID " + id + "\r\n"
				} else {
					body, err := yaml.Marshal(map[string]any{"schema_version": version, "request_id": id, "if_revision": revision, "configuration": configuration})
					if err != nil {
						t.Fatal(err)
					}
					request += "\r\n---\r\n" + strings.ReplaceAll(string(body), "\n", "\r\n") + "...\r\n"
				}
				if _, err := io.WriteString(conn, request); err != nil {
					t.Fatal(err)
				}
				frame := readMachineTestFrame(t, reader)
				var document envelope
				if err := yaml.Unmarshal([]byte(frame), &document); err != nil {
					t.Fatal(err)
				}
				if document.Version != version || document.RequestID != id || document.Resource != resource || document.Error.Code != errorCode || !strings.Contains(frame, fmt.Sprintf("schema_version: %d\r\n", version)) || strings.ContainsAny(strings.ReplaceAll(frame, "\r\n", ""), "\r\n") {
					t.Fatalf("wrong correlated version/resource/result or CRLF frame: %s", frame)
				}
				if verb != "GET" && errorCode == "" && (!document.Result.Applied || !document.Result.Persisted) {
					t.Fatalf("upload did not durably apply: %s", frame)
				}
				if document.Revision != "" {
					revision = document.Revision
				}
				return document
			}
			initial, _ := w.configuration("DIALECT GO\r\nPASS RULE 3 MODE=FT8 AND SOURCE=SKIMMER\r\nDIALECT CC\r\n")
			wanted := initial.Clone()
			wanted.Filters.GO.Rules = []filter.RuleDefinition{
				{Slot: 4, Action: filter.RulePass, Expr: "MODE=CW AND SOURCE=HUMAN"},
				{Slot: 15, Action: filter.RuleReject, Expr: "MODE=RTTY"},
			}
			wanted.Filters.CC.Modes, wanted.Filters.CC.Sources = []string{"CW"}, []string{"HUMAN"}
			wanted.Filters.CC.Geography["DOC"] = filter.CCGeography{Global: filter.CCCategory{Action: filter.CCPass, Countries: []int{291}}, Bands: map[string]filter.CCCategory{"20": {Action: filter.CCOff}}}
			wanted.Filters.CC.DXBM = filter.CCDXBM{Active: true, BaseAllow: false, Slots: map[string]bool{"20-CW": true}}
			exchange("GET", "CONFIG", 7, nil, "")
			exchange("PUT", "CONFIG", 7, wanted, "")
			var restored filter.V7Configuration
			full := exchange("GET", "CONFIG", 7, nil, "")
			if err := full.Configuration.Decode(&restored); err != nil || !restored.Equal(wanted) || full.Status.Active != "cc" {
				t.Fatalf("full restore lost either bank while CC active: %v", err)
			}
			selected := exchange("GET", "FILTER", 7, nil, "")
			var active struct {
				Dialect string
				Filters map[string]any
			}
			if err := selected.Configuration.Decode(&active); err != nil || active.Dialect != "cc" || active.Filters["modes"] == nil || active.Filters["rules"] != nil {
				t.Fatalf("FILTER7 exported the wrong owner: %v", err)
			}
			beforeRevision := revision
			exchange("PATCH", "FILTER", 7, map[string]any{"dialect": "go", "filters": map[string]any{"rules": []any{}}}, "invalid_document")
			if revision != beforeRevision {
				t.Fatal("wrong FILTER tag changed revision")
			}
			exchange("PATCH", "FILTER", 7, map[string]any{"dialect": "cc", "filters": map[string]any{"modes": []string{"FT8"}}}, "")
			wanted.Filters.CC.Modes = []string{"FT8"}
			full = exchange("GET", "CONFIG", 7, nil, "")
			if err := full.Configuration.Decode(&restored); err != nil || !restored.Equal(wanted) {
				t.Fatalf("FILTER7 changed inactive GO/shared state: %v", err)
			}
			for _, resource := range []string{"FILTER", "CONFIG"} {
				exchange("GET", resource, 6, nil, "schema7_required")
			}
			legacy := exchange("GET", "SETTINGS", 6, nil, "")
			var settings map[string]any
			if err := legacy.Configuration.Decode(&settings); err != nil || settings["dialect"] != "cc" || settings["rules"] != nil || settings["filters"] != nil {
				t.Fatalf("legacy CC settings fabricated filter data: %v", err)
			}
			exchange("PATCH", "SETTINGS", 6, map[string]any{"dialect": "go"}, "")
			legacyRevision := revision
			path := filepath.Join(filter.UserDataDir, call+".yaml")
			beforeRefusal, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, resource := range []string{"FILTER", "CONFIG"} {
				exchange("GET", resource, 6, nil, "schema7_required")
			}
			exchange("PATCH", "FILTER", 6, map[string]any{"rules": []any{}}, "schema7_required")
			lower := filter.V6Configuration{Settings: wanted.Settings, Filters: filter.V6FilterConfiguration{
				Rules: []filter.RuleDefinition{{Slot: 9, Action: filter.RulePass, Expr: "MODE=CW"}},
			}}
			lower.Settings.Dialect = "go"
			exchange("PUT", "CONFIG", 6, lower, "schema7_required")
			exchange("VALIDATE", "CONFIG", 6, lower, "schema7_required")
			if revision != legacyRevision {
				t.Fatal("legacy refusal changed revision")
			}
			if after, err := os.ReadFile(path); err != nil || string(after) != string(beforeRefusal) {
				t.Fatalf("legacy refusal changed durable preferences: %v", err)
			}
			for _, resource := range []string{"SETTINGS", "CAPABILITIES"} {
				if doc := exchange("GET", resource, 6, nil, ""); doc.Status.Rules.Kind != 0 {
					t.Fatalf("legacy %s fabricated part of the expanded GO rule list", resource)
				}
			}
			exchange("PATCH", "SETTINGS", 6, map[string]any{"solar_summary_minutes": 15}, "")
			full = exchange("GET", "CONFIG", 7, nil, "")
			if err := full.Configuration.Decode(&restored); err != nil || len(restored.Filters.GO.Rules) != 2 ||
				restored.Filters.GO.Rules[1] != wanted.Filters.GO.Rules[1] || restored.Settings.SolarSummaryMinutes != 15 ||
				!restored.Filters.CC.Equal(wanted.Filters.CC) {
				t.Fatalf("legacy settings affected bank ownership: %v", err)
			}
			doc := exchange("GET", "CAPABILITIES", 7, nil, "")
			var limits struct {
				Current map[string]int `yaml:"go_rule_limits"`
				Legacy  struct {
					Rules map[string]int `yaml:"rule_limits"`
				} `yaml:"go_legacy_schema6_capabilities"`
			}
			if err := doc.Configuration.Decode(&limits); err != nil || limits.Current["max_slot"] != 15 ||
				limits.Current["max_rules"] != 16 || limits.Legacy.Rules["max_slot"] != 9 || limits.Legacy.Rules["max_rules"] != 10 {
				t.Fatalf("incorrect advertised rule capacity: %+v (%v)", limits, err)
			}
			exchange("PATCH", "SETTINGS", 6, map[string]any{"dialect": "cc"}, "")
			beforeLoad, _ := w.configuration("SAVE PRESET NATIVE7\r\nDIALECT GO\r\nPASS RULE 7 MODE=RTTY\r\nSAVE PRESET BOOLEAN7\r\n")
			loaded, feedback := w.configuration("LOAD PRESET NATIVE7\r\n")
			if loaded.Settings.Dialect != "cc" || !loaded.Filters.CC.Equal(wanted.Filters.CC) || !(filter.V6Configuration{Filters: loaded.Filters.GO}).Equal(filter.V6Configuration{Filters: beforeLoad.Filters.GO}) || !strings.Contains(feedback, "Dialect switched to CC") {
				t.Fatal("tagged native LOAD lost inactive GO or failed to switch")
			}
			verify := func() {
				t.Helper()
				document := exchange("GET", "CONFIG", 7, nil, "")
				var actual filter.V7Configuration
				if err := document.Configuration.Decode(&actual); err != nil || !actual.Equal(loaded) || document.Status.Active != "cc" {
					t.Fatalf("complete machine snapshot lost final state: %v", err)
				}
				for dialect, name := range map[string]string{"go": "BOOLEAN7", "cc": "NATIVE7"} {
					status := document.Status.Presets[dialect]
					if !status.Associated || status.Modified || status.Name != name {
						t.Fatalf("%s reference lost/changed after tagged LOAD or reconnect: %+v", dialect, status)
					}
				}
				stored, err := os.ReadFile(filepath.Join(filter.UserDataDir, call+".yaml"))
				if err != nil || !strings.HasPrefix(string(stored), "configuration_version: 7\n") {
					t.Fatalf("immediate strict7 storage marker missing: %v", err)
				}
				record, err := filter.DecodeV7UserRecord(stored)
				if err != nil || !record.Configuration.Equal(loaded) || record.Presets.GO == nil || record.Presets.CC == nil || record.Presets.GO.Name != "BOOLEAN7" || record.Presets.CC.Name != "NATIVE7" || !record.Presets.GO.Baseline.MatchesConfiguration(loaded) || !record.Presets.CC.Baseline.MatchesConfiguration(loaded) {
					t.Fatalf("durable both-bank preferences/references differ: %v", err)
				}
			}
			verify() // The command save, not disconnect autosave, must be durable.
			closeHandshakeTranscriptSession(t, conn, done)
			conn, reader, _, _ = connectUpgradeSession(t, s, call)
			verify()
			w = nativeTCPWitness{t: t, server: s, conn: conn, reader: reader}
			lowerOnly, _ := w.configuration("DIALECT GO\r\nRESET FILTER RULE 15\r\n")
			if len(lowerOnly.Filters.GO.Rules) != 2 {
				t.Fatal("removing a higher slot changed the lower bank")
			}
			if doc := exchange("GET", "CONFIG", 6, nil, ""); doc.Status.Rules.Kind == 0 {
				t.Fatal("an applied baseline alone blocked the legacy view")
			}
			exchange("PATCH", "SETTINGS", 6, map[string]any{"solar_summary_minutes": 30}, "")
			stored, err := filter.LoadV7UserRecord(call)
			if err != nil || stored.Presets.GO == nil || len(stored.Presets.GO.Baseline.GO.Rules) != 3 ||
				stored.Presets.GO.Baseline.GO.Rules[2].Slot != 15 {
				t.Fatalf("legacy settings lost the applied upper-slot baseline: %v", err)
			}
		})
	}
}
