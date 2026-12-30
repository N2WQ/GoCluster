// File role: Builds the report's replay caveat from each per-spot file's
// sibling rbn_replay manifest, so a report states whether the CW retention
// safeguards ran instead of assuming they did not.
// Related docs: cmd/callcorr_truth/README.md, docs/rbn_replay.md.
// Related tests: cmd/callcorr_truth/replay_caveat_test.go.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// replayCWRetention mirrors the fields of rbn_replay's manifest record that
// the caveat reports. An absent record means the safeguards did not run.
type replayCWRetention struct {
	FrequencySeparation bool `json:"frequency_separation"`
	BurstWPM            bool `json:"burst_wpm"`
	Experiment          struct {
		BurstAllFamilies bool    `json:"burst_all_families"`
		OwnSupportK      int     `json:"own_support_k"`
		OwnSupportGapHz  float64 `json:"own_support_gap_hz"`
		OwnSupportGapK   int     `json:"own_support_gap_k"`
		EstablishedCall  bool    `json:"established_call_guard"`
	} `json:"experiment"`
	// OwnSupport is the rule set that ran (ADR-0447); older manifests carry
	// only the experiment fields. When present it wins.
	OwnSupport *struct {
		K     int     `json:"k"`
		GapHz float64 `json:"gap_hz"`
		GapK  int     `json:"gap_k"`
	} `json:"own_support"`
	// EstablishedCall is "config" or "flag" (ADR-0466); the replay-only trial
	// before it recorded the experiment flag alone.
	EstablishedCall string `json:"established_call"`
}

// ownSupport returns the own-support rule set that ran: the record when
// present, else a pre-ADR-0447 manifest's experiment flags.
func (r *replayCWRetention) ownSupport() (k int, gapHz float64, gapK int) {
	if r.OwnSupport != nil {
		return r.OwnSupport.K, r.OwnSupport.GapHz, r.OwnSupport.GapK
	}
	// A newer manifest without the record ran no own-support rule; its
	// experiment fields are then zero, so this fallback holds for both forms.
	return r.Experiment.OwnSupportK, r.Experiment.OwnSupportGapHz, r.Experiment.OwnSupportGapK
}

// describe returns one plain-language state for a manifest record.
func (r *replayCWRetention) describe() string {
	if r == nil {
		return "CW retention safeguards did not run"
	}
	k, gapHz, gapK := r.ownSupport()
	var parts []string
	if r.FrequencySeparation {
		parts = append(parts, "frequency separation")
	}
	if r.BurstWPM {
		burst := "burst/WPM"
		if r.Experiment.BurstAllFamilies {
			burst += " (all receiver families)"
		}
		parts = append(parts, burst)
	}
	if k > 0 {
		parts = append(parts, fmt.Sprintf("own-support guard K=%d", k))
	}
	if gapHz > 0 {
		parts = append(parts, fmt.Sprintf("own-support gap %.0f Hz with K=%d", gapHz, gapK))
	}
	switch {
	case r.EstablishedCall == "config":
		parts = append(parts, "established call")
	case r.EstablishedCall != "" || r.Experiment.EstablishedCall:
		parts = append(parts, "established call (forced by flag)")
	}
	if len(parts) == 0 {
		return "CW retention safeguards did not run"
	}
	return "CW retention safeguards ran: " + strings.Join(parts, ", ")
}

// replayCaveat reads manifest.json beside each per-spot file.
func replayCaveat(perSpot []string) (string, error) {
	states := make([]string, 0, len(perSpot))
	for _, path := range perSpot {
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "manifest.json"))
		if errors.Is(err, fs.ErrNotExist) {
			states = append(states, "unknown for "+path+" (no manifest)")
			continue
		}
		if err != nil {
			return "", fmt.Errorf("read replay manifest for %s: %w", path, err)
		}
		var m struct {
			CWRetention *replayCWRetention `json:"cw_retention"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			return "", fmt.Errorf("parse replay manifest for %s: %w", path, err)
		}
		states = append(states, m.CWRetention.describe())
	}
	state := "no per-spot files"
	if len(states) > 0 {
		state = states[0]
		for _, s := range states[1:] {
			if s != state {
				state = "differs by file: " + strings.Join(states, "; ")
				break
			}
		}
	}
	return "Replay outcomes, not the live pipeline: stabilizer rechecks, S floor and suppressor are absent. " + state + ".", nil
}
