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
	} `json:"experiment"`
}

// describe returns one plain-language state for a manifest record.
func (r *replayCWRetention) describe() string {
	if r == nil || (!r.FrequencySeparation && !r.BurstWPM && !r.Experiment.BurstAllFamilies &&
		r.Experiment.OwnSupportK == 0 && r.Experiment.OwnSupportGapHz == 0) {
		return "CW retention safeguards did not run"
	}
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
	if r.Experiment.OwnSupportK > 0 {
		parts = append(parts, fmt.Sprintf("own-support guard K=%d", r.Experiment.OwnSupportK))
	}
	if r.Experiment.OwnSupportGapHz > 0 {
		parts = append(parts, fmt.Sprintf("own-support gap %.0f Hz with K=%d", r.Experiment.OwnSupportGapHz, r.Experiment.OwnSupportGapK))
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
