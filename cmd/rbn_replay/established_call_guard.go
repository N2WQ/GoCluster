// File role: How ordinary replay runs the established-call safeguard
// (correctionflow.CWEstablishedCallRetained): it follows the shipped switch,
// and -established-call-guard forces it on.
// Related docs: docs/rbn_replay.md (Established-call guard), ADR-0466.
// Related tests: cmd/rbn_replay/established_call_guard_test.go.
package main

import (
	"errors"

	"dxcluster/spot"
)

const (
	establishedSourceConfig = "config"
	establishedSourceFlag   = "flag"
)

var errEstablishedCallGuardSetup = errors.New("-established-call-guard needs call_correction.custom_scp.enabled=true")

// establishedCallSource says why the safeguard runs, or "" when it does not.
// Like live, the switch does nothing without Custom SCP. It is derived from
// configuration and flags alone.
func (r *replayRunner) establishedCallSource() string {
	cc := &r.cfg.CallCorrection
	switch {
	case r.request.study || !cc.Enabled || !cc.CustomSCP.Enabled:
		return ""
	case cc.CWEstablishedCallEnabled:
		return establishedSourceConfig
	case r.request.cwExperiment.EstablishedCallGuard:
		return establishedSourceFlag
	}
	return ""
}

// callHistory is the store the safeguard reads; nil without Custom SCP.
func (r *replayRunner) callHistory() *spot.CustomSCPStore {
	if store, ok := r.recentBandStore.(*spot.CustomSCPStore); ok {
		return store
	}
	return nil
}
