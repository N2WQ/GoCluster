// File role: Classifies the two built-in RBN feeds for the native console and
// sampled ingest health reports. A successful handoff means queue acceptance.
package cluster

import "time"

type rbnFeedState uint8

const (
	rbnFeedDisabled rbnFeedState = iota
	rbnFeedDisconnected
	rbnFeedAwaiting
	rbnFeedQuiet
	rbnFeedReceiving
)

type rbnFeedActivity struct {
	state       rbnFeedState
	lastHandoff time.Time
	sampledAt   time.Time
}

func classifyRBNFeed(connected bool, lastHandoff, sampledAt time.Time) rbnFeedActivity {
	activity := rbnFeedActivity{state: rbnFeedDisconnected, sampledAt: sampledAt}
	if !connected {
		return activity
	}
	activity.lastHandoff = lastHandoff
	switch {
	case lastHandoff.IsZero():
		activity.state = rbnFeedAwaiting
	case sampledAt.Sub(lastHandoff) > ingestIdleThreshold:
		activity.state = rbnFeedQuiet
	default:
		activity.state = rbnFeedReceiving
	}
	return activity
}

func rbnFamilyState(cw, ft rbnFeedState) rbnFeedState {
	switch {
	case cw == rbnFeedReceiving || ft == rbnFeedReceiving:
		return rbnFeedReceiving
	case cw.connected() || ft.connected():
		return rbnFeedQuiet
	case cw == rbnFeedDisabled && ft == rbnFeedDisabled:
		return rbnFeedDisabled
	default:
		return rbnFeedDisconnected
	}
}

func (s rbnFeedState) connected() bool {
	return s == rbnFeedAwaiting || s == rbnFeedQuiet || s == rbnFeedReceiving
}

func (s rbnFeedState) label() (text, color string) {
	switch s {
	case rbnFeedReceiving:
		return "Receiving spots", "green"
	case rbnFeedAwaiting:
		return "Awaiting first spot", "yellow"
	case rbnFeedQuiet:
		return "Connected · no recent spots", "yellow"
	case rbnFeedDisconnected:
		return "Disconnected", "red"
	default:
		return "Disabled", ""
	}
}

func (s rbnFeedState) eventValue() string {
	switch s {
	case rbnFeedReceiving:
		return "receiving"
	case rbnFeedAwaiting:
		return "awaiting_first"
	case rbnFeedQuiet:
		return "quiet"
	default:
		return "disconnected"
	}
}
