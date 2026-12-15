package ui

import (
	"net/netip"
	"time"
)

// Snapshot is a structured UI snapshot built by the main stats loop.
// The producer keeps it immutable during publication. IngestLines and
// PipelineLines, when present, replace the corresponding Overview sections.
type Snapshot struct {
	GeneratedAt      time.Time
	OverviewLines    []string
	ExternalIPv4     netip.Addr // Optional local header field, omitted as a unit on narrow screens.
	EventsMemoryLine string
	IngestLines      []string
	IngestRBNStatus  string
	PipelineLines    []string
	NetworkLines     []string
}
