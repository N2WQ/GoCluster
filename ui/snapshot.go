package ui

import "time"

// Snapshot is a structured UI snapshot built by the main stats loop.
// The producer keeps it immutable during publication. IngestLines and
// PipelineLines, when present, replace the corresponding Overview sections.
type Snapshot struct {
	GeneratedAt      time.Time
	OverviewLines    []string
	EventsMemoryLine string
	IngestLines      []string
	IngestRBNStatus  string
	PipelineLines    []string
	NetworkLines     []string
}
