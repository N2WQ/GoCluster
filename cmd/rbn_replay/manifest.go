package main

import "dxcluster/download"

type replayManifest struct {
	DateUTC string `json:"date_utc"`

	ConfigLoadedFrom string `json:"config_loaded_from"`
	ArchiveDir       string `json:"archive_dir"`
	OutputDir        string `json:"output_dir"`

	InputZipPath string            `json:"input_zip_path"`
	InputZipMeta download.Metadata `json:"input_zip_meta"`

	StartedAtUTC  string              `json:"started_at_utc"`
	FinishedAtUTC string              `json:"finished_at_utc"`
	GoVersion     string              `json:"go_version"`
	LicenseInputs replayLicenseInputs `json:"license_inputs"`

	CSV struct {
		Header             []string `json:"header"`
		RecordsTotal       int64    `json:"records_total"`
		RecordsProcessed   int64    `json:"records_processed"`
		RecordsSkippedMode int64    `json:"records_skipped_mode"`
		RecordsSkippedBad  int64    `json:"records_skipped_bad"`
	} `json:"csv"`

	Outputs struct {
		RunbookSamplesLog string `json:"runbook_samples_log"`
		IntervalsCSV      string `json:"intervals_csv"`
		ThresholdHitsCSV  string `json:"threshold_hits_csv"`
		GatesJSON         string `json:"gates_json"`
		ManifestJSON      string `json:"manifest_json"`
		PerSpotJSONL      string `json:"per_spot_jsonl,omitempty"`
	} `json:"outputs"`

	// InputHashes identifies config, model assets and executable.
	InputHashes *replayInputHashes `json:"input_hashes,omitempty"`
	// CustomSCPSeed is present when -custom-scp-seed copied prior history.
	CustomSCPSeed *replayCustomSCPSeed `json:"custom_scp_seed,omitempty"`
	// CustomSCP is present when the replay owns a Custom SCP store.
	CustomSCP *replayCustomSCPSummary `json:"custom_scp,omitempty"`
	// CWRetention is present when ordinary replay ran the CW retention
	// safeguards or an experiment guard. Absent means none ran.
	CWRetention *replayCWRetentionManifest `json:"cw_retention,omitempty"`
	// SimilarCallTrial is present only when -similar-call-trial ran.
	SimilarCallTrial *replaySimilarTrial `json:"similar_call_trial,omitempty"`

	Results struct {
		Drops struct {
			QueueFull     uint64 `json:"queue_full"`
			MaxKeys       uint64 `json:"max_keys"`
			MaxCandidates uint64 `json:"max_candidates"`
			MaxReporters  uint64 `json:"max_reporters"`
		} `json:"drops"`

		Stability replayStabilitySummary `json:"stability"`
		ABMetrics replayABMetrics        `json:"ab_metrics"`
	} `json:"results"`
}

// replayCustomSCPSummary records the replay-owned Custom SCP clock and the
// retained history at load and at end of day (ADR-0445). Counts let operators
// confirm that historical dates actually accumulated support evidence.
type replayCustomSCPSummary struct {
	ClockMode              string `json:"clock_mode"`
	LoadAtUTC              string `json:"load_at_utc"`
	LoadedObservationKeys  int    `json:"loaded_observation_keys"`
	LoadedStaticCalls      int    `json:"loaded_static_calls"`
	EndObservationKeys     int    `json:"end_observation_keys"`
	EndObservationSpotters int    `json:"end_observation_spotters"`
	EndStaticCalls         int    `json:"end_static_calls"`
}
