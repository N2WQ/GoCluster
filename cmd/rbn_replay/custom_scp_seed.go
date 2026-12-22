// File role: Optional Custom SCP history seed for multi-day replay baselines.
// Crawler notes: -custom-scp-seed names the output directory of a completed
// replay of the previous UTC day. Its closed custom_scp_runtime store is copied
// (never opened in place) into this run before the store opens; resolver,
// temporal and adaptive state still start cold. Only a source whose manifest is
// complete and whose input hashes equal this run's is accepted.
// Related docs: docs/rbn_replay.md, docs/decisions/ADR-0445-custom-scp-replay-clock.md.
// Related tests: cmd/rbn_replay/custom_scp_seed_test.go.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// customSCPSeedMaxBytes bounds the copied seed; a single replay day's store is
// far smaller, so a larger source indicates the wrong directory.
const customSCPSeedMaxBytes int64 = 8 << 30

// replayCustomSCPSeed records the accepted seed source in the manifest.
type replayCustomSCPSeed struct {
	SourceOutputDir string `json:"source_output_dir"`
	SourceDateUTC   string `json:"source_date_utc"`
	Files           int    `json:"files"`
	Bytes           int64  `json:"bytes"`
}

// validateCustomSCPSeedSource checks the source run's manifest before any
// scratch state is replaced.
func validateCustomSCPSeedSource(sourceDir string, dayStart time.Time, current replayInputHashes, retention replayCWRetentionSignature) error {
	var source replayManifest
	raw, err := os.ReadFile(filepath.Join(sourceDir, "manifest.json"))
	if err != nil {
		return fmt.Errorf("custom SCP seed: read source manifest: %w", err)
	}
	if err := json.Unmarshal(raw, &source); err != nil {
		return fmt.Errorf("custom SCP seed: parse source manifest: %w", err)
	}
	if source.FinishedAtUTC == "" {
		return errors.New("custom SCP seed: source run is not complete (no finished_at_utc)")
	}
	wantDate := dayStart.Add(-24 * time.Hour).Format("2006-01-02")
	if source.DateUTC != wantDate {
		return fmt.Errorf("custom SCP seed: source date %s is not the previous UTC day %s", source.DateUTC, wantDate)
	}
	if source.CustomSCP == nil || source.CustomSCP.ClockMode != "replay" {
		return errors.New("custom SCP seed: source run did not own a replay-clock Custom SCP store")
	}
	if source.InputHashes == nil {
		return errors.New("custom SCP seed: source manifest has no input hashes")
	}
	if same, field := sameReplayInputs(*source.InputHashes, current); !same {
		return fmt.Errorf("custom SCP seed: source %s hash differs from this run", field)
	}
	if got := source.CWRetention.signature(); got != retention {
		return fmt.Errorf("custom SCP seed: source CW retention %+v differs from this run %+v", got, retention)
	}
	return nil
}

// copyCustomSCPSeed copies the closed source store into dest, which must not
// exist. Only regular files and directories are accepted.
func copyCustomSCPSeed(sourceDir, dest string) (replayCustomSCPSeed, error) {
	info := replayCustomSCPSeed{SourceOutputDir: sourceDir}
	src := filepath.Join(sourceDir, "custom_scp_runtime")
	if st, err := os.Stat(src); err != nil {
		return info, fmt.Errorf("custom SCP seed: source store %s missing: %w", src, err)
	} else if !st.IsDir() {
		return info, fmt.Errorf("custom SCP seed: source store %s is not a directory", src)
	}
	// Size the tree first so an oversized source fails before copying.
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("custom SCP seed: non-regular file %s", path)
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		info.Files++
		info.Bytes += fi.Size()
		if info.Bytes > customSCPSeedMaxBytes {
			return fmt.Errorf("custom SCP seed: source exceeds %d bytes", customSCPSeedMaxBytes)
		}
		return nil
	})
	if err != nil {
		return info, err
	}
	if info.Files == 0 {
		return info, errors.New("custom SCP seed: source store is empty")
	}
	if _, err := os.Stat(dest); !errors.Is(err, fs.ErrNotExist) {
		return info, fmt.Errorf("custom SCP seed: destination %s already exists", dest)
	}
	err = filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dest, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		return copySeedFile(path, target)
	})
	if err != nil {
		return info, fmt.Errorf("custom SCP seed: copy: %w", err)
	}
	return info, nil
}

func copySeedFile(src, dst string) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	if _, err = io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}
