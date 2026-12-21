// File role: Records content hashes of the replay's configuration, model assets
// and executable so separate replay runs can prove they used identical inputs.
// Crawler notes: The Custom SCP seed (custom_scp_seed.go) accepts only a source
// run whose recorded hashes equal the current run's.
// Related docs: docs/rbn_replay.md.
// Related tests: cmd/rbn_replay/custom_scp_seed_test.go.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"

	"dxcluster/config"
)

// replayInputHashes identifies the inputs that determine replay behavior apart
// from the archive day itself (whose hash is in InputZipMeta).
type replayInputHashes struct {
	ConfigDir     string            `json:"config_dir"`
	ConfigSHA256  string            `json:"config_sha256"`
	Assets        map[string]string `json:"assets_sha256"`
	ExecutableSHA string            `json:"executable_sha256"`
	VCSRevision   string            `json:"vcs_revision,omitempty"`
	VCSModified   string            `json:"vcs_modified,omitempty"`
}

// computeReplayInputHashes hashes every YAML file in the config directory,
// the configured correction model assets and CTY file, and the running binary.
func computeReplayInputHashes(configDir string, cfg *config.Config) (replayInputHashes, error) {
	out := replayInputHashes{ConfigDir: configDir, Assets: map[string]string{}}
	entries, err := os.ReadDir(configDir)
	if err != nil {
		return out, fmt.Errorf("hash config dir %s: %w", configDir, err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && (strings.HasSuffix(e.Name(), ".yaml") || strings.HasSuffix(e.Name(), ".yml")) {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	h := sha256.New()
	for _, name := range names {
		sum, err := fileSHA256(filepath.Join(configDir, name))
		if err != nil {
			return out, err
		}
		fmt.Fprintf(h, "%s %s\n", name, sum)
	}
	out.ConfigSHA256 = hex.EncodeToString(h.Sum(nil))
	if cfg != nil {
		cc := cfg.CallCorrection
		assets := []string{cc.SpotterReliabilityFile, cc.SpotterReliabilityFileCW, cc.SpotterReliabilityFileRTTY}
		if cfg.CTY.Enabled {
			assets = append(assets, cfg.CTY.File)
		}
		if cc.ConfusionModelEnabled {
			assets = append(assets, cc.ConfusionModelFile)
		}
		for _, path := range assets {
			path = strings.TrimSpace(path)
			if path == "" {
				continue
			}
			// An unreadable asset is recorded, not fatal here: the asset
			// loaders own the operator-facing validation error.
			sum, err := fileSHA256(path)
			if err != nil {
				sum = "unreadable"
			}
			out.Assets[filepath.ToSlash(path)] = sum
		}
	}
	exe, err := os.Executable()
	if err != nil {
		return out, fmt.Errorf("locate replay executable: %w", err)
	}
	if out.ExecutableSHA, err = fileSHA256(exe); err != nil {
		return out, err
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				out.VCSRevision = setting.Value
			case "vcs.modified":
				out.VCSModified = setting.Value
			}
		}
	}
	return out, nil
}

// sameReplayInputs reports the first field that differs between two runs.
func sameReplayInputs(a, b replayInputHashes) (bool, string) {
	switch {
	case a.ConfigSHA256 != b.ConfigSHA256:
		return false, "config"
	case a.ExecutableSHA != b.ExecutableSHA:
		return false, "executable"
	case len(a.Assets) != len(b.Assets):
		return false, "assets"
	}
	for path, sum := range a.Assets {
		if b.Assets[path] != sum {
			return false, "asset " + path
		}
	}
	return true, ""
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("hash %s: %w", path, err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash %s: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
