package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"dxcluster/internal/secretfile"
)

const (
	ipinfoTokenFilePrefix = "file:"
	ipinfoTokenFileKey    = "IPINFO_DOWNLOAD_TOKEN"
)

var ipinfoFileTokenPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)

// Keep the effective download setting boolean for the runtime. Auto opts in
// only after the configured local file supplies a usable credential.
func prepareIPInfoDownloadMode(raw map[string]any) bool {
	reputation, ok := raw["reputation"].(map[string]any)
	if !ok {
		return false
	}
	mode, ok := reputation["ipinfo_download_enabled"].(string)
	if !ok || mode != "auto" {
		return false
	}
	reputation["ipinfo_download_enabled"] = true
	return true
}

// Resolve the file at startup, after YAML validation, so diagnostics from the
// shared decoder never receive material read from the token file.
func resolveIPInfoDownloadToken(cfg *Config, automatic bool, diagnostics *LoadDiagnostics) {
	reputation := &cfg.Reputation
	value := strings.TrimSpace(reputation.IPInfoDownloadToken)
	name, fromFile := strings.CutPrefix(value, ipinfoTokenFilePrefix)
	if !reputation.Enabled || !reputation.IPInfoDownloadEnabled {
		if fromFile || automatic {
			reputation.IPInfoDownloadEnabled = false
			reputation.IPInfoDownloadToken = ""
		}
		return
	}
	if !automatic && !fromFile {
		return
	}

	reputation.IPInfoDownloadEnabled = false
	reputation.IPInfoDownloadToken = ""
	name = strings.TrimSpace(name)
	if !fromFile || name == "" {
		diagnostics.addWarning("IPinfo download requires a nonempty file: reference in ipinfo_download_token")
		return
	}
	if !filepath.IsAbs(name) {
		name = filepath.Join(cfg.LoadedFrom, name)
	}
	token, err := secretfile.ReadAssignment(name, ipinfoTokenFileKey, ipinfoFileTokenPattern.MatchString)
	if err != nil {
		if !automatic || !errors.Is(err, os.ErrNotExist) {
			diagnostics.addWarning(fmt.Sprintf("IPinfo download disabled for credential file %q: %s", name, err))
		}
		return
	}
	reputation.IPInfoDownloadEnabled = true
	reputation.IPInfoDownloadToken = token
}
