package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"gopkg.in/yaml.v3"
)

func TestClubLogSharedDeploymentSecrets(t *testing.T) {
	const rankToken = "cl_credential-fixture"
	const infoToken = "ipinfo-credential._~-"
	const openaiToken = "sk-openai-companion-fixture"
	const rankEntry = "CLUBLOG_TOKEN=" + rankToken + "\r\n"
	const infoEntry = "IPINFO_DOWNLOAD_TOKEN=" + infoToken + "\r\n"
	const otherEntry = "OPENAI_API_KEY=" + openaiToken + "\r\n"
	const malformedRank = "cl_malformed-fixture"
	const malformedInfo = "ipinfo-malformed-fixture"

	t.Setenv("CLUBLOG_TOKEN", "cl_ambient-decoy")
	t.Setenv("IPINFO_DOWNLOAD_TOKEN", "ambient-ipinfo-decoy")
	t.Setenv("OPENAI_API_KEY", "ambient-openai-decoy")

	for _, tc := range []struct {
		name, file           string
		clubLog, ipinfo      bool
		warnIPInfo, disabled bool
	}{
		{name: "both credentials", file: "\ufeff# shared deployment\r\n" + rankEntry + otherEntry + infoEntry, clubLog: true, ipinfo: true},
		{name: "file missing"},
		{name: "IPinfo key missing", file: rankEntry + otherEntry, clubLog: true, warnIPInfo: true},
		{name: "Club Log key missing", file: infoEntry + otherEntry, ipinfo: true},
		{name: "Club Log key malformed", file: infoEntry + otherEntry + "CLUBLOG_TOKEN=" + malformedRank + "!\r\n", ipinfo: true},
		{name: "Club Log key repeated", file: rankEntry + infoEntry + otherEntry + "CLUBLOG_TOKEN=" + malformedRank, ipinfo: true},
		{name: "IPinfo key malformed", file: rankEntry + otherEntry + "IPINFO_DOWNLOAD_TOKEN=" + malformedInfo + "!\r\n", clubLog: true, warnIPInfo: true},
		{name: "IPinfo key repeated", file: rankEntry + infoEntry + otherEntry + "IPINFO_DOWNLOAD_TOKEN=" + malformedInfo, clubLog: true, warnIPInfo: true},
		{name: "disabled Club Log ignores its key", file: infoEntry + "CLUBLOG_TOKEN\r\n", ipinfo: true, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			configDir := filepath.Join(root, "operator-config")
			stateDir := filepath.Join(root, "clublog-state")
			writeClubLogStartupFixture(t, configDir, stateDir, !tc.disabled)
			if tc.file != "" {
				secretsDir := filepath.Join(root, "secrets")
				if err := os.Mkdir(secretsDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(secretsDir, ".env"), []byte(tc.file), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			cfg, diagnostics, err := config.LoadWithDiagnostics(configDir)
			if err != nil {
				t.Fatal("configuration with the synthetic secrets file failed to load")
			}
			expectedIPInfo := ""
			if tc.ipinfo {
				expectedIPInfo = infoToken
			}
			if cfg.Reputation.IPInfoDownloadEnabled != tc.ipinfo || cfg.Reputation.IPInfoDownloadToken != expectedIPInfo {
				t.Fatal("IPinfo did not select its own credential")
			}
			warnIPInfo := false
			for _, message := range diagnostics.Warnings {
				warnIPInfo = warnIPInfo || strings.HasPrefix(message, "IPinfo download ")
			}
			if warnIPInfo != tc.warnIPInfo {
				t.Fatal("IPinfo startup warning did not reflect its own credential")
			}

			// A current-directory default would read this valid decoy on cases
			// where the selected config has no usable Club Log credential.
			decoyDir := filepath.Join(root, "data", "secrets")
			if err := os.MkdirAll(decoyDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(decoyDir, ".env"), []byte("CLUBLOG_TOKEN=cl_wrong_directory"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Chdir(root)
			r := newClusterRuntime(BuildInfo{}, cfg, cfg.LoadedFrom, diagnostics)
			var logs bytes.Buffer
			oldWriter := log.Writer()
			log.SetOutput(&logs)
			r.configureClubLog()
			log.SetOutput(oldWriter)

			combined := strings.Join(diagnostics.Warnings, "\n") + logs.String()
			for _, secret := range []string{rankToken, infoToken, openaiToken, malformedRank, malformedInfo} {
				if strings.Contains(combined, secret) {
					t.Fatal("startup diagnostics exposed a fixture credential")
				}
			}
			if os.Getenv("CLUBLOG_TOKEN") != "cl_ambient-decoy" ||
				os.Getenv("IPINFO_DOWNLOAD_TOKEN") != "ambient-ipinfo-decoy" ||
				os.Getenv("OPENAI_API_KEY") != "ambient-openai-decoy" {
				t.Fatal("startup imported file values into the process environment")
			}
			wantCredentialLog := !tc.disabled && !tc.clubLog
			if strings.Contains(logs.String(), "Club Log credential unavailable") != wantCredentialLog {
				t.Fatal("Club Log startup diagnostic did not reflect its own credential")
			}
			if tc.disabled {
				if r.clubLog != nil {
					t.Fatal("disabled Club Log initialized a service")
				}
				return
			}
			if r.clubLog == nil {
				t.Fatal("enabled Club Log did not initialize its cache service")
			}
			status := r.clubLog.Status()
			if tc.clubLog {
				if status.State != "waiting" || status.Reason != "" {
					t.Fatalf("valid credential has unexpected status: %+v", status)
				}
			} else if status.State != "paused" || status.Reason != "credential unavailable" {
				t.Fatalf("unusable credential has unexpected status: %+v", status)
			}
			if rank, world := r.clubLog.Rank(1, "20m", "CW"); rank != 7 || !world {
				t.Fatal("the existing rank was lost while selecting credentials")
			}
			if !tc.clubLog {
				cachePath := filepath.Join(stateDir, "rankings.json")
				before, err := os.ReadFile(cachePath)
				if err != nil {
					t.Fatal(err)
				}
				r.ctx = t.Context()
				r.startClubLog()
				t.Cleanup(r.stopClubLog)
				select {
				case <-r.clubLogDone:
				case <-time.After(5 * time.Second):
					t.Fatal("the cache reader retained a fetch worker")
				}
				after, err := os.ReadFile(cachePath)
				if err != nil || !bytes.Equal(before, after) {
					t.Fatal("the cache reader changed its ranking file")
				}
				entries, err := os.ReadDir(stateDir)
				if err != nil || len(entries) != 1 || entries[0].Name() != "rankings.json" {
					t.Fatalf("the cache reader created state files: %v, %v", entries, err)
				}
			}
		})
	}
}

func writeClubLogStartupFixture(t *testing.T, configDir, stateDir string, enabled bool) {
	t.Helper()
	shipped := filepath.Join("..", "..", "data", "config")
	if err := os.CopyFS(configDir, os.DirFS(shipped)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(configDir, "data.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := yaml.Unmarshal(data, &settings); err != nil {
		t.Fatal(err)
	}
	settings["clublog"] = map[string]any{"enabled": enabled, "callsign": "N2WQ", "state_dir": stateDir}
	data, err = yaml.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A fixture world rank proves offline cache availability independently of
	// credential selection. This test never starts the network worker.
	cache := json.RawMessage(`{"Version":1,"Callsign":"N2WQ","Lists":[{"Fetched":"2026-01-01T00:00:00Z","Ranks":[0,7]}]}`)
	envelope, err := json.Marshal(struct {
		Data   json.RawMessage
		Digest [32]byte
	}{cache, sha256.Sum256(cache)})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "rankings.json"), envelope, 0o600); err != nil {
		t.Fatal(err)
	}
}
