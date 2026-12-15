package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunRendersTelnetPortFromCheckedInConfig(t *testing.T) {
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "README.md.template")
	outputPath := filepath.Join(dir, "README.md")

	template := "connect with:\n\ntelnet localhost {{ .TelnetPort }}\n"
	if err := os.WriteFile(templatePath, []byte(template), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}

	if err := run(templatePath, filepath.Join("..", "..", "data", "config"), outputPath, defaultTarget); err != nil {
		t.Fatalf("run() error: %v", err)
	}

	rendered, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !strings.Contains(string(rendered), "telnet localhost 8300") {
		t.Fatalf("rendered README did not use checked-in telnet.port:\n%s", rendered)
	}
}

func TestRunRejectsUnresolvedTemplateMarker(t *testing.T) {
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "README.md.template")
	outputPath := filepath.Join(dir, "README.md")

	template := "telnet localhost {{ .TelnetPort }}\n{{ \"{{UNRESOLVED}}\" }}\n"
	if err := os.WriteFile(templatePath, []byte(template), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}

	err := run(templatePath, filepath.Join("..", "..", "data", "config"), outputPath, defaultTarget)
	if err == nil || !strings.Contains(err.Error(), "unresolved template marker") {
		t.Fatalf("expected unresolved marker error, got %v", err)
	}
}

func TestReleaseTemplateUsesTargetAndStagedPort(t *testing.T) {
	root := filepath.Join("..", "..")
	cfg := filepath.Join(t.TempDir(), "config")
	if err := os.CopyFS(cfg, os.DirFS(filepath.Join(root, "data", "config"))); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg, "runtime.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	staged := strings.Replace(string(raw), "port: 8300", "port: 51821", 1)
	if err := os.WriteFile(path, []byte(staged), 0o600); err != nil {
		t.Fatal(err)
	}
	tmpl := filepath.Join(root, "docs", "release", "README.md.template")
	for _, tc := range []struct {
		target, platform, extraction, launch, unexpected string
	}{
		{defaultTarget, "Windows amd64", "Extract All", `.\gocluster.exe`, "systemd"},
		{"windows-arm64", "Windows arm64", "Extract All", `.\gocluster.exe`, "systemd"},
		{"linux-amd64", "Linux amd64", "tar -xzf gocluster-linux-amd64.tar.gz", "./gocluster", ".exe"},
		{"linux-arm64", "Linux arm64", "tar -xzf gocluster-linux-arm64.tar.gz", "./gocluster", ".exe"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "README.md")
			if err := run(tmpl, cfg, out, tc.target); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{tc.platform, tc.extraction, tc.launch, "DXC_CONFIG_PATH", "telnet localhost 51821", "prop_prior_fallback", "](docs/clublog.md)"} {
				if !strings.Contains(string(data), want) {
					t.Errorf("missing %q", want)
				}
			}
			for _, bad := range []string{tc.unexpected, "voacap_fallback", "itshfbc", "go build", "telnet localhost 8300"} {
				if strings.Contains(string(data), bad) {
					t.Errorf("unexpected %q", bad)
				}
			}
		})
	}
}

func TestUnsupportedTargetCannotWriteReadme(t *testing.T) {
	out := filepath.Join(t.TempDir(), "README.md")
	for _, target := range []string{"", "windows", "windows-386", "linux-x64", "linux-arm64-debug", "darwin-arm64"} {
		if err := run("template", "config", out, target); err == nil || !strings.Contains(err.Error(), "unsupported release target") {
			t.Fatalf("target %q: %v", target, err)
		}
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("expected no output, stat returned %v", err)
	}
}
