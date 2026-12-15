package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/template"

	"dxcluster/config"
)

const defaultTarget = "windows-amd64"

type templateData struct {
	Windows      bool
	Architecture string
	TelnetPort   int
}

func main() {
	templatePath := flag.String("template", "", "path to release README template")
	configDir := flag.String("config-dir", "", "path to staged config directory")
	outputPath := flag.String("out", "", "path for rendered README")
	target := flag.String("target", defaultTarget, "package target (windows-amd64, windows-arm64, linux-amd64, linux-arm64)")
	flag.Parse()

	if err := run(*templatePath, *configDir, *outputPath, *target); err != nil {
		fmt.Fprintf(os.Stderr, "release_readme: %v\n", err)
		os.Exit(1)
	}
}

func run(templatePath, configDir, outputPath, target string) error {
	if strings.TrimSpace(templatePath) == "" {
		return fmt.Errorf("-template is required")
	}
	if strings.TrimSpace(configDir) == "" {
		return fmt.Errorf("-config-dir is required")
	}
	if strings.TrimSpace(outputPath) == "" {
		return fmt.Errorf("-out is required")
	}
	// The host running this helper may be preparing a different platform.
	system, arch, _ := strings.Cut(target, "-")
	if (system != "windows" && system != "linux") || (arch != "amd64" && arch != "arm64") {
		return fmt.Errorf("unsupported release target %q", target)
	}

	cfg, err := config.Load(configDir)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.Telnet.Port <= 0 {
		return fmt.Errorf("invalid telnet.port %d", cfg.Telnet.Port)
	}

	tmpl, err := template.New(filepath.Base(templatePath)).Option("missingkey=error").ParseFiles(templatePath)
	if err != nil {
		return fmt.Errorf("parse template: %w", err)
	}

	var rendered bytes.Buffer
	data := templateData{Windows: system == "windows", Architecture: arch, TelnetPort: cfg.Telnet.Port}
	if err := tmpl.Execute(&rendered, data); err != nil {
		return fmt.Errorf("render template: %w", err)
	}
	if strings.Contains(rendered.String(), "{{") || strings.Contains(rendered.String(), "}}") {
		return fmt.Errorf("rendered README contains an unresolved template marker")
	}

	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		return fmt.Errorf("create output dir: %w", err)
	}
	if err := os.WriteFile(outputPath, rendered.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	return nil
}
