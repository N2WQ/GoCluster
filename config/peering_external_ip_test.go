package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPeeringExternalIP(t *testing.T) {
	dir := testConfigDir(t)
	path := filepath.Join(dir, "peering.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(raw), "\n")
	idx := -1
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "advertise_external_ip:") {
			idx = i
		}
	}
	if idx < 0 || !strings.HasPrefix(strings.TrimSpace(lines[idx]), "advertise_external_ip: true") {
		t.Fatal("missing shipped opt-out")
	}
	var fingerprint string
	for _, v := range []string{"", "true", "false", "null", "0", "yes", "\"true\"", "[]"} {
		lines[idx] = ""
		if v != "" {
			lines[idx] = "  advertise_external_ip: " + v
		}
		if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(dir)
		switch v {
		case "", "true", "false":
			if err != nil {
				t.Fatalf("%q: %v", v, err)
			}
			if cfg.Peering.AdvertiseExternalIP != (v != "false") {
				t.Fatalf("%q decoded incorrectly", v)
			}
			data, err := json.Marshal(cfg.Peering)
			if err != nil {
				t.Fatal(err)
			}
			if fingerprint != "" && string(data) != fingerprint {
				t.Fatal("live discovery changed replay input")
			}
			fingerprint = string(data)
		default:
			if err == nil || !strings.Contains(err.Error(), "peering.advertise_external_ip") {
				t.Fatalf("%q: %v", v, err)
			}
		}
	}
}

func TestDiscoverPublicIPv4(t *testing.T) {
	dir := testConfigDir(t)
	app := filepath.Join(dir, "app.yaml")
	peers := filepath.Join(dir, "peering.yaml")
	read := func(path string) string {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	appText, peerText := read(app), read(peers)
	var fingerprint string
	for _, adv := range []string{"", "true", "false"} {
		line := ""
		if adv != "" {
			line = "advertise_external_ip: " + adv
		}
		if err := os.WriteFile(peers, []byte(strings.Replace(peerText, "advertise_external_ip: true", line, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		for _, val := range []string{"", "true", "false", "null", "0", "yes", `"true"`, "[]"} {
			data := strings.ReplaceAll(appText, "\r\n", "\n")
			if val != "" {
				data = strings.Replace(data, "server:\n", "server:\n  discover_public_ipv4: "+val+"\n", 1)
			}
			if err := os.WriteFile(app, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(dir)
			switch val {
			case "", "true", "false":
				want := val == "true" || val == "" && adv != "false"
				if err != nil || cfg.Server.DiscoverPublicIPv4 != want || cfg.Peering.AdvertiseExternalIP != (adv != "false") {
					t.Fatalf("discovery=%q advertise=%q want discovery=%t, err=%v", val, adv, want, err)
				}
				data, err := json.Marshal(cfg.Server)
				if err != nil {
					t.Fatal(err)
				}
				if fingerprint != "" && fingerprint != string(data) {
					t.Fatal("discovery changed server replay input")
				}
				fingerprint = string(data)
			default:
				if err == nil || !strings.Contains(err.Error(), "server.discover_public_ipv4") {
					t.Fatalf("%q: %v", val, err)
				}
			}
		}
	}
}
