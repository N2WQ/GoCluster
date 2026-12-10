package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"dxcluster/filter"
)

func TestDowngradeStagesBothBanksAndSharedLibrary(t *testing.T) {
	source, destination := downgradeTestPaths(t)
	original, expected := writeDowngradeFixture(t, source)
	summary, err := stageDowngrade(source, destination)
	if err != nil {
		t.Fatal(err)
	}
	if want := (downgradeSummary{files: 4, affected: 3, rules: 6, openPassBanks: 2}); summary != want {
		t.Fatalf("got %+v want %+v", summary, want)
	}
	for path, before := range original {
		if after := readFixture(t, filepath.Join(source, path)); !bytes.Equal(after, before) {
			t.Fatalf("source bytes changed for %s", path)
		}
	}
	stagedUsers := filepath.Join(destination, "users")
	for _, name := range []string{"N2WQ.yaml", "N2WQ-2.yaml"} {
		prepared, err := filter.DecodeV7UserRecord(readFixture(t, filepath.Join(stagedUsers, name)))
		if err != nil {
			t.Fatal(err)
		}
		before, err := filter.DecodeV7UserRecord(original[name])
		if err != nil {
			t.Fatal(err)
		}
		before.Configuration.Filters.GO.Rules = expected
		before.Presets.GO.Baseline.GO.Rules = nil
		want, err := filter.EncodeV7UserRecord(before)
		if err != nil {
			t.Fatal(err)
		}
		got, err := filter.EncodeV7UserRecord(prepared)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("staged %s changed unrelated fields or rules: %v", name, err)
		}
	}
	library := filepath.Join("presets", hex.EncodeToString([]byte("N2WQ"))+".yaml")
	legacyBackup := library + ".pre-v7.bak"
	if got := readFixture(t, filepath.Join(stagedUsers, legacyBackup)); !bytes.Equal(got, original[legacyBackup]) {
		t.Fatal("existing upgrade backup changed")
	}
	saved, err := filter.DecodeV7PresetCollection(readFixture(t, filepath.Join(stagedUsers, library)))
	if err != nil {
		t.Fatal(err)
	}
	if saved.ResetGeneration != 7 || saved.Presets["NATIVE"].CC == nil || !slices.Equal(saved.Presets["RANKED"].GO.Rules, expected) {
		t.Fatalf("shared preset ownership, rules or reset marker lost: %+v", saved)
	}
	checkDowngradeManifest(t, destination, original, library)
}

func writeDowngradeFixture(t *testing.T, source string) (map[string][]byte, []filter.RuleDefinition) {
	t.Helper()
	fieldLiteral := filter.RuleDefinition{Slot: 12, Action: filter.RuleReject, Expr: `COMMENT="CLUBLOG"`}
	comparison := filter.RuleDefinition{Slot: 2, Action: filter.RulePass, Expr: `MODE=CW AND CLUBLOG<=10`}
	wildcard := filter.RuleDefinition{Slot: 15, Action: filter.RuleReject, Expr: `CLUBLOG=ALL`}
	untouchedPass := filter.RuleDefinition{Slot: 3, Action: filter.RulePass, Expr: `MODE=USB`}
	configuration, err := filter.DefaultV7Configuration(filter.SettingsConfiguration{Dialect: "go", Grid: "FN31PR", CWSpeed: true})
	if err != nil {
		t.Fatal(err)
	}
	configuration.Filters.GO.AllowSelf = filter.DefaultBoolFalse
	configuration.Filters.GO.Rules = []filter.RuleDefinition{comparison, untouchedPass, fieldLiteral}
	goPreset, err := filter.V7PresetFromConfiguration(configuration, "go")
	if err != nil {
		t.Fatal(err)
	}
	ccPreset, err := filter.V7PresetFromConfiguration(configuration, "cc")
	if err != nil {
		t.Fatal(err)
	}
	baseline := *goPreset
	baselineGO := *goPreset.GO
	baselineGO.Rules = []filter.RuleDefinition{comparison}
	baseline.GO = &baselineGO
	profiles := map[string][]byte{}
	for _, name := range []string{"N2WQ.yaml", "N2WQ-2.yaml"} {
		profile := &filter.V7UserRecord{
			ConfigurationVersion: 7, Configuration: configuration,
			Presets:      filter.V7PresetReferences{GO: &filter.V7PresetReference{Name: "RANKED", Baseline: &baseline}},
			RecentIPs:    []string{"192.0.2.1"},
			LastLoginUTC: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC),
			Notice:       filter.V7NoticeState{ProfileResetGeneration: 7, ProfileAcknowledgedGeneration: 7, LibraryAcknowledgedGeneration: 7},
		}
		if name == "N2WQ-2.yaml" {
			profile.Configuration.Settings.Dialect = "cc"
			profile.Configuration.Filters.GO.Rules = append(slices.Clone(configuration.Filters.GO.Rules), wildcard)
		}
		body, err := filter.EncodeV7UserRecord(profile)
		if err != nil {
			t.Fatal(err)
		}
		profiles[name] = append([]byte("# Source spelling and comments are recoverable.\n"), body...)
	}
	base := filepath.Join("presets", hex.EncodeToString([]byte("N2WQ"))+".yaml")
	profiles[base], err = filter.EncodeV7PresetCollection(&filter.V7PresetCollection{
		ConfigurationVersion: 7, ResetGeneration: 7, Presets: map[string]*filter.V7SavedPreset{"RANKED": goPreset, "NATIVE": ccPreset},
	})
	if err != nil {
		t.Fatal(err)
	}
	profiles[base+".pre-v7.bak"] = []byte("presets: {}\n")
	for path, body := range profiles {
		if err := os.WriteFile(filepath.Join(source, path), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return profiles, []filter.RuleDefinition{untouchedPass, fieldLiteral}
}

func checkDowngradeManifest(t *testing.T, destination string, original map[string][]byte, library string) {
	t.Helper()
	recovery := filepath.Join(destination, "recovery")
	decoder := json.NewDecoder(bytes.NewReader(readFixture(t, filepath.Join(recovery, "manifest.jsonl"))))
	var header map[string]int
	if err := decoder.Decode(&header); err != nil || !maps.Equal(header, map[string]int{"clublog_downgrade_manifest_version": 1}) {
		t.Fatalf("bad manifest header %v: %v", header, err)
	}
	want := map[string][]string{
		"N2WQ.yaml":   {"active_go_bank", "applied_go_baseline"},
		"N2WQ-2.yaml": {"inactive_go_bank", "applied_go_baseline"},
		library:       {"shared_go_preset"},
	}
	for {
		var entry recoveryFile
		if err := decoder.Decode(&entry); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		path := filepath.FromSlash(entry.File)
		var owners []string
		for _, change := range entry.SetAside {
			owners = append(owners, change.Owner)
			if (change.Owner == "applied_go_baseline") != change.PassRequirementRemoved {
				t.Fatalf("incorrect PASS effect: %+v", change)
			}
		}
		if !slices.Equal(owners, want[path]) || (entry.Identity != "N2WQ" && entry.Identity != "N2WQ-2") {
			t.Fatalf("incorrect manifest owner: %+v", entry)
		}
		before := original[path]
		if entry.OriginalSHA256 != fmt.Sprintf("%x", sha256.Sum256(before)) || !bytes.Equal(readFixture(t, filepath.Join(recovery, "originals", path)), before) {
			t.Fatalf("recovery does not contain exact original for %s", path)
		}
		delete(want, path)
	}
	if len(want) != 0 {
		t.Fatalf("missing manifest entries: %v", want)
	}
}

func TestDowngradeFailureLeavesSourceAndDestinationUntouched(t *testing.T) {
	for _, test := range []struct{ path, body string }{
		{"readme.txt", "unclassified artifact"},
		{"ZL1AA.yaml", "configuration_version: [7]"},
		{filepath.Join("presets", "unrecognized.yaml"), "presets: {}"},
	} {
		t.Run(test.path, func(t *testing.T) {
			source, destination := downgradeTestPaths(t)
			original, _ := writeDowngradeFixture(t, source)
			path := filepath.Join(source, test.path)
			if err := os.WriteFile(path, []byte(test.body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := stageDowngrade(source, destination); err == nil {
				t.Fatal("unsafe input staged successfully")
			}
			if _, err := os.Lstat(destination); !os.IsNotExist(err) {
				t.Fatalf("destination published on failure: %v", err)
			}
			if staging, err := filepath.Glob(filepath.Join(filepath.Dir(destination), ".clublog-stage-*")); err != nil || len(staging) != 0 {
				t.Fatalf("unexpected unpublished staging: %v, %v", staging, err)
			}
			for path, before := range original {
				if after := readFixture(t, filepath.Join(source, path)); !bytes.Equal(after, before) {
					t.Fatalf("source modified on failure: %s", path)
				}
			}
		})
	}
}

func TestDowngradeStageDoesNotReplaceDestination(t *testing.T) {
	source, destination := downgradeTestPaths(t)
	if _, err := stageDowngrade(source, filepath.Join(source, "output")); err == nil {
		t.Fatal("accepted nested destination")
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := stageDowngrade(source, destination); err == nil {
		t.Fatal("accepted existing destination")
	}
	// Exercise the publication primitive separately. An empty destination
	// might appear after path validation and cannot be replaced either.
	if err := publishStage(source, destination); err == nil {
		t.Fatal("publication replaced an existing empty destination")
	}
}

func downgradeTestPaths(t *testing.T) (source, destination string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	source = filepath.Join(root, "source")
	if err := os.MkdirAll(filepath.Join(source, "presets"), 0o700); err != nil {
		t.Fatal(err)
	}
	return source, filepath.Join(root, "target")
}

func readFixture(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
