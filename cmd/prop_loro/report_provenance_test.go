package main

import (
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// This tiny capture checks CLI/report provenance, not scientific validity.
func TestScorecardCLIProvenance(t *testing.T) {
	const childEnv = "GOCLUSTER_LORO_REPORT_TEST_ARGS"
	if raw := os.Getenv(childEnv); raw != "" {
		var args []string
		if err := json.Unmarshal([]byte(raw), &args); err != nil {
			t.Fatal(err)
		}
		os.Args = append([]string{os.Args[0]}, args...)
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
		main()
		return
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	var spots strings.Builder
	spots.WriteString(cwHeader + "\n")
	for i := 0; i < 15; i++ {
		ts := int64(1796119200 + i*60)
		fmt.Fprintf(&spots, "%d,%d,20m,CW,RBN,-10,-10,FN31,JO22,K1A-%d,%d,0,0,0\n", ts, ts, i%3+1, i%3+1)
	}
	writeGzipCSV(t, filepath.Join(dir, "spots-2026-12-01-10.csv.gz"), spots.String())
	weather := `{"ts_unix":1796119199,"gen":1,"sfi_now":110,"sfi_72h_mean":110,"vsw_3h":400}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "spaceweather-2026-12-01.jsonl"), []byte(weather), 0600); err != nil {
		t.Fatal(err)
	}
	weights, err := os.ReadFile(filepath.Join(root, "internal/propprior/assets/prior_weights.bin"))
	if err != nil {
		t.Fatal(err)
	}
	original := crc32.ChecksumIEEE(weights[:len(weights)-4])
	renamed := filepath.Join(dir, "renamed.bin")
	if err := os.WriteFile(renamed, weights, 0600); err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(weights[len(weights)-8:len(weights)-4], math.Float32bits(0.25))
	alternate := crc32.ChecksumIEEE(weights[:len(weights)-4])
	if alternate == original {
		t.Fatal("fixture did not change model checksum")
	}
	binary.LittleEndian.PutUint32(weights[len(weights)-4:], alternate)
	weightsPath := filepath.Join(dir, "alternate.bin")
	if err := os.WriteFile(weightsPath, weights, 0600); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		crc        uint32
		policy     string
	}{
		{"embedded", "", original, "embedded FR (0xa464c2c5), whole-path v4.4 (0x08ab5d77)"},
		{"renamed", renamed, original, "external FR (0xa464c2c5), whole-path v4.4 (0x08ab5d77)"},
		{"external", weightsPath, alternate, "external single model"},
	} {
		out := filepath.Join(dir, tc.name)
		args := []string{"-capture-dir", dir, "-config", "data/config", "-out-dir", out}
		if tc.path != "" {
			args = append(args, "-weights", tc.path)
		}
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestScorecardCLIProvenance$")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), childEnv+"="+string(raw))
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s CLI: %v\n%s", tc.name, err, output)
		}
		j, err := os.ReadFile(filepath.Join(out, "scorecard.json"))
		if err != nil {
			t.Fatal(err)
		}
		var sc loroScorecard
		if err := json.Unmarshal(j, &sc); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(sc.Manifest.PropPriorPolicy, tc.policy) {
			t.Fatalf("%s: policy %q", tc.name, sc.Manifest.PropPriorPolicy)
		}
		want := fmt.Sprintf("0x%08x", tc.crc)
		if sc.Manifest.PropPriorCRC32 != want || sc.Manifest.Invariants.Valid {
			t.Fatalf("%s: checksum=%q invariant=%t", tc.name, sc.Manifest.PropPriorCRC32, sc.Manifest.Invariants.Valid)
		}
		md, err := os.ReadFile(filepath.Join(out, "scorecard.md"))
		if err != nil {
			t.Fatal(err)
		}
		for _, text := range []string{tc.policy, "`" + want + "`", "Production Parity & `propprior`", "**`propprior`:**", "| `propprior` |", "not physical false-open rates"} {
			if !strings.Contains(string(md), text) {
				t.Fatalf("%s: missing %q", tc.name, text)
			}
		}
		if strings.Contains(string(md), "v5.1 propprior") {
			t.Fatal("stale model label")
		}
	}
}

func TestReportedCohortBoundaries(t *testing.T) {
	for _, tc := range []struct {
		lat, lon   float64
		north, mid bool
	}{
		{42, -92, true, false}, {56, -58, true, false}, {56.01, -70, false, false},
		{42, -92.01, false, false}, {34, -84, false, true}, {41.99, -70, false, true},
		{42, -80, true, false}, {34, -84.01, false, false},
	} {
		if n, m := inNorthNABox(tc.lat, tc.lon), inMidNABox(tc.lat, tc.lon); n != tc.north || m != tc.mid {
			t.Fatalf("(%g,%g): north=%t mid=%t", tc.lat, tc.lon, n, m)
		}
	}
	for _, tc := range []struct {
		lat, lon float64
		ok       bool
	}{{39, 18, true}, {55, 40, true}, {38.99, 18, false}, {55, 40.01, false}} {
		if got := inEasternEuropeBox(tc.lat, tc.lon); got != tc.ok {
			t.Fatalf("EEU (%g,%g): %t", tc.lat, tc.lon, got)
		}
	}
	sc := loroScorecard{GeomagCliff: map[string]headToHeadSummary{"north_na_eeu": {MatchedCount: 1}, "mid_na_eeu": {MatchedCount: 1}}}
	md := renderScorecardMarkdown(sc)
	for _, text := range []string{"42-56N, 92-58W", "34N to <42N, 84-70W", "39-55N, 18-40E"} {
		if !strings.Contains(md, text) {
			t.Fatalf("missing cohort limits %q", text)
		}
	}
}
