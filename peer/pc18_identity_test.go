package peer

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"dxcluster/config"
)

func TestPC18HonestBuildIdentityAndReferenceRegexes(t *testing.T) {
	for _, version := range []string{"261003", "dev", "v1.2.3", "2026.10.01-g91abc-dirty", "release DXSpider Version: 1.55", "CCCluster pc9x 91"} {
		banner, err := BuildPC18Banner("dev", version, "91abc", "2026-10-01T00:00:00Z", "go1.25.0")
		if err != nil {
			t.Fatal(err)
		}
		wire, err := FormatPC18(banner, "5457", true)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(wire, "PC18^GoCluster Version: ") || !strings.HasSuffix(wire, " pc9x^5457^") {
			t.Fatalf("untruthful product/numeric identity: %s", wire)
		}
		// These are the actual matching rules in pinned handle_18, rather
		// than a parser copied from our banner implementation.
		for _, pattern := range []string{`(?i)(DXSpider|CC\s*Cluster)\s+Version: (\d+(?:\.\d+)?)`, `(?i)CC\s*Cluster`, `\b91`} {
			if regexp.MustCompile(pattern).MatchString(banner) {
				t.Fatalf("false reference claim %q: %s", pattern, banner)
			}
		}
		legacy, err := FormatPC18(banner, "5457", false)
		if err != nil {
			t.Fatal(err)
		}
		if regexp.MustCompile(`(?i)\bpc9x`).MatchString(legacy) {
			t.Fatalf("metadata enables pc9x: %s", legacy)
		}
	}
}

func TestPC18DateOnlyVersionPreservesMetadataAndCompatibility(t *testing.T) {
	for _, releaseTag := range []string{"", "261003r2"} {
		banner, err := BuildPC18Banner("261003", releaseTag, "abcdef123456", "2026-10-03T12:34:56Z", "go1.26.4")
		if err != nil {
			t.Fatal(err)
		}
		for _, pc9x := range []bool{false, true} {
			wire, err := FormatPC18(banner, "5457", pc9x)
			if err != nil {
				t.Fatal(err)
			}
			want := "PC18^GoCluster Version: 261003 Build: 031234"
			if releaseTag != "" {
				want += " Release tag: 261003r2"
			}
			want += " Commit: abcdef123456 Built: 2026-10-03T12:34:56Z Go: go1.26.4"
			if pc9x {
				want += " pc9x"
			}
			want += "^5457^"
			if wire != want {
				t.Fatalf("PC18 identity = %q, want %q", wire, want)
			}
		}
	}
}

func TestPC18MetadataEscapesAreReversibleAndBounded(t *testing.T) {
	for _, value := range []string{"abc^~\r\n", "éİſ", "\\x91", "CC Cluster Version: 5 pc9x", "91abcdef", "x-91abcd"} {
		encoded := encodePC18Metadata(value)
		decoded, err := strconv.Unquote(`"` + strings.ReplaceAll(encoded, `"`, `\"`) + `"`)
		if err != nil || decoded != value {
			t.Fatalf("%q => %q => %q: %v", value, encoded, decoded, err)
		}
		banner, err := BuildPC18Banner("local", value, value, "2026-10-01T00:00:00Z", value)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := FormatPC18(banner, "5457", true)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(wire, "^") != 3 || strings.ContainsAny(wire, "\r\n~") {
			t.Fatalf("wire injection: %q", wire)
		}
	}
	if _, err := BuildPC18Banner("local", "", strings.Repeat("x", 1024), "2026-10-01T00:00:00Z", ""); err == nil {
		t.Fatal("oversized banner accepted")
	}
	if _, err := BuildPC18Banner("261003", strings.Repeat("x", 1024), "", "2026-10-01T00:00:00Z", ""); err == nil {
		t.Fatal("oversized release tag accepted")
	}
	if _, err := FormatPC18("GoCluster Version: v1^PC20", "5457", true); err == nil {
		t.Fatal("unsafe prebuilt banner accepted")
	}
	if _, err := FormatPC18("GoCluster Version: dev", "54.57", true); err == nil {
		t.Fatal("nonnumeric compatibility version accepted")
	}
}

func TestPeeringIdentityCalendarAndCommit(t *testing.T) {
	for _, tc := range []struct {
		stamp, commit, version, build, descriptor string
	}{
		{"1999-12-31T23:00:00-01:00", "", "5301", "010000", "GoCluster/000101-0000"},
		{"2028-03-01T00:05:00+01:00", "unknown", "8102", "292305", "GoCluster/280229-2305"},
		{"2026-10-01T12:34:00Z", "abcdef123456-dirty", "7910", "011234", "GoCluster/261001-1234"},
		{"2047-01-01T00:59:00+01:00", "abc1234", "9912", "312359", "GoCluster/461231-2359-gabc1234"},
	} {
		id, err := newPeeringIdentity("", tc.commit, tc.stamp, "")
		if err != nil || id.version != tc.version || id.build != tc.build || id.descriptor != tc.descriptor {
			t.Fatalf("%s: got %+v, %v", tc.stamp, id, err)
		}
	}
	for _, stamp := range []string{"", "2026-10-03", "2000-01-01T00:00:00+01:00", "2046-12-31T23:00:00-01:00"} {
		if _, err := newPeeringIdentity("", "", stamp, ""); err == nil {
			t.Fatalf("accepted unsupported date %q", stamp)
		}
	}
}

func TestPeeringIdentityPublications(t *testing.T) {
	m := newProtocolTestManager(t)
	if err := m.SetBuildIdentity("different-local-version", "", "abcdef1234567890", "2026-12-31T23:02:03-01:00", "go1.26"); err != nil {
		t.Fatal(err)
	}
	line, err := FormatPC18(m.identity.banner, m.identity.version, true)
	if err != nil || line != "PC18^GoCluster Version: 270101 Build: 010002 Commit: abcdef1234567890 Built: 2027-01-01T00:02:03Z Go: go1.26 pc9x^8001^" {
		t.Fatalf("PC18: %q, %v", line, err)
	}
	for _, action := range []string{"A", "C", "D", "K"} {
		var members []PC92Entry
		if action != "K" {
			members = []PC92Entry{{Call: "K1ABC", Flags: 1}}
		}
		wire, err := m.protocol.encodeRecord(action, "43200", members)
		want := "PC92^N0LOCAL^43200^" + action + "^5N0LOCAL:8001:010002^"
		if action == "K" {
			want += "0^0^^GoCluster/270101-0002-gabcdef123456^"
		} else {
			want += "1K1ABC^"
		}
		if err != nil || wire != want+"H99^" {
			t.Fatalf("PC92 %s: %q, %v", action, wire, err)
		}
	}
}

func TestPeeringIdentityStartupBoundary(t *testing.T) {
	m, err := NewManager(completeProtocolTestConfig(config.PeeringConfig{}, "N0LOCAL"), "N0LOCAL", nil, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Stop)
	if err := m.Start(t.Context()); err == nil || m.ctx != nil {
		t.Fatal("started owners without identity")
	}
	if _, err := m.StartLoopback(t.Context()); err == nil || m.listener != nil || m.ctx != nil {
		t.Fatal("started loopback without identity")
	}
	setTestPeerIdentity(t, m)
	before := m.identity
	if err := m.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := m.SetBuildIdentity("", "", "", "2027-02-03T00:00:00Z", ""); err == nil || m.identity != before {
		t.Fatal("live identity replacement allowed")
	}
}

func FuzzPC18MetadataIdentity(f *testing.F) {
	f.Add("v1.2.3", "91abcdef")
	f.Add("éİſ^~\r\n", "CCCluster pc9x 91")
	f.Fuzz(func(t *testing.T, version, commit string) {
		banner, err := BuildPC18Banner("local", version, commit, "2026-10-01T00:00:00Z", version)
		if err != nil {
			return
		}
		line, err := FormatPC18(banner, "5457", false)
		if err != nil {
			return
		} // complete-frame overhead can exceed its bound
		if strings.Count(line, "^") != 3 || strings.ContainsAny(line, "\r\n~") {
			t.Fatalf("wire boundary escaped: %q", line)
		}
		for _, pattern := range []string{`(?i)CC\s*Cluster`, `(?i)\bpc9x`, `\b91`} {
			if regexp.MustCompile(pattern).MatchString(banner) {
				t.Fatalf("false capability: %q", banner)
			}
		}
	})
}
