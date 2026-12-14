package peer

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const maxPC18BannerBytes = 1024

type peeringIdentity struct {
	banner, version, build, descriptor string
}

// BuildPC18Banner derives the wire date from the selected timestamp even if the
// local executable version was overridden. Metadata retains reversible escapes.
func BuildPC18Banner(_ string, releaseTag, commit, buildTime, goVersion string) (string, error) {
	id, err := newPeeringIdentity(releaseTag, commit, buildTime, goVersion)
	return id.banner, err
}

func newPeeringIdentity(releaseTag, commit, buildTime, goVersion string) (peeringIdentity, error) {
	if len(buildTime) > maxPC18BannerBytes {
		return peeringIdentity{}, errors.New("peering build timestamp exceeds 1024 bytes")
	}
	stamp, err := time.Parse(time.RFC3339, strings.TrimSpace(buildTime))
	if err != nil {
		return peeringIdentity{}, errors.New("peering requires an RFC3339 BuildTime or embedded vcs.time")
	}
	utc := stamp.UTC()
	// DXSpider accepts exactly four digits for A/C/D versions. January
	// 2047 would produce 10001 and invalidate the entire publication.
	if utc.Year() < 2000 || utc.Year() > 2046 {
		return peeringIdentity{}, errors.New("peering requires a UTC build year in 2000–2046")
	}
	id := peeringIdentity{
		version:    fmt.Sprint(5300 + (utc.Year()-2000)*100 + int(utc.Month())),
		build:      utc.Format("021504"),
		descriptor: "GoCluster/" + utc.Format("060102-1504"),
	}
	values := []string{releaseTag, commit, utc.Format(time.RFC3339Nano), goVersion}
	for i, value := range values {
		if len(value) > maxPC18BannerBytes {
			return peeringIdentity{}, errors.New("PC18 build identity exceeds 1024 bytes")
		}
		values[i] = encodePC18Metadata(value)
	}
	if commit != "" && strings.Trim(commit, "0123456789abcdefABCDEF") == "" {
		id.descriptor += "-g" + commit[:min(len(commit), 12)]
	}
	id.banner = "GoCluster Version: " + utc.Format("060102") + " Build: " + id.build
	if values[0] != "" {
		id.banner += " Release tag: " + values[0]
	}
	id.banner += fmt.Sprintf(" Commit: %s Built: %s Go: %s", values[1], values[2], values[3])
	if len(id.banner) > maxPC18BannerBytes {
		return peeringIdentity{}, errors.New("PC18 build identity exceeds 1024 bytes after safe encoding")
	}
	return id, nil
}

func encodePC18Metadata(value string) string {
	var out strings.Builder
	for i := 0; i < len(value); i++ {
		b := value[i]
		escape := b <= 32 || b >= 127 || b == '^' || b == '~' || b == '\\'
		// handle_18 searches for CCCluster anywhere, and pc9x or 91 after
		// any word boundary, even inside a hash or version.
		escape = escape || pc18PrefixFold(value[i:], "cccluster") || pc18PrefixFold(value[i:], "pc9x")
		if b == '9' && i+1 < len(value) && value[i+1] == '1' && (i == 0 || !pc18WordByte(value[i-1])) {
			escape = true
		}
		if escape {
			fmt.Fprintf(&out, "\\x%02x", b)
		} else {
			out.WriteByte(b)
		}
	}
	return out.String()
}

func pc18PrefixFold(value, prefix string) bool {
	return len(value) >= len(prefix) && strings.EqualFold(value[:len(prefix)], prefix)
}

func pc18WordByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_'
}

// FormatPC18 appends capability only when the negotiated local policy permits
// it. The second field remains numeric compatibility metadata; GoCluster's
// product version never enters DXSpider's numeric version decoder.
func FormatPC18(banner, numericVersion string, pc9x bool) (string, error) {
	if !strings.HasPrefix(banner, "GoCluster Version: ") || len(banner) > maxPC18BannerBytes {
		return "", errors.New("invalid PC18 build identity")
	}
	for i := range banner {
		if banner[i] < 32 || banner[i] > 126 || banner[i] == '^' || banner[i] == '~' {
			return "", errors.New("unsafe PC18 build identity")
		}
	}
	if numericVersion == "" || len(numericVersion) > 10 {
		return "", errors.New("invalid PC18 compatibility version")
	}
	for i := range numericVersion {
		if numericVersion[i] < '0' || numericVersion[i] > '9' {
			return "", errors.New("invalid PC18 compatibility version")
		}
	}
	if pc9x {
		banner += " pc9x"
	}
	line := "PC18^" + banner + "^" + numericVersion + "^"
	if len(line) > maxPC18BannerBytes {
		return "", errors.New("complete PC18 frame exceeds 1024 bytes")
	}
	return line, nil
}
