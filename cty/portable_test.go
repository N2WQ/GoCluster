package cty

import (
	"strings"
	"testing"
)

func portableFixture(tb testing.TB) *CTYDatabase {
	tb.Helper()
	db, err := LoadCTYDatabase("testdata/portable.plist")
	if err != nil {
		tb.Fatal(err)
	}
	return db
}

func TestPortableExactPrecedence(t *testing.T) {
	db := portableFixture(t)
	for _, tc := range []struct{ call, country string }{
		{"W1AW/7OR", "United States"}, {" W1AW/7OR/B ", "United States"},
		{"W1ABC/7OR/B", "Canada"}, {"W1ABC/7OR", "England"},
		{"W1AW/7OX", "Yemen"}, {"W1AW/7OX/B", "Yemen"},
		{"W1AW/7ORA", "Yemen"}, {"7OR/W1AW", "Yemen"},
		{"W1AW/VE3", "Canada"}, {"VE3/W1AW", "Canada"},
		{"W1A/VE3", "Canada"}, {"VE3/W1A", "Canada"},
		{"FO/ABC", "Slash prefix"}, {"W1AW/B", "United States"},
		{"W1ABC/7OR/BB", "Yemen"}, {"W1ABC/7OR/B/B", "Canada"},
		{"QQ/XX", ""}, {"", ""},
	} {
		got, ok := db.LookupCallsignPortable(tc.call)
		if tc.country == "" {
			if ok || got != nil {
				t.Errorf("%q unexpected match %+v", tc.call, got)
			}
		} else if !ok || got == nil || got.Country != tc.country {
			t.Errorf("%q got %+v, want %s", tc.call, got, tc.country)
		}
	}
}

func TestPortableBeaconRecord(t *testing.T) {
	db := portableFixture(t)
	for call, key := range map[string]string{
		"W1ABC/7OR/B": "W1ABC/7OR/B",
		"W1AW/7OR/B":  "W1AW/7OR",
	} {
		want := db.Data[key]
		if got, ok := db.LookupCallsignPortable(call); !ok || got == nil || *got != want {
			t.Errorf("%s: got %+v, want complete %s record %+v", call, got, key, want)
		}
	}
}

// The shipped database changes with each publisher refresh. Check the complete
// loaded inventory as well as the fixed conflicts in TestPortableExactPrecedence.
func TestPortableExactInventory(t *testing.T) {
	db := loadShippedCTY(t)
	var checked, beacons, event int
	for _, key := range db.Keys {
		want := db.Data[key]
		if !want.ExactCallsign || !strings.Contains(key, "/") {
			continue
		}
		checked++
		if strings.HasSuffix(key, "/B") {
			beacons++
		}
		if strings.HasPrefix(key, "W1AW/") {
			event++
		}
		got, ok := db.LookupCallsignPortable(key)
		if !ok || got == nil || *got != want {
			t.Errorf("%s: got %+v, want %+v", key, got, want)
		}
	}
	t.Logf("checked %d exact slash calls including %d beacons and %d W1AW entries", checked, beacons, event)
	if checked == 0 {
		t.Fatal("no exact portable calls tested")
	}
}

func TestPortableExactOwnership(t *testing.T) {
	db := portableFixture(t)
	const call = "W1AW/7OR"
	want := db.Data[call]
	for range 2 {
		got, ok := db.LookupCallsignPortable(call)
		if !ok || got == nil || *got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
		got.Country = ""
	}
	if m := db.Metrics(); m.TotalLookups != 2 || m.Validated != 2 {
		t.Fatalf("expected one lookup per call, got %+v", m)
	}
}

// Deliberately give the shorter segment a different answer. Only matching
// whole-call exceptions may displace it, regardless of longer suffixes.
func FuzzPortableExact(f *testing.F) {
	db := portableFixture(f)
	for _, tail := range []string{"", "R", "X", "RX", "RA", "0"} {
		f.Add(tail, false)
		f.Add(tail, true)
	}
	f.Fuzz(func(t *testing.T, tail string, beacon bool) {
		if len(tail) > 2 || strings.IndexFunc(tail, func(r rune) bool {
			return !strings.ContainsRune("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", r)
		}) >= 0 {
			return
		}
		call, want := "W1ABC/7O"+tail, "Yemen"
		if beacon {
			call += "/B"
		}
		if tail == "R" {
			want = "England"
			if beacon {
				want = "Canada"
			}
		}
		if got, ok := db.LookupCallsignPortable(call); !ok || got == nil || got.Country != want {
			t.Fatalf("%q got %+v, want %s", call, got, want)
		}
	})
}

func BenchmarkPortableLookup(b *testing.B) {
	db := portableFixture(b)
	for _, tc := range []struct {
		call string
		hit  bool
	}{
		{"W1AW/7OR", true}, {"W1ABC/7OR/B", true}, {"W1AW/VE3", true}, {"QQ/XX", false},
	} {
		b.Run(tc.call, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, ok := db.LookupCallsignPortable(tc.call); ok != tc.hit {
					b.Fatal("unexpected lookup result")
				}
			}
		})
	}
}
