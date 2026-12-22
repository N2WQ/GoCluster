package telnet

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"dxcluster/cty"
	"dxcluster/filter"
	"dxcluster/spot"
)

func TestLoginSSIDGrammar(t *testing.T) {
	for _, tc := range []struct {
		call string
		want bool
	}{
		{"G0CLTR", true}, {"G0CLTR-0", true}, {"G0CLTR-9", true},
		{"G0CLTR-10", true}, {"G0CLTR-99", true}, {"G0CLTR-00", true},
		{"G0CLTR-01", true}, {"VE3/G0CLTR-1", true}, {"G0CLTR/P-1", true},
		{"G0CLTR-100", false}, {"G0CLTR-001", false}, {"G0CLTR-A", false},
		{"G0CLTR-1A", false}, {"G0CLTR-", false}, {"G0CLTR--1", false},
		{"G0CLTR-1-2", false}, {"G0CLTR-1/VE", false}, {"G0CLTR-١", false},
		{"G0CLTR-#", false}, {"FT8", false},
	} {
		t.Run(tc.call, func(t *testing.T) {
			if got := isValidLoginCallsign(tc.call); got != tc.want {
				t.Fatalf("isValidLoginCallsign(%q) = %t, want %t", tc.call, got, tc.want)
			}
		})
	}
}

func TestInvalidSSIDStopsBeforeReferenceLookups(t *testing.T) {
	lookups := 0
	s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
		opts.CTYLookup = func() *cty.CTYDatabase { lookups++; return nil }
		opts.USLicenseCheck = func(string) bool { t.Error("unexpected US license lookup"); return true }
		opts.CanadianLicenseCheck = func(string) bool { t.Error("unexpected Canadian license lookup"); return true }
	})
	for _, call := range []string{"G0CLTR-100", "G0CLTR-A", "G0CLTR-1-2", "G0CLTR-1/VE"} {
		got := s.validateLoginCallsign(call)
		if got.valid || got.failOpen || got.reason != loginValidationReasonSyntaxInvalid {
			t.Fatalf("invalid SSID %q: %+v", call, got)
		}
	}
	if lookups != 0 {
		t.Fatalf("invalid SSIDs invoked CTY lookup %d times", lookups)
	}
	if got := s.validateLoginCallsign("G0CLTR-01"); !got.valid || !got.failOpen || lookups != 1 {
		t.Fatalf("valid SSID did not reach ordinary fail-open path: %+v, lookups=%d", got, lookups)
	}
}

func TestSSIDLoginRetryAndProfileIdentity(t *testing.T) {
	s := newHandshakeTranscriptServer(t)
	for _, tc := range []struct{ call, grid string }{
		{"G0CLTR-100", "FN42"}, {"G0CLTR-01", "FN31"}, {"G0CLTR-1", "EM12"},
	} {
		if err := filter.SaveUserRecord(tc.call, &filter.UserRecord{Filter: *filter.NewFilter(), Grid: tc.grid}); err != nil {
			t.Fatalf("save %s: %v", tc.call, err)
		}
	}
	legacyPath := filepath.Join(filter.UserDataDir, "G0CLTR-100.yaml")
	before, err := os.ReadFile(legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	filesBefore, err := os.ReadDir(filter.UserDataDir)
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn, done := startHandshakeTranscriptSession(t, s)
	defer serverConn.Close()
	defer closeHandshakeTranscriptSession(t, clientConn, done)
	readUntilContains(t, clientConn, "login: ", 2*time.Second)
	if _, err := io.WriteString(clientConn, "G0CLTR-100\r\n"); err != nil {
		t.Fatal(err)
	}
	reply := readUntilContains(t, clientConn, "login: ", 2*time.Second)
	if !strings.Contains(reply, "Invalid call. Please try again.") {
		t.Fatalf("missing invalid response: %q", reply)
	}
	if calls := s.ListClientCallsigns(); len(calls) != 0 {
		t.Fatalf("invalid login registered %v", calls)
	}
	after, err := os.ReadFile(legacyPath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("rejected profile changed: %v", err)
	}
	filesAfter, err := os.ReadDir(filter.UserDataDir)
	if err != nil || len(filesAfter) != len(filesBefore) {
		t.Fatalf("rejected login changed profile entries: %v", err)
	}
	for i := range filesBefore {
		if filesBefore[i].Name() != filesAfter[i].Name() {
			t.Fatalf("rejected login changed profile entries: %q != %q", filesBefore[i].Name(), filesAfter[i].Name())
		}
	}
	if _, err := io.WriteString(clientConn, "g0cltr-01/P\r\n"); err != nil {
		t.Fatal(err)
	}
	reply = readUntilContains(t, clientConn, "UTC>", 2*time.Second)
	if !strings.Contains(reply, "Hello G0CLTR-01,") || !strings.Contains(reply, "Grid: FN31") {
		t.Fatalf("wrong normalized identity or profile: %q", reply)
	}
	closeHandshakeTranscriptSession(t, clientConn, done)
	serverConn2, clientConn2, done2 := startHandshakeTranscriptSession(t, s)
	defer serverConn2.Close()
	defer closeHandshakeTranscriptSession(t, clientConn2, done2)
	readUntilContains(t, clientConn2, "login: ", 2*time.Second)
	if _, err := io.WriteString(clientConn2, "G0CLTR-1\r\n"); err != nil {
		t.Fatal(err)
	}
	reply = readUntilContains(t, clientConn2, "UTC>", 2*time.Second)
	if !strings.Contains(reply, "Hello G0CLTR-1,") || !strings.Contains(reply, "Grid: EM12") {
		t.Fatalf("wrong unpadded identity or profile: %q", reply)
	}
}

func FuzzLoginSSID(f *testing.F) {
	for _, seed := range []string{"0", "01", "99", "100", "001", "A", "1A", "1-2", "1/VE", "1/P", "", "١"} {
		f.Add(seed)
	}
	oracle := regexp.MustCompile(`^G0CLTR(?:-[0-9]{1,2})?$`)
	f.Fuzz(func(t *testing.T, suffix string) {
		if len(suffix) > 32 {
			t.Skip()
		}
		call := spot.NormalizeCallsign("G0CLTR-" + suffix)
		want := oracle.MatchString(call)
		if got := isValidLoginCallsign(call); got != want {
			t.Fatalf("normalized %q: got %t, want %t", call, got, want)
		}
	})
}
