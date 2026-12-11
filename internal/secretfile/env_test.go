package secretfile

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unsafe"
)

func TestReadAssignmentSelectsNamedCredential(t *testing.T) {
	const key = "CLUBLOG_TOKEN"
	const token = "cl_expected"
	path := filepath.Join(t.TempDir(), ".env")
	data := "\ufeff# private credentials\r\n\r\n" +
		"CLUBLOG_TOKEN_EXTRA=cl_decoy\r\n" +
		"export IPINFO_DOWNLOAD_TOKEN=unrelated-malformed\r\n" +
		"  CLUBLOG_TOKEN = cl_expected \r\n" +
		"OPENAI_API_KEY=sk-companion\r\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(key, "cl_ambient")
	t.Setenv("OPENAI_API_KEY", "ambient-companion")
	got, err := ReadAssignment(path, key, func(s string) bool { return strings.HasPrefix(s, "cl_") })
	if err != nil || got != token {
		t.Fatalf("expected the named file credential, err=%v", err)
	}
	if os.Getenv(key) != "cl_ambient" || os.Getenv("OPENAI_API_KEY") != "ambient-companion" {
		t.Fatal("credential reading modified the process environment")
	}
}

func TestFindAssignmentDetachesCredentialFromFileBuffer(t *testing.T) {
	const key = "CLUBLOG_TOKEN"
	const token = "cl_selected_fixture"
	data := strings.Join([]string{
		"OPENAI_API_KEY=sk-other-fixture",
		key + "=" + token,
		"IPINFO_DOWNLOAD_TOKEN=ipinfo-other-fixture",
	}, "\n")
	got, err := findAssignment(data, key, func(value string) bool { return value == token })
	if err != nil || got != token {
		t.Fatal("expected the selected credential")
	}
	start := strings.Index(data, token)
	if unsafe.StringData(got) == unsafe.StringData(data[start:]) {
		t.Fatal("selected credential retains the file buffer")
	}
}

func TestReadAssignmentRejectsMalformedSelectedKey(t *testing.T) {
	const key = "CLUBLOG_TOKEN"
	const token = "cl_selected"
	const good = key + "=" + token + "\n"
	valid := func(value string) bool { return value == token }
	for _, line := range []string{
		key,
		"export " + key,
		"export " + key + "=cl_exported",
		key + ":cl_malformed",
		"export " + key + ": cl_malformed",
		key + "+=cl_malformed",
		key + "=",
		key + "=\"cl_quoted\"",
		key + "=cl_duplicate",
		key + " bad=value",
	} {
		for _, input := range []string{good + line, line + "\n" + good} {
			if result, err := findAssignment(input, key, valid); err == nil || result != "" || strings.Contains(err.Error(), token) {
				t.Fatalf("malformed or duplicate occurrence was accepted or leaked, err=%v", err)
			}
		}
	}
}

func TestReadAssignmentRequiresBoundedRegularFile(t *testing.T) {
	const key = "CLUBLOG_TOKEN"
	const token = "cl_expected"
	const header = key + "=" + token + "\n#"
	path := filepath.Join(t.TempDir(), ".env")
	valid := func(s string) bool { return s == token }
	if _, err := ReadAssignment(path, key, valid); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	if _, err := ReadAssignment(filepath.Dir(path), key, valid); err == nil {
		t.Fatal("directory accepted as a credential file")
	}
	for _, size := range []int{4096, 4097} {
		input := header + strings.Repeat("x", size-len(header))
		if err := os.WriteFile(path, []byte(input), 0o600); err != nil {
			t.Fatal(err)
		}
		value, err := ReadAssignment(path, key, valid)
		if size == 4096 && (err != nil || value != token) {
			t.Fatalf("valid maximum-sized file rejected: %v", err)
		}
		if size == 4097 && (err == nil || value != "") {
			t.Fatal("oversized file accepted")
		}
	}
}

func FuzzNamedAssignmentIsolation(f *testing.F) {
	f.Add("sk-fixture")
	f.Add("KEY=other")
	f.Add(" leading whitespace ")
	f.Add("ignored\r\nKEY=wrong")
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > 4096 || strings.ContainsRune(line, '\n') {
			return
		}
		const key = "CLUBLOG_TOKEN"
		const token = "cl_expected"
		const good = key + "=" + token + "\n"
		valid := func(s string) bool { return s == token }
		if value, err := findAssignment(good+"OTHER_TOKEN="+line, key, valid); err != nil || value != token {
			t.Fatal("companion assignment affected selection")
		}
		for _, delimiter := range []string{"=", ":"} {
			if value, err := findAssignment(good+key+delimiter+line, key, valid); err == nil || value != "" {
				t.Fatal("duplicate or malformed target assignment accepted")
			}
		}
	})
}
