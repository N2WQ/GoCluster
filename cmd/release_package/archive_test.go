package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
)

func writeFile(t *testing.T, name string, contents []byte) string {
	t.Helper()
	if err := os.WriteFile(name, contents, 0600); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(contents))
}

func sample(t *testing.T, system string) (options, *os.Root, []item) {
	t.Helper()
	dir := t.TempDir()
	ext := ".tar.gz"
	if system == "windows" {
		ext = ".zip"
	}
	o := options{root: "ready_to_run", out: filepath.Join(dir, "a"+ext), stage: filepath.Join(dir, "stage"), inventory: filepath.Join(dir, "expected.json"), target: system + "-arm64", commit: strings.Repeat("b", 40)}
	if err := os.MkdirAll(filepath.Join(o.stage, "data"), 0700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(o.stage)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	o.binaryHash = writeFile(t, filepath.Join(o.stage, o.executable()), []byte("test"))
	info := fmt.Sprintf("[{\"file\":%q,\"sha256\":%q}]", o.executable(), o.binaryHash)
	manifest := writeFile(t, filepath.Join(o.stage, "binaries.json"), []byte(info))
	digest := writeFile(t, filepath.Join(o.stage, "data", "sample.txt"), []byte("data"))
	files := []item{{Path: "data/sample.txt", Kind: "file", Sha256: digest}, {Path: o.executable(), Kind: "file", Sha256: o.binaryHash}, {Path: "binaries.json", Kind: "file", Sha256: manifest}, {Path: "data", Kind: "directory"}}
	inventory(t, o, files)
	return o, root, files
}

func inventory(t *testing.T, o options, files []item) {
	t.Helper()
	data, err := json.Marshal(files)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, o.inventory, data)
}

func TestChangedZipLocalName(t *testing.T) {
	o, root, _ := sample(t, "windows")
	files, err := o.contents(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.archive(root, files); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(o.out)
	if err != nil {
		t.Fatal(err)
	}
	expected := sha256.Sum256(data)
	// The first name is in the local header. Leave the central directory intact.
	data[bytes.Index(data, []byte(o.root+"/"))] = 'x'
	writeFile(t, o.out, data)
	f, err := os.Open(o.out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := checkArchiveDigest(f, expected[:]); err == nil {
		t.Fatal("changed ZIP local name passed readback")
	}
}

func TestPrivateArchive(t *testing.T) {
	for _, system := range []string{"windows", "linux"} {
		t.Run(system, func(t *testing.T) {
			o, root, _ := sample(t, system)
			files, err := o.contents(root)
			if err != nil {
				t.Fatal(err)
			}
			if err = o.archive(root, files); err != nil {
				t.Fatal(err)
			}
			if err = o.archive(root, files); !errors.Is(err, os.ErrExist) {
				t.Fatalf("overwrote output: %v", err)
			}
			// Substitution after inventory must fail even at the same size.
			writeFile(t, filepath.Join(o.stage, o.executable()), []byte("swap"))
			o.out = filepath.Join(filepath.Dir(o.out), "new"+filepath.Base(o.out))
			if err = o.archive(root, files); err == nil || !strings.Contains(err.Error(), "SHA-256") {
				t.Fatalf("replacement: %v", err)
			}
			if _, err = os.Stat(o.out); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("failed archive left behind")
			}
		})
	}
}

func TestReadbackRejectsMalformedMembers(t *testing.T) {
	for _, system := range []string{"windows", "linux"} {
		o, root, _ := sample(t, system)
		files, err := o.contents(root)
		if err != nil {
			t.Fatal(err)
		}
		expected := o.members(files)
		index := slices.IndexFunc(expected, func(m member) bool { return m.source == o.executable() })
		for _, fault := range []string{"duplicate", "traversal", "mode", "digest", "missing", "extra", "truncated"} {
			t.Run(system+"/"+fault, func(t *testing.T) {
				entries := slices.Clone(expected)
				compare := slices.Clone(expected)
				switch fault {
				case "duplicate":
					entries[index].name = entries[1].name
				case "traversal":
					entries[index].name = "../bad"
				case "mode":
					entries[index].mode ^= 0111
				case "digest":
					compare[index].digest = strings.Repeat("1", 64)
				case "missing":
					entries = entries[:len(entries)-1]
				case "extra":
					entries = append(entries, entries[index])
				}
				var archive bytes.Buffer
				if err := writeArchive(root, &archive, entries, o.windows()); err != nil {
					t.Fatal(err)
				}
				if fault == "truncated" {
					archive.Truncate(archive.Len() - 1)
				}
				raw := bytes.NewReader(archive.Bytes())
				var readErr error
				if o.windows() {
					var zr *zip.Reader
					zr, readErr = zip.NewReader(raw, raw.Size())
					if readErr == nil {
						readErr = verifyZip(zr, compare)
					}
				} else {
					readErr = verifyTar(raw, compare)
				}
				if readErr == nil {
					t.Fatal("malformed archive accepted")
				}
			})
		}
	}
}

func TestInventory(t *testing.T) {
	o, root, files := sample(t, "windows")
	if err := o.validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := o.contents(root); err != nil {
		t.Fatal(err)
	}
	if err := o.checkBinary(root); err == nil || strings.Contains(err.Error(), "binaries.json") {
		t.Fatalf("expected PE rejection: %v", err)
	}
	for _, name := range []string{"../x", "/absolute", "data\\x", "CON.txt", "COM¹", "dir./x", "dir /x", "x:x", ".Git/HEAD", ".gocluster-release-owner.json", "data//x", "a/*"} {
		if safeName(name) {
			t.Errorf("unsafe name accepted: %q", name)
		}
	}
	if !safeName("stage [custom]") {
		t.Error("safe custom root refused")
	}
	for reason, changed := range map[string][]item{
		"mismatched": append(slices.Clone(files[:3]), item{Path: "data", Kind: "file", Sha256: o.binaryHash}),
		"unexpected": files[1:],
		"missing":    append(slices.Clone(files), item{Path: "required"}),
		"duplicate":  append(slices.Clone(files), item{Path: "DATA/SAMPLE.TXT"}),
	} {
		inventory(t, o, changed)
		if _, err := o.contents(root); err == nil || !strings.Contains(err.Error(), reason) {
			t.Errorf("%s: %v", reason, err)
		}
	}
	files[1].Sha256 = writeFile(t, filepath.Join(o.stage, o.executable()), []byte("evil"))
	files[2].Sha256 = writeFile(t, filepath.Join(o.stage, "binaries.json"), fmt.Appendf(nil, "[{\"file\":%q,\"sha256\":%q}]", o.executable(), files[1].Sha256))
	inventory(t, o, files)
	if _, err := o.contents(root); err == nil || !strings.Contains(err.Error(), "executable") {
		t.Fatalf("substituted executable and matching manifest: %v", err)
	}
	if err := o.checkBinary(root); err == nil || !strings.Contains(err.Error(), "binaries.json") {
		t.Fatalf("manifest mismatch: %v", err)
	}
}

func TestMetadata(t *testing.T) {
	o := options{target: "linux-arm64", commit: strings.Repeat("a", 40)}
	build := buildinfo.BuildInfo{Path: "dxcluster", GoVersion: runtime.Version()}
	for key, value := range map[string]string{"GOARCH": "arm64", "GOOS": "linux", "CGO_ENABLED": "0", "-trimpath": "true", "-buildmode": "exe", "vcs": "git", "vcs.modified": "false", "vcs.revision": o.commit} {
		build.Settings = append(build.Settings, debug.BuildSetting{Key: key, Value: value})
	}
	if err := o.checkMetadata(&build); err != nil {
		t.Fatal(err)
	}
	for i, setting := range build.Settings {
		build.Settings[i].Value = "wrong"
		if err := o.checkMetadata(&build); err == nil {
			t.Errorf("ignored %q", setting.Key)
		}
		build.Settings[i] = setting
	}
	build.Settings = build.Settings[1:]
	if err := o.checkMetadata(&build); err == nil {
		t.Error("accepted missing setting")
	}
}
