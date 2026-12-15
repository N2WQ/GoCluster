// Command release_package writes and reopens one private candidate archive.
// The invoking release script owns source selection, promotion and rollback.
// As in ADR-0242, the invocation must have exclusive use of staging and output.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type options struct {
	stage, out, root, inventory, target, commit, binaryHash string
	local                                                   bool
}

func main() {
	var o options
	flag.StringVar(&o.stage, "stage", "", "private input directory")
	flag.StringVar(&o.out, "out", "", "new private archive")
	flag.StringVar(&o.root, "root", "", "single top-level package directory")
	flag.StringVar(&o.inventory, "inventory", "", "private expected stage inventory")
	flag.StringVar(&o.target, "target", "", "windows-amd64, windows-arm64, linux-amd64 or linux-arm64")
	flag.StringVar(&o.commit, "commit", "", "full Git source commit")
	flag.StringVar(&o.binaryHash, "binary-sha256", "", "executable digest captured before staging")
	flag.BoolVar(&o.local, "local", false, "preserve Windows amd64 local builder CGO and preview semantics")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(o); err != nil {
		fmt.Fprintln(os.Stderr, "release_package:", err)
		os.Exit(1)
	}
}

func (o options) windows() bool { return strings.HasPrefix(o.target, "windows-") }

func (o options) executable() string {
	if o.windows() {
		return "gocluster.exe"
	}
	return "gocluster"
}

var (
	digestPattern = regexp.MustCompile("^[a-fA-F0-9]{64}$")
	commitPattern = regexp.MustCompile("^([a-f0-9]{40}|[a-f0-9]{64})$")
	devicePattern = regexp.MustCompile(`(?i)^(CON|PRN|NUL|AUX|CONIN\$|CONOUT\$|(?:COM|LPT)[1-9¹²³]) *(?:\.|$)`)
)

func safeName(name string) bool {
	if !fs.ValidPath(name) || name == "." || len(name) > 4096 ||
		strings.ContainsAny(name, "\\:*?\"<>|") || strings.IndexFunc(name, func(r rune) bool { return r < 32 }) >= 0 {
		return false
	}
	for component := range strings.SplitSeq(name, "/") {
		if strings.HasSuffix(component, " ") || strings.HasSuffix(component, ".") || devicePattern.MatchString(component) ||
			strings.EqualFold(component, ".gocluster-release-owner.json") || strings.EqualFold(component, ".git") {
			return false
		}
	}
	return true
}

func plainPath(name string) error {
	for {
		info, err := os.Lstat(name)
		if err != nil {
			return err
		}
		if reparsePoint(info) {
			return fmt.Errorf("link or reparse point at %q", name)
		}
		parent := filepath.Dir(name)
		if parent == name {
			return nil
		}
		name = parent
	}
}

func (o options) validate() error {
	switch o.target {
	case "windows-amd64", "linux-amd64", "windows-arm64", "linux-arm64":
	default:
		return errors.New("unknown target")
	}
	if o.local && o.target != "windows-amd64" {
		return errors.New("local mode requires windows-amd64")
	}
	if !safeName(o.root) || strings.Contains(o.root, "/") || !commitPattern.MatchString(o.commit) || !digestPattern.MatchString(o.binaryHash) {
		return errors.New("invalid archive root or build identity")
	}
	suffix := ".tar.gz"
	if o.windows() {
		suffix = ".zip"
	}
	if !strings.HasSuffix(o.out, suffix) {
		return fmt.Errorf("expected %s output", suffix)
	}
	for _, name := range []string{o.stage, o.out, o.inventory} {
		if !filepath.IsAbs(name) || filepath.Clean(name) != name {
			return fmt.Errorf("expected clean absolute path %q", name)
		}
	}
	if strings.HasPrefix(strings.ToUpper(o.out), strings.ToUpper(o.stage+string(filepath.Separator))) {
		return errors.New("archive cannot be inside stage")
	}
	return errors.Join(plainPath(o.stage), plainPath(o.inventory), plainPath(filepath.Dir(o.out)))
}

func run(o options) (err error) {
	if err = o.validate(); err != nil {
		return err
	}
	root, err := os.OpenRoot(o.stage)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	files, err := o.contents(root)
	if err != nil {
		return err
	}
	if err = o.checkBinary(root); err != nil {
		return err
	}
	return o.archive(root, files)
}

// Bounds apply to the complete set including documentation, directories and
// the executable. Content itself streams from disk without buffering the tree.
const (
	maxFiles = 4096
	maxBytes = 512 << 20
)

type item struct {
	Path, Kind, Sha256 string
	size               int64
}

func readJSON(file *os.File, limit int64, dst any) error {
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if int64(len(data)) > limit {
		return errors.New("oversized release metadata")
	}
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})))
	dec.DisallowUnknownFields()
	if err = dec.Decode(dst); err != nil {
		return err
	}
	if err = dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("trailing release metadata")
	}
	return nil
}

func (o options) contents(root *os.Root) ([]item, error) {
	file, err := os.Open(o.inventory) // #nosec G304 -- private inventory path checked by validate.
	if err != nil {
		return nil, err
	}
	var files []item
	if err = readJSON(file, 4<<20, &files); err != nil {
		return nil, err
	}
	if len(files) == 0 || len(files) > maxFiles {
		return nil, errors.New("invalid inventory count")
	}
	byName := make(map[string]*item, len(files))
	aliases := make(map[string]bool, len(files))
	for i := range files {
		entry := &files[i]
		key := strings.ToUpper(entry.Path)
		if !safeName(entry.Path) || aliases[key] {
			return nil, fmt.Errorf("unsafe or duplicate path %q", entry.Path)
		}
		aliases[key] = true
		byName[entry.Path] = entry
	}
	exe := byName[o.executable()]
	if exe == nil || !strings.EqualFold(exe.Sha256, o.binaryHash) || byName["binaries.json"] == nil ||
		aliases["GOCLUSTER"] && aliases["GOCLUSTER.EXE"] {
		return nil, errors.New("incorrect executable or missing manifest")
	}

	remaining := int64(maxBytes)
	err = fs.WalkDir(root.FS(), ".", func(path string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil || path == "." {
			return walkErr
		}
		entry, ok := byName[path]
		if !ok {
			return fmt.Errorf("unexpected stage path %q", path)
		}
		delete(byName, path)
		info, statErr := root.Lstat(filepath.FromSlash(path))
		if statErr != nil {
			return statErr
		}
		if !reparsePoint(info) {
			if info.IsDir() && entry.Kind == "directory" && entry.Sha256 == "" {
				return nil
			}
			if info.Mode().IsRegular() && entry.Kind == "file" && digestPattern.MatchString(entry.Sha256) && info.Size() <= remaining {
				entry.size = info.Size()
				remaining -= entry.size
				return nil
			}
		}
		return fmt.Errorf("unsafe, oversized or mismatched entry %q", path)
	})
	if err != nil {
		return nil, err
	}
	if len(byName) != 0 {
		return nil, errors.New("missing stage entry")
	}
	slices.SortFunc(files, func(a, b item) int { return strings.Compare(a.Path, b.Path) })
	return files, nil
}
