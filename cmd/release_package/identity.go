package main

import (
	"debug/buildinfo"
	"debug/elf"
	"debug/pe"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
)

func (o options) checkBinary(root *os.Root) (err error) {
	file, err := root.Open("binaries.json")
	if err != nil {
		return err
	}
	var binaries []struct{ File, Sha256 string }
	if err = readJSON(file, 4096, &binaries); err != nil {
		return err
	}
	if len(binaries) != 1 || binaries[0].File != o.executable() || !strings.EqualFold(binaries[0].Sha256, o.binaryHash) {
		return errors.New("binaries.json disagrees with captured executable")
	}
	exe, err := root.Open(o.executable())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, exe.Close()) }()
	if err = o.checkHeader(exe); err != nil {
		return err
	}
	info, err := buildinfo.Read(exe)
	if err != nil {
		return err
	}
	return o.checkMetadata(info)
}

// The host may emulate another architecture. Inspect the loader's actual
// machine field and program headers independently of the Go settings.
func (o options) checkHeader(reader io.ReaderAt) error {
	arm := strings.HasSuffix(o.target, "-arm64")
	if o.windows() {
		image, err := pe.NewFile(reader)
		if err != nil {
			return err
		}
		expected := uint16(pe.IMAGE_FILE_MACHINE_AMD64)
		if arm {
			expected = pe.IMAGE_FILE_MACHINE_ARM64
		}
		_, is64 := image.OptionalHeader.(*pe.OptionalHeader64)
		if !is64 || image.Machine != expected || image.Characteristics&pe.IMAGE_FILE_EXECUTABLE_IMAGE == 0 || image.Characteristics&pe.IMAGE_FILE_DLL != 0 {
			return fmt.Errorf("expected PE32+ executable for %s", o.target)
		}
		return nil
	}
	image, err := elf.NewFile(reader)
	if err != nil {
		return err
	}
	expected := elf.EM_X86_64
	if arm {
		expected = elf.EM_AARCH64
	}
	if image.Class != elf.ELFCLASS64 || image.Data != elf.ELFDATA2LSB || image.Machine != expected || image.Type != elf.ET_EXEC {
		return fmt.Errorf("expected ELF64 executable for %s", o.target)
	}
	loaded := false
	for _, segment := range image.Progs {
		switch segment.Type {
		case elf.PT_INTERP, elf.PT_DYNAMIC:
			return errors.New("dynamic Linux executable")
		case elf.PT_LOAD:
			loaded = true
		}
	}
	if !loaded {
		return errors.New("ELF contains no loadable segment")
	}
	return nil
}

// Trimpath builds omit linker arguments from the settings. This validates
// build provenance, not the release strings printed by native --version.
func (o options) checkMetadata(info *buildinfo.BuildInfo) error {
	system, arch, _ := strings.Cut(o.target, "-")
	if info.Path != "dxcluster" || info.GoVersion != runtime.Version() {
		return errors.New("unexpected main package or Go toolchain")
	}
	required := map[string]string{"GOOS": system, "GOARCH": arch, "-trimpath": "true", "-buildmode": "exe"}
	if !o.local {
		required["vcs"] = "git"
		required["vcs.revision"] = o.commit
		required["vcs.modified"] = "false"
		required["CGO_ENABLED"] = "0"
	}
	seen := make(map[string]bool, len(info.Settings))
	for _, setting := range info.Settings {
		if seen[setting.Key] {
			return fmt.Errorf("duplicate build setting %s", setting.Key)
		}
		seen[setting.Key] = true
		if value, ok := required[setting.Key]; ok && value != setting.Value {
			return fmt.Errorf("unexpected build setting %s", setting.Key)
		}
		delete(required, setting.Key)
	}
	if len(required) != 0 {
		return fmt.Errorf("missing build settings %v", required)
	}
	return nil
}
