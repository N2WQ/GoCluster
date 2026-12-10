// File role: Build and publish a complete offline downgrade tree while the
// operator has stopped all writers. Recovery originals stay beside users/.
package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"dxcluster/filter"
	"dxcluster/spot"
)

type downgradeSummary struct {
	files, affected, rules, openPassBanks int
}

type recoveryFile struct {
	File           string                       `json:"file"`
	Identity       string                       `json:"identity"`
	OriginalSHA256 string                       `json:"original_sha256"`
	SetAside       []filter.ClubLogRuleSetAside `json:"set_aside"`
}

func stageDowngrade(source, destination string) (summary downgradeSummary, resultErr error) {
	source, destination, err := downgradePaths(source, destination)
	if err != nil {
		return summary, err
	}
	input, err := os.OpenRoot(source)
	if err != nil {
		return summary, fmt.Errorf("open source users: %w", err)
	}
	defer input.Close()
	parent := filepath.Dir(destination)
	parentRoot, err := os.OpenRoot(parent)
	if err != nil {
		return summary, fmt.Errorf("open destination parent: %w", err)
	}
	defer parentRoot.Close()
	leaving := ".clublog-stage-" + rand.Text()
	staging := filepath.Join(parent, leaving)
	if err := createPrivateStage(staging); err != nil {
		return summary, fmt.Errorf("create private staging directory: %w", err)
	}
	// Root-scoped removal can clean only the fresh unpublished staging tree.
	published := false
	defer func() {
		if !published {
			if err := parentRoot.RemoveAll(leaving); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("clean unpublished staging %q: %w", staging, err))
			}
		}
	}()
	output, err := parentRoot.OpenRoot(leaving)
	if err != nil {
		return summary, err
	}
	stageErr := writeDowngrade(input, output, &summary)
	if err := errors.Join(stageErr, output.Close()); err != nil {
		return summary, err
	}
	if err := publishStage(staging, destination); err != nil {
		return summary, fmt.Errorf("publish staging without replacing destination: %w", err)
	}
	published = true
	if err := syncStageDirectory(parentRoot, "."); err != nil {
		return summary, fmt.Errorf("complete staging is visible at %q but parent directory sync failed: %w", destination, err)
	}
	return summary, nil
}

func downgradePaths(source, destination string) (string, string, error) {
	if source == "" || destination == "" {
		return "", "", errors.New("source users directory and new destination are required")
	}
	source, err := filepath.Abs(source)
	if err != nil {
		return "", "", err
	}
	destination, err = filepath.Abs(destination)
	if err != nil {
		return "", "", err
	}
	if err := requirePlainDirectory(source); err != nil {
		return "", "", fmt.Errorf("source users: %w", err)
	}
	if err := requirePlainDirectory(filepath.Dir(destination)); err != nil {
		return "", "", fmt.Errorf("destination parent: %w", err)
	}
	// EvalSymlinks also expands Windows short-name aliases. Paths with links
	// were refused above before using either canonical directory.
	source, err = filepath.EvalSymlinks(source)
	if err != nil {
		return "", "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(destination))
	if err != nil {
		return "", "", err
	}
	destination = filepath.Join(parent, filepath.Base(destination))
	if pathsOverlap(source, destination) || pathsOverlap(destination, source) {
		return "", "", errors.New("source and destination must not overlap")
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return "", "", err
		}
		return "", "", errors.New("destination already exists")
	}
	return source, destination, nil
}

func pathsOverlap(parent, path string) bool {
	relative, err := filepath.Rel(parent, path)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator))
}

func requirePlainDirectory(path string) error {
	// Reject redirects in the named root as well as every ancestor.
	for {
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() || isStageLink(info) {
			return fmt.Errorf("%q is not a plain directory", path)
		}
		parent := filepath.Dir(path)
		if parent == path {
			return nil
		}
		path = parent
	}
}

func writeDowngrade(input, output *os.Root, summary *downgradeSummary) error {
	for _, folder := range []string{"users/presets", "recovery/originals/presets"} {
		if err := output.MkdirAll(filepath.FromSlash(folder), 0o700); err != nil {
			return err
		}
	}
	const manifestPath = "recovery/manifest.jsonl"
	manifest, err := output.OpenFile(filepath.FromSlash(manifestPath), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(manifest)
	if err := encoder.Encode(map[string]int{"clublog_downgrade_manifest_version": 1}); err != nil {
		return errors.Join(err, manifest.Close())
	}
	stageErr := stageUsers(input, output, ".", encoder, summary)
	if err := errors.Join(stageErr, manifest.Sync(), manifest.Close()); err != nil {
		return err
	}
	for _, folder := range []string{"users/presets", "users", "recovery/originals/presets", "recovery/originals", "recovery", "."} {
		if err := syncStageDirectory(output, filepath.FromSlash(folder)); err != nil {
			return err
		}
	}
	return nil
}

func stageUsers(input, output *os.Root, name string, manifest *json.Encoder, summary *downgradeSummary) error {
	dir, err := input.Open(name)
	if err != nil {
		return err
	}
	defer dir.Close()
	library := name == "presets"
	for {
		files, err := dir.ReadDir(64)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		for _, file := range files {
			if !library && file.Name() == "presets" && file.IsDir() {
				info, err := file.Info()
				if err != nil {
					return err
				}
				if isStageLink(info) {
					return errors.New("presets must be a plain directory")
				}
				if err := stageUsers(input, output, "presets", manifest, summary); err != nil {
					return err
				}
				continue
			}
			path := filepath.Join(name, file.Name())
			if err := stageUserFile(input, output, path, library, manifest, summary); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
}

func stageUserFile(input, output *os.Root, path string, library bool, manifest *json.Encoder, summary *downgradeSummary) error {
	identity, backup, err := rollbackFileIdentity(filepath.Base(path), library)
	if err != nil {
		return err
	}
	data, err := readStageInput(input, path, library)
	if err != nil {
		return err
	}
	if !backup {
		replacement, changes, err := filter.PrepareClubLogRollback(data, library)
		if err != nil {
			return err
		}
		if replacement != nil {
			original := filepath.Join("recovery", "originals", path)
			if err := writeStageFile(output, original, data); err != nil {
				return err
			}
			entry := recoveryFile{
				File: filepath.ToSlash(path), Identity: identity, OriginalSHA256: fmt.Sprintf("%x", sha256.Sum256(data)), SetAside: changes,
			}
			if err := manifest.Encode(entry); err != nil {
				return err
			}
			summary.affected++
			for _, change := range changes {
				summary.rules += len(change.Rules)
				if change.PassRequirementRemoved {
					summary.openPassBanks++
				}
			}
			data = replacement
		}
	}
	summary.files++
	return writeStageFile(output, filepath.Join("users", path), data)
}

func rollbackFileIdentity(file string, library bool) (string, bool, error) {
	stem := strings.TrimSuffix(strings.TrimSuffix(file, ".pre-v6.bak"), ".pre-v7.bak")
	owner, ok := strings.CutSuffix(stem, ".yaml")
	if !ok || (file != stem && file != stem+".pre-v6.bak" && file != stem+".pre-v7.bak") {
		return "", false, errors.New("unrecognized user-data entry")
	}
	if library {
		decoded, err := hex.DecodeString(owner)
		if err != nil || owner != hex.EncodeToString(decoded) || string(decoded) != spot.NormalizeOwnCallsign(string(decoded)) {
			return "", false, errors.New("invalid shared library filename")
		}
		owner = string(decoded)
	}
	if !spot.IsValidNormalizedCallsign(owner) {
		return "", false, errors.New("invalid callsign in filename")
	}
	return owner, file != stem, nil
}

func readStageInput(input *os.Root, path string, library bool) ([]byte, error) {
	checked, err := input.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !checked.Mode().IsRegular() || isStageLink(checked) {
		return nil, errors.New("expected a regular non-link file")
	}
	file, err := input.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(checked, opened) {
		return nil, errors.New("source file changed during staging")
	}
	return filter.ReadClubLogRollbackFile(file, library)
}

func writeStageFile(output *os.Root, path string, data []byte) error {
	file, err := output.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	return errors.Join(err, file.Sync(), file.Close())
}
