// Package secretfile reads named credentials from a bounded local assignment file.
package secretfile

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const maxFileBytes = 4 << 10

// ReadAssignment reads one unquoted credential without importing any values into
// the process environment. A bad assignment for another service cannot block
// the credential requested by this caller.
func ReadAssignment(path, key string, valid func(string) bool) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", os.ErrNotExist
		}
		return "", errors.New("could not inspect the file")
	}
	if !info.Mode().IsRegular() || info.Size() > maxFileBytes {
		return "", errors.New("expected a regular file no larger than 4 KiB")
	}
	file, err := os.Open(path) // #nosec G304 -- Operator-selected local credential file.
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", os.ErrNotExist
		}
		return "", errors.New("could not open the file")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxFileBytes+1))
	if err != nil || len(data) > maxFileBytes {
		return "", errors.New("could not read the file within the 4 KiB limit")
	}
	return findAssignment(string(data), key, valid)
}

func findAssignment(data, key string, valid func(string) bool) (string, error) {
	var token string
	for line := range strings.SplitSeq(strings.TrimPrefix(data, "\ufeff"), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, assigned := strings.Cut(line, "=")
		name = strings.TrimSpace(name)
		if name != key {
			if mentionsAssignment(name, key) {
				return "", assignmentError(key)
			}
			continue
		}
		value = strings.TrimSpace(value)
		if !assigned || token != "" || value == "" || !valid(value) {
			return "", assignmentError(key)
		}
		token = value
	}
	if token == "" {
		return "", fmt.Errorf("%s is missing", key)
	}
	// Keep only the selected value alive in the consumer's configuration.
	return strings.Clone(token), nil
}

// A name can identify the requested key even when its assignment syntax
// is invalid. A different variable, including a longer name with the same
// prefix, belongs to another reader.
func mentionsAssignment(name, key string) bool {
	fields := strings.Fields(name)
	if len(fields) > 1 && fields[0] == "export" {
		fields = fields[1:]
	}
	if len(fields) == 0 {
		return false
	}
	suffix, named := strings.CutPrefix(fields[0], key)
	return named && (suffix == "" || !keyByte(suffix[0]))
}

func keyByte(b byte) bool {
	return b == '_' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9'
}

func assignmentError(key string) error {
	return fmt.Errorf("expected one unquoted %s assignment", key)
}
