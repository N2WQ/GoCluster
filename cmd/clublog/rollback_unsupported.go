//go:build !windows && !linux && !darwin

package main

import "errors"

func publishStage(_, _ string) error {
	return errors.New("atomic no-replace staging is unavailable on this operating system")
}
