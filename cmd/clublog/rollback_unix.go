//go:build !windows

package main

import (
	"errors"
	"os"
)

func isStageLink(info os.FileInfo) bool { return info.Mode()&os.ModeSymlink != 0 }

func createPrivateStage(path string) error { return os.Mkdir(path, 0o700) }

func syncStageDirectory(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
