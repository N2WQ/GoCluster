//go:build !(windows || linux || darwin || dragonfly || freebsd || netbsd || openbsd)

package clublog

import (
	"errors"
	"os"
)

func lockFile(*os.File) error {
	return errors.New("cannot lock Club Log accounting on this platform")
}

func replaceDurable(string, string) error {
	return errors.New("cannot persist Club Log state on this platform")
}
