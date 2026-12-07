//go:build windows

package telnet

import (
	"syscall"
	"time"
)

func processCPUTime() (time.Duration, bool) {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, false
	}
	var creation, exit, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return 0, false
	}
	// FILETIME is in 100-nanosecond intervals.
	total100ns := uint64(kernel.HighDateTime)<<32 | uint64(kernel.LowDateTime)
	total100ns += uint64(user.HighDateTime)<<32 | uint64(user.LowDateTime)
	return time.Duration(total100ns) * 100 * time.Nanosecond, true
}
