package clublog

import (
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestClubLogNonregularCacheReturnsWithoutRanks(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, cacheFile)
	if err := unix.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	// The test process timeout detects any attempt to open this FIFO without
	// first rejecting it. No process will ever open its writer endpoint.
	service, err := Open(Options{Directory: directory, Callsign: "N2WQ"})
	if err != nil {
		t.Fatal(err)
	}
	if rank, world := service.Rank(1, "20m", "CW"); rank != 0 || world {
		t.Fatal("nonregular cache supplied a rank")
	}
}
