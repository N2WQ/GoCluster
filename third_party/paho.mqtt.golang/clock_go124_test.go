//go:build !go1.25

package mqtt

import (
	"testing"
	"time"
)

// Go 1.24 has no stable testing/synctest. Keep the same real operations
// and guards, placing the inside sample away from the wall-clock boundary.
func runMQTTClock(t *testing.T, test func(*testing.T)) {
	t.Helper()
	test(t)
}

const backoffInsideWindow = 3 * time.Second

func ageBackoff(s *backoffStatus, elapsed time.Duration) {
	s.lastErrorTime = time.Now().Add(-elapsed)
}
