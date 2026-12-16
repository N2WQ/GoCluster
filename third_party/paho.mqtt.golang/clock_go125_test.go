//go:build go1.25

package mqtt

import (
	"testing"
	"testing/synctest"
	"time"
)

func runMQTTClock(t *testing.T, test func(*testing.T)) {
	t.Helper()
	synctest.Test(t, test)
}

const backoffInsideWindow = 4 * time.Second

func ageBackoff(_ *backoffStatus, elapsed time.Duration) {
	time.Sleep(elapsed)
}
