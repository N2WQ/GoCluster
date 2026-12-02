package netutil

import (
	"context"
	"errors"
	"net"
	"time"
)

// AcceptWithBackoff retries failures on one listener until a socket is accepted,
// the listener closes, or either stop signal is observed. The calling accept
// loop owns the wait. Closing the listener still wakes a blocked kernel Accept.
// Report receives the consecutive failure count and a nil error on recovery.
func AcceptWithBackoff(
	listener net.Listener,
	stop, canceled <-chan struct{},
	report func(failures int64, err error),
) (net.Conn, time.Time, error) {
	const (
		initialDelay = 5 * time.Millisecond
		maxDelay     = time.Second
		logInterval  = time.Minute
	)
	var delay time.Duration
	var failures int64
	var lastReport time.Time

	for !acceptStopped(stop, canceled) {
		conn, err := listener.Accept()
		if err == nil {
			// Recovery reporting can take time. Preserve receipt time for the
			// prelogin budget, which starts at the successful socket accept.
			acceptedAt := time.Now()
			if failures != 0 && !acceptStopped(stop, canceled) {
				report(failures, nil)
			}
			if acceptStopped(stop, canceled) {
				_ = conn.Close()
				break
			}
			return conn, acceptedAt, nil
		}
		if acceptStopped(stop, canceled) {
			break
		}
		if errors.Is(err, net.ErrClosed) {
			return nil, time.Time{}, err
		}

		failures++
		now := time.Now()
		if lastReport.IsZero() || now.Sub(lastReport) >= logInterval {
			report(failures, err)
			lastReport = time.Now()
		}
		delay = min(max(delay*2, initialDelay), maxDelay)
		waitAcceptRetry(delay, stop, canceled)
	}
	return nil, time.Time{}, context.Canceled
}

func acceptStopped(stop, canceled <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	case <-canceled:
		return true
	default:
		return false
	}
}

func waitAcceptRetry(delay time.Duration, stop, canceled <-chan struct{}) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-stop:
	case <-canceled:
	case <-timer.C:
	}
}
