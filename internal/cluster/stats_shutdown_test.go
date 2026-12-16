package cluster

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestStatsDisplayStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			displayStatsWithFCC(ctx, time.Hour,
				nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
				nil, nil, nil, nil, nil, nil, "", nil, nil,
				nil, nil, nil, nil, nil, nil, nil, nil, "", "", dashboardIngestSourceConfig{})
		}()
		// Let the worker park, then preserve the full pre-cancel interval
		// on the virtual clock. A delayed premature return must also fail.
		synctest.Wait()
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("stats display stopped before cancellation")
		default:
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("stats display did not stop after cancellation")
		}
	})
}
