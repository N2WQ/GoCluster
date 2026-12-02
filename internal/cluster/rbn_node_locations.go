// File role: Runs the opt-in RBN import under the grid store's lifecycle.
// Only a successful atomic write marks the directory fresh.
package cluster

import (
	"context"
	"errors"
	"log"
	"time"

	"dxcluster/gridstore"
	"dxcluster/internal/rbnlocation"
	"dxcluster/internal/schedule"
	"dxcluster/rbn"
)

type rbnDirectoryOps struct {
	now   func() time.Time
	wait  func(context.Context, time.Duration) bool
	fetch func(context.Context) (rbnlocation.Listing, error)
}

type rbnDirectoryStore interface {
	ReadRBNDirectory() (rbnlocation.Directory, error)
	TryWriteRBNDirectory(context.Context, rbnlocation.Directory) error
}

func (r *clusterRuntime) startRBNDirectoryScheduler(ctx context.Context, ops rbnDirectoryOps) <-chan struct{} {
	if !r.cfg.RBNNodeLocations.Enabled {
		return nil
	}
	if ops.now == nil {
		ops.now = time.Now
	}
	if ops.wait == nil {
		ops.wait = sleepWithContext
	}
	if ops.fetch == nil {
		version := r.versionInfo.Version
		ops.fetch = func(ctx context.Context) (rbnlocation.Listing, error) {
			return rbn.FetchNodeLocations(ctx, rbn.NodeLocationsURL, version)
		}
	}
	done := make(chan struct{})
	log.Printf("RBN node directory: daily import enabled (01:17 UTC)")
	go func() {
		defer close(done)
		runRBNDirectoryScheduler(ctx, r.gridStoreHandle, ops)
	}()
	return done
}

func runRBNDirectoryScheduler(ctx context.Context, handle *gridStoreHandle, ops rbnDirectoryOps) {
	var lastSlot time.Time
	for ctx.Err() == nil {
		now := ops.now().UTC()
		delay := schedule.NextAtUTC(now, 1, 17)
		slot := now.Add(delay)
		if !slot.After(lastSlot) {
			slot = lastSlot.Add(24 * time.Hour)
			delay = slot.Sub(now)
		}
		if !ops.wait(ctx, delay) || ctx.Err() != nil {
			return
		}
		woke := ops.now().UTC()
		if woke.Before(slot) || !sameRBNImportDay(slot, woke) {
			continue
		}
		lastSlot = slot
		store := handle.Store()
		if store == nil {
			log.Printf("RBN node directory: skipped (grid store unavailable)")
			continue
		}
		counts, stamp, err := refreshRBNDirectory(ctx, store, ops)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("RBN node directory: import skipped or failed (last_success=%s): %v", rbnDirectoryTime(stamp), err)
			}
			continue
		}
		log.Printf("RBN node directory: committed (imported=%d retained=%d expired=%d rejected=%d last_success=%s)",
			counts.Imported, counts.Retained, counts.Expired, counts.Rejected, rbnDirectoryTime(stamp))
	}
}

func sameRBNImportDay(a, b time.Time) bool {
	return a.Truncate(24 * time.Hour).Equal(b.Truncate(24 * time.Hour))
}

func rbnDirectoryTime(t time.Time) string {
	if t.IsZero() {
		return "unknown"
	}
	return t.Format(time.RFC3339)
}

func refreshRBNDirectory(ctx context.Context, store rbnDirectoryStore, ops rbnDirectoryOps) (rbnlocation.ImportCounts, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return rbnlocation.ImportCounts{}, time.Time{}, err
	}
	prior, err := store.ReadRBNDirectory()
	if err != nil && !errors.Is(err, gridstore.ErrMalformedRBNDirectory) {
		return rbnlocation.ImportCounts{}, time.Time{}, err
	}
	if !prior.ImportedAt.IsZero() && ops.now().UTC().Truncate(time.Second).Before(prior.ImportedAt) {
		return rbnlocation.ImportCounts{}, prior.ImportedAt, errors.New("local time precedes last successful import")
	}
	listing, err := ops.fetch(ctx)
	if err != nil {
		return rbnlocation.ImportCounts{}, prior.ImportedAt, err
	}
	next, counts, err := prior.Merge(listing, ops.now())
	if err != nil {
		return rbnlocation.ImportCounts{}, prior.ImportedAt, err
	}
	if err := store.TryWriteRBNDirectory(ctx, next); err != nil {
		return rbnlocation.ImportCounts{}, prior.ImportedAt, err
	}
	return counts, next.ImportedAt, nil
}
