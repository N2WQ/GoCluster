// File role: Owns the optional Club Log credential and fetch worker lifecycle.
package cluster

import (
	"context"
	"log"
	"path/filepath"

	"dxcluster/internal/clublog"
)

func (r *clusterRuntime) configureClubLog() {
	cfg := r.cfg.ClubLog
	if cfg == nil || !cfg.Enabled {
		return
	}
	token, err := clublog.ReadToken(filepath.Join(r.configSource, "..", "secrets", ".env"))
	if err != nil {
		log.Print("Club Log credential unavailable in the deployment secrets file")
	}
	service, err := clublog.Open(clublog.Options{
		Directory: cfg.StateDir,
		Callsign:  cfg.Callsign,
		Token:     token,
		Version:   r.versionInfo.Version,
	})
	if err != nil {
		log.Printf("Club Log initialization failed: %v", err)
		return
	}
	r.clubLog = service
}

func (r *clusterRuntime) startClubLog() {
	if r.clubLog == nil {
		return
	}
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan struct{})
	r.clubLogCancel, r.clubLogDone = cancel, done
	go func() {
		defer close(done)
		r.clubLog.Run(ctx)
	}()
}

func (r *clusterRuntime) stopClubLog() {
	if r.clubLogCancel != nil {
		r.clubLogCancel()
		<-r.clubLogDone
		r.clubLogCancel, r.clubLogDone = nil, nil
	}
}
