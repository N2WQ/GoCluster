// File role: Keep the expected addresses of hostname-based inbound partners
// current. DNS never delays startup, the listener or a login; those read only
// the last published result. Stop cancels and joins the worker.
package peer

import (
	"context"
	"maps"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"dxcluster/internal/peerdiag"
)

const (
	// Go exposes no record lifetime, so refreshes use fixed intervals.
	addressRefreshInterval = 5 * time.Minute
	// At most one pass starts in this window, whatever asks for it, so callers
	// from the internet cannot increase DNS traffic beyond it.
	addressRefreshMinimum = time.Minute
	addressLookupTimeout  = 5 * time.Second
	addressLookupWorkers  = 4
	addressesPerFamily    = 16
)

type addressLookupFunc func(ctx context.Context, network, host string) ([]netip.Addr, error)

type lookupHost struct {
	name    string
	calls   []string
	failing bool // owned by whichever worker holds this host during a pass
}

// addressLookup has one owner goroutine. Its host set is fixed at construction
// and holds at most MaxPeers names, so published state is bounded by
// MaxPeers x 2 families x 16 addresses.
type addressLookup struct {
	admission *inboundAdmission
	emit      func(peerdiag.Fields)
	resolve   addressLookupFunc
	hosts     []*lookupHost
	wake      chan struct{} // capacity one: a pending request is remembered, never queued
	publishMu sync.Mutex    // orders snapshot replacement between concurrent lookups
}

func newAddressLookup(a *inboundAdmission, emit func(peerdiag.Fields)) *addressLookup {
	byName := make(map[string]*lookupHost)
	for call := range a.rules {
		rule := a.rules[call]
		if rule.source != addressHostname {
			continue
		}
		host := byName[rule.host]
		if host == nil {
			host = &lookupHost{name: rule.host}
			byName[rule.host] = host
		}
		host.calls = append(host.calls, call)
	}
	if len(byName) == 0 {
		return nil
	}
	l := &addressLookup{admission: a, emit: emit, resolve: net.DefaultResolver.LookupNetIP, wake: make(chan struct{}, 1)}
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		slices.Sort(byName[name].calls)
		l.hosts = append(l.hosts, byName[name])
	}
	return l
}

// request never blocks the listener or a login.
func (l *addressLookup) request() {
	if l == nil {
		return
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *addressLookup) run(ctx context.Context) {
	for ctx.Err() == nil {
		started := time.Now()
		// This pass answers requests made before it. A later one stays pending.
		select {
		case <-l.wake:
		default:
		}
		l.pass(ctx)
		if !l.waitNext(ctx, started) {
			return
		}
	}
}

func (l *addressLookup) waitNext(ctx context.Context, started time.Time) bool {
	interval := addressRefreshInterval
	if len(l.admission.unresolvedCalls()) != 0 {
		interval = addressRefreshMinimum
	}
	timer := time.NewTimer(time.Until(started.Add(interval)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	case <-l.wake:
	}
	timer.Reset(time.Until(started.Add(addressRefreshMinimum)))
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// pass covers every host so one permanently bad name cannot keep another
// partner's changed address from being noticed. Unresolved hosts go first.
func (l *addressLookup) pass(ctx context.Context) {
	resolved := *l.admission.resolved.Load()
	ordered := make([]*lookupHost, 0, len(l.hosts))
	for _, wantResolved := range []bool{false, true} {
		for _, host := range l.hosts {
			if !resolved[host.name].empty() == wantResolved {
				ordered = append(ordered, host)
			}
		}
	}
	queue := make(chan *lookupHost, len(ordered))
	for _, host := range ordered {
		queue <- host
	}
	close(queue)
	var workers sync.WaitGroup
	for range min(addressLookupWorkers, len(ordered)) {
		workers.Go(func() {
			for host := range queue {
				if ctx.Err() != nil {
					return
				}
				l.refresh(ctx, host)
			}
		})
	}
	workers.Wait()
}

func (l *addressLookup) refresh(ctx context.Context, host *lookupHost) {
	var v4, v6 bool
	var families sync.WaitGroup
	families.Go(func() { v6 = l.refreshFamily(ctx, host.name, "ip6") })
	v4 = l.refreshFamily(ctx, host.name, "ip4")
	families.Wait()
	if ctx.Err() != nil {
		return // shutdown is not a DNS failure
	}
	// Most hosts lack one family, so only the loss of both is worth reporting.
	if failed := !v4 && !v6; failed != host.failing {
		host.failing = failed
		reason := "recovered"
		if failed {
			reason = "lookup_failed"
		}
		detail := ""
		if failed && !(*l.admission.resolved.Load())[host.name].empty() {
			detail = "keeping_last_good"
		}
		for _, call := range host.calls {
			l.emit(peerdiag.Fields{Direction: "inbound", Action: "address_lookup", Peer: call, Endpoint: host.name, Reason: reason, Detail: detail})
		}
	}
}

// refreshFamily replaces one family only with a usable answer. Failure keeps the
// last good set without an age limit, so a DNS outage does not lock out peers.
func (l *addressLookup) refreshFamily(ctx context.Context, name, network string) bool {
	attempt, cancel := context.WithTimeout(ctx, addressLookupTimeout)
	defer cancel()
	found, err := l.resolve(attempt, network, name)
	if err != nil || ctx.Err() != nil {
		return false
	}
	usable := make([]netip.Addr, 0, min(len(found), addressesPerFamily))
	for _, ip := range found {
		ip = ip.Unmap()
		if ip.IsValid() && !ip.IsUnspecified() && ip.Is4() == (network == "ip4") && !slices.Contains(usable, ip) {
			usable = append(usable, ip)
			if len(usable) == addressesPerFamily {
				break
			}
		}
	}
	if len(usable) == 0 {
		return false
	}
	l.publish(name, network, usable)
	return true
}

func (l *addressLookup) publish(name, network string, addresses []netip.Addr) {
	l.publishMu.Lock()
	defer l.publishMu.Unlock()
	next := maps.Clone(*l.admission.resolved.Load())
	host := next[name]
	if network == "ip4" {
		host.v4 = addresses
	} else {
		host.v6 = addresses
	}
	next[name] = host
	l.admission.resolved.Store(&next)
}
