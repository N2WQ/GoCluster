// File role: Public IPv4 discovery serves the local console and optional peer metadata. Keep network waits and
// untrusted HTTP response bytes outside the protocol owner.
package peer

import (
	"context"
	"crypto/tls"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"dxcluster/internal/peerdiag"
)

const (
	metadataURL        = "http://169.254.169.254/latest/"
	publicIPURL        = "https://api.ipify.org"
	discoveryTimeout   = 5 * time.Second
	discoveryInterval  = 15 * time.Minute
	externalIPLifetime = 24 * time.Hour
)

// Only the worker publishes immutable snapshots. The protocol owner checks
// freshness independently of HTTP progress, including while a lookup stalls.
type externalIPv4 struct {
	addr       netip.Addr
	source     string
	confirmed  time.Time
	generation uint64
}

func (ip *externalIPv4) validAt(now time.Time) bool {
	return ip != nil && now.Sub(ip.confirmed) < externalIPLifetime
}

// Only the owner launches a writer. Console-only leases are never attached
// to a Manager, so even a later address change cannot reach PC92.
type ipv4Lease struct{ atomic.Pointer[externalIPv4] }

func (l *ipv4Lease) address() netip.Addr {
	if ip := l.Load(); ip.validAt(time.Now()) {
		return ip.addr
	}
	return netip.Addr{}
}

// AdvertisesIPv4 reports whether normal startup owns public IPv4 discovery.
// The local console uses this same gate to avoid launching a second worker.
func (m *Manager) AdvertisesIPv4() bool {
	return m != nil && m.cfg.Enabled && m.cfg.AdvertiseExternalIP
}

// ExternalIPv4 reads the advertised lease independently of session count.
func (m *Manager) ExternalIPv4() netip.Addr {
	if m == nil {
		return netip.Addr{}
	}
	return m.externalIP.address()
}

// ConsoleIPv4 owns discovery when no peer publisher is running.
type ConsoleIPv4 struct {
	lease  ipv4Lease
	cancel context.CancelFunc
	done   chan struct{}
}

// StartConsoleIPv4 starts a single serial lookup loop. A nil transport uses
// the same direct, IPv4-only connection policy as peer discovery.
func StartConsoleIPv4(parent context.Context, transport http.RoundTripper) *ConsoleIPv4 {
	ctx, cancel := context.WithCancel(parent)
	c := &ConsoleIPv4{cancel: cancel, done: make(chan struct{})}
	client := discoveryClient()
	if transport != nil {
		client.Transport = transport
	}
	go func() {
		defer close(c.done)
		defer cancel()
		c.lease.run(ctx, client, func(reason string, _ *externalIPv4) {
			// Keep addresses and untrusted response bytes out of general logs.
			log.Printf("Console public IPv4: %s", reason)
		})
	}()
	return c
}

// ExternalIPv4 returns an invalid address until discovery succeeds or after expiry.
func (c *ConsoleIPv4) ExternalIPv4() netip.Addr { return c.lease.address() }

// Stop cancels an in-flight request before joining, including on partial startup.
func (c *ConsoleIPv4) Stop() {
	if c != nil {
		c.cancel()
		<-c.done
	}
}

// Discovery accepts plain dotted decimal only. Go's global unicast predicate
// alone also admits private, shared, test and reserved space. Conservatively
// exclude special-purpose blocks, including their anycast exceptions.
func publicIPv4(raw string) netip.Addr {
	a, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil || !a.Is4() || !a.IsGlobalUnicast() || a.IsPrivate() {
		return netip.Addr{}
	}
	b := a.As4()
	if b[0] == 0 || b[0] >= 240 ||
		b[0] == 100 && b[1] >= 64 && b[1] <= 127 ||
		b[0] == 192 && (b[1] == 0 && (b[2] == 0 || b[2] == 2) || b[1] == 88 && b[2] == 99) ||
		b[0] == 198 && (b[1] == 18 || b[1] == 19 || b[1] == 51 && b[2] == 100) ||
		b[0] == 203 && b[1] == 0 && b[2] == 113 {
		return netip.Addr{}
	}
	return a
}

// Never send metadata tokens through a proxy or follow redirects. Every
// response owns a short-lived socket, with no idle pool between refreshes.
func discoveryClient() *http.Client {
	dialer := &net.Dialer{Timeout: discoveryTimeout}
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, address string) (net.Conn, error) {
				return dialer.DialContext(ctx, "tcp4", address)
			},
			DisableKeepAlives:      true,
			DisableCompression:     true,
			MaxResponseHeaderBytes: 8192,
			TLSHandshakeTimeout:    discoveryTimeout,
			MaxConnsPerHost:        1,
			TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Empty is failure. Never retain response text in logs or errors. Only the
// two fixed IMDS routes and the HTTPS fallback are reachable by callers.
func discoveryText(ctx context.Context, client *http.Client, method, url, token string, limit int64) string {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return ""
	}
	if method == http.MethodPut {
		req.Header.Set("X-aws-ec2-metadata-token-ttl-seconds", "60")
	}
	if token != "" {
		req.Header.Set("X-aws-ec2-metadata-token", token)
	}
	// net/http detaches dials from request cancellation for connection
	// reuse. Release canceled dials immediately, even between retries.
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || int64(len(body)) > limit {
		return ""
	}
	return strings.TrimSpace(string(body))
}

func discoverIPv4(ctx context.Context, client *http.Client) (netip.Addr, string) {
	// The IMDSv2 exchange shares a single deadline. Never downgrade to IMDSv1.
	aws, cancel := context.WithTimeout(ctx, discoveryTimeout)
	token := discoveryText(aws, client, http.MethodPut, metadataURL+"api/token", "", 1024)
	var addr netip.Addr
	if token != "" && aws.Err() == nil {
		addr = publicIPv4(discoveryText(aws, client, http.MethodGet, metadataURL+"meta-data/public-ipv4", token, 64))
	}
	cancel()
	if ctx.Err() != nil {
		return netip.Addr{}, ""
	}
	if addr.IsValid() {
		return addr, "imds"
	}
	fallback, stop := context.WithTimeout(ctx, discoveryTimeout)
	defer stop()
	return publicIPv4(discoveryText(fallback, client, http.MethodGet, publicIPURL, "", 64)), "ipify"
}

func (m *Manager) reportIPv4(reason string, ip *externalIPv4) {
	fields := peerdiag.Fields{Action: "external_ipv4", Reason: reason}
	if ip != nil {
		fields.Endpoint = ip.addr.String()
		fields.Detail = ip.source
	}
	m.emitDiagnostic(fields)
}

// refreshIPv4 is single-writer. Unchanged confirmations renew the lease
// without triggering another K. Recovery after expiry owes a fresh K even
// when the same address returns. Failures never extend the last success.
func (l *ipv4Lease) refreshIPv4(report func(string, *externalIPv4), now time.Time, addr netip.Addr, source string, retry time.Duration) time.Duration {
	old := l.Load()
	if !addr.IsValid() {
		if retry == 0 {
			report("lookup_failed", old)
			return time.Minute
		}
		return min(2*retry, discoveryInterval)
	}
	next := &externalIPv4{addr: addr, source: source, confirmed: now, generation: 1}
	if old != nil {
		next.generation = old.generation
		if old.addr != addr || !old.validAt(now) {
			next.generation++
		}
	}
	l.Store(next)
	switch {
	case retry != 0:
		report("recovered", next)
	case old == nil:
		report("discovered", next)
	case old.addr != addr:
		report("address_changed", next)
	case old.source != source:
		report("source_changed", next)
	}
	return 0
}

// The owner joins this worker before retiring diagnostics. Neither timers
// nor network operations run on the dashboard or protocol controller.
func (l *ipv4Lease) run(ctx context.Context, client *http.Client, report func(string, *externalIPv4)) {
	var retry time.Duration
	for ctx.Err() == nil {
		addr, source := discoverIPv4(ctx, client)
		if ctx.Err() != nil {
			return
		}
		retry = l.refreshIPv4(report, time.Now(), addr, source, retry)
		delay := retry
		if delay == 0 {
			delay = discoveryInterval
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
