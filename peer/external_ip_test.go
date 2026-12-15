package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type discoveryTransport func(*http.Request) (*http.Response, error)

func (f discoveryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func discoveryReply(body string) *http.Response {
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestExternalIPv4Sources(t *testing.T) {
	for _, tc := range []struct {
		name, token, aws, fallback, want string
		calls                            int
	}{
		{"aws", "secret", " 3.18.69.242\n", "", "3.18.69.242", 2},
		{"missing", "", "", "8.8.8.8", "8.8.8.8", 2},
		{"timeout", "timeout", "", "1.1.1.1", "1.1.1.1", 2},
		{"non200", "denied", "", "1.1.1.1", "1.1.1.1", 2},
		{"token limit", strings.Repeat("x", 1025), "", "1.1.1.1", "1.1.1.1", 2},
		{"private", "secret", "10.0.0.2", "8.8.8.8", "8.8.8.8", 3},
		{"oversize", "secret", "1.1.1.1" + strings.Repeat(" ", 58), "8.8.8.8", "8.8.8.8", 3},
		{"invalid", "secret", "::1", "8.8.8.8\n1.1.1.1", "invalid IP", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := discoveryClient()
			tr := client.Transport.(*http.Transport)
			if tr.Proxy != nil || !tr.DisableKeepAlives || tr.MaxResponseHeaderBytes != 8192 || !errors.Is(client.CheckRedirect(nil, nil), http.ErrUseLastResponse) {
				t.Fatal("unsafe discovery transport")
			}
			calls := 0
			var deadline time.Time
			client.Transport = discoveryTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				end, ok := r.Context().Deadline()
				if !ok || time.Until(end) > 5*time.Second {
					t.Fatal("unbounded lookup")
				}
				token := r.Header.Get("X-aws-ec2-metadata-token")
				switch r.Method + " " + r.URL.String() {
				case "PUT http://169.254.169.254/latest/api/token":
					if calls != 1 || token != "" || r.Header.Get("X-aws-ec2-metadata-token-ttl-seconds") != "60" {
						t.Fatal("invalid token request")
					}
					deadline = end
					if tc.token == "timeout" {
						return nil, context.DeadlineExceeded
					}
					if tc.token == "denied" {
						resp := discoveryReply("secret")
						resp.StatusCode = 403
						return resp, nil
					}
					return discoveryReply(tc.token), nil
				case "GET http://169.254.169.254/latest/meta-data/public-ipv4":
					if calls != 2 || token != "secret" || deadline != end {
						t.Fatal("wrong token or deadline")
					}
					return discoveryReply(tc.aws), nil
				case "GET https://api.ipify.org":
					if token != "" || calls != tc.calls {
						t.Fatal("unsafe fallback")
					}
					return discoveryReply(tc.fallback), nil
				default:
					t.Fatalf("unexpected request %s", r.URL)
					return nil, context.Canceled
				}
			})
			got, source := discoverIPv4(t.Context(), client)
			if got.String() != tc.want || calls != tc.calls || (source == "imds") != (tc.name == "aws") {
				t.Fatalf("%v from %s in %d calls", got, source, calls)
			}
		})
	}
}

func TestExternalIPv4Excluded(t *testing.T) {
	for _, s := range []string{"", "0.1.2.3", "10.2.3.4", "100.64.1.1", "100.127.255.255", "127.0.0.1", "169.254.169.254", "172.31.0.1", "192.0.0.1", "192.0.2.1", "192.88.99.2", "192.168.1.1", "198.19.1.2", "198.51.100.2", "203.0.113.1", "224.0.0.2", "240.0.0.1", "255.255.255.255", "::ffff:8.8.8.8", "2001:db8::5", "8.8.8.8:80"} {
		if publicIPv4(s).IsValid() {
			t.Errorf("accepted %q", s)
		}
	}
}

func TestExternalIPv4ManagerLifecycle(t *testing.T) {
	for _, mode := range []string{"disabled", "loopback", "peering off", "blocked", "success"} {
		t.Run(mode, func(t *testing.T) {
			m := newProtocolTestManager(t)
			m.cfg.Enabled = mode != "peering off"
			m.cfg.AdvertiseExternalIP = mode != "disabled"
			var calls atomic.Int32
			began, ended := make(chan struct{}), make(chan struct{})
			client := &http.Client{Transport: discoveryTransport(func(r *http.Request) (*http.Response, error) {
				if calls.Add(1) == 1 {
					close(began)
					if mode == "blocked" {
						<-r.Context().Done()
						close(ended)
						return nil, r.Context().Err()
					}
					return discoveryReply("token"), nil
				}
				return discoveryReply("8.8.8.8"), nil
			})}
			if err := m.start(t.Context(), mode == "loopback", client); err != nil {
				t.Fatal(err)
			}
			var want int32
			switch mode {
			case "blocked":
				select {
				case <-began:
				case <-time.After(2 * time.Second):
					t.Fatal("no lookup")
				}
				want = 1
			case "success":
				until := time.Now().Add(time.Second)
				for m.externalIP.Load() == nil && time.Now().Before(until) {
					time.Sleep(time.Millisecond)
				}
				if ip := m.externalIP.Load(); ip == nil || ip.addr.String() != "8.8.8.8" {
					t.Fatal("worker did not publish")
				}
				want = 2
			}
			m.Stop()
			if mode == "blocked" {
				select {
				case <-ended:
				default:
					t.Fatal("lookup outlived stop")
				}
			}
			if calls.Load() != want {
				t.Fatalf("requests %d want %d", calls.Load(), want)
			}
		})
	}
}

// A live private lease must never appear in local PC92, even after a
// refresh. Check the actual emitted records, including K's separate IP field.
func TestConsoleIPv4PrivateWire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, _, _ := controllerTestOwner(t)
		p.manager.cfg.Enabled = true
		p.manager.cfg.AdvertiseExternalIP = false
		if p.manager.AdvertisesIPv4() {
			t.Fatal("unexpected public worker")
		}
		calls := 0
		local := StartConsoleIPv4(t.Context(), discoveryTransport(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPut {
				return discoveryReply("token"), nil
			}
			calls++
			if calls == 1 {
				return discoveryReply("8.8.8.8"), nil
			}
			return discoveryReply("1.1.1.1"), nil
		}))
		defer local.Stop()
		for i, want := range []string{"8.8.8.8", "1.1.1.1"} {
			if i != 0 {
				time.Sleep(15 * time.Minute)
			}
			synctest.Wait()
			if local.ExternalIPv4().String() != want {
				t.Fatal("console lookup missing")
			}
			for _, action := range []string{"C", "K"} {
				if err := p.sendRecord([]*session{s}, action, nil, false); err != nil {
					t.Fatal(err)
				}
				records := publicationRecords(t, s)
				if len(records) != 1 || records[0].Subject.IP.IsValid() {
					t.Fatalf("%s leaked a private address or was not emitted: %v", action, records)
				}
			}
		}
	})
}

func TestExternalIPv4Retry(t *testing.T) {
	m := newProtocolTestManager(t)
	now := time.Now()
	ip := netip.MustParseAddr("1.1.1.1")
	delay := m.refreshIPv4(now, ip, "imds", 0)
	if delay != 0 {
		t.Fatal(delay)
	}
	for _, minutes := range []time.Duration{1, 2, 4, 8, 15, 15} {
		delay = m.refreshIPv4(now.Add(time.Hour), netip.Addr{}, "", delay)
		if delay != minutes*time.Minute || m.externalIP.Load().confirmed != now {
			t.Fatalf("retry %v changed lease or delay", delay)
		}
	}
	if m.refreshIPv4(now.Add(time.Hour), ip, "ipify", delay) != 0 || m.externalIP.Load().source != "ipify" {
		t.Fatal("recovery failed")
	}
}

// A fake RoundTripper cannot expose a transport that detaches a TLS dial
// from request cancellation. Accept the ClientHello but never answer it.
func TestExternalIPv4CanceledHandshake(t *testing.T) {
	client := discoveryClient()
	tr := client.Transport.(*http.Transport)
	if tr.TLSHandshakeTimeout != 5*time.Second || tr.MaxConnsPerHost != 1 {
		t.Fatal("unbounded TLS dial")
	}
	for range 3 {
		local, remote := net.Pipe()
		tr.DialContext = func(context.Context, string, string) (net.Conn, error) { return local, nil }
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan string, 1)
		go func() { done <- discoveryText(ctx, client, http.MethodGet, publicIPURL, "", 64) }()
		_ = remote.SetDeadline(time.Now().Add(2 * time.Second))
		var hello [8192]byte
		n, err := remote.Read(hello[:])
		cancel()
		if err != nil || n == 0 {
			t.Fatal("no ClientHello", err)
		}
		if got := <-done; got != "" {
			t.Fatal("canceled handshake returned data")
		}
		_, err = io.Copy(io.Discard, remote)
		_ = remote.Close()
		if err != nil {
			t.Fatal("TLS connection survived cancellation", err)
		}
	}
}

func TestExternalIPv4WorkerSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		m := &Manager{}
		var attempts atomic.Int64
		client := &http.Client{Transport: discoveryTransport(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPut {
				return nil, context.DeadlineExceeded
			}
			if n := attempts.Add(1); n <= 6 || n == 8 {
				return nil, context.DeadlineExceeded
			}
			return discoveryReply("8.8.8.8"), nil
		})}
		done := make(chan struct{})
		go func() { defer close(done); m.externalIP.run(ctx, client, m.reportIPv4) }()
		synctest.Wait()
		for i, delay := range []time.Duration{1, 2, 4, 8, 15, 15, 15, 1, 15} {
			time.Sleep(delay*time.Minute - time.Nanosecond)
			synctest.Wait()
			if attempts := int(attempts.Load()); attempts != i+1 {
				t.Fatalf("before %d: %d", i, attempts)
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if attempts := int(attempts.Load()); attempts != i+2 {
				t.Fatalf("after %d: %d", i, attempts)
			}
		}
		if ip := m.externalIP.Load(); ip == nil || ip.generation != 1 || !ip.confirmed.Equal(time.Now()) {
			t.Fatal("renewal failed")
		}
		cancel()
		<-done
	})
}

func TestConsoleExternalIPv4(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m *Manager
		if m.ExternalIPv4().IsValid() {
			t.Fatal("address without manager")
		}
		m = &Manager{}
		if m.ExternalIPv4().IsValid() {
			t.Fatal("address before discovery")
		}
		first := netip.MustParseAddr("8.8.8.8")
		second := netip.MustParseAddr("1.1.1.1")
		m.refreshIPv4(time.Now(), first, "imds", 0)
		if m.ExternalIPv4() != first {
			t.Fatal("no address with zero peers")
		}
		time.Sleep(time.Hour)
		m.refreshIPv4(time.Now(), netip.Addr{}, "", 0)
		time.Sleep(23*time.Hour - time.Nanosecond)
		if m.ExternalIPv4() != first {
			t.Fatal("lost cached address early")
		}
		time.Sleep(time.Nanosecond)
		if m.ExternalIPv4().IsValid() {
			t.Fatal("failure renewed expired lease")
		}
		m.refreshIPv4(time.Now(), second, "ipify", time.Minute)
		if m.ExternalIPv4() != second {
			t.Fatal("address did not recover")
		}
		m.refreshIPv4(time.Now(), first, "imds", 0)
		if m.ExternalIPv4() != first {
			t.Fatal("replacement not visible")
		}
	})
}

func (m *Manager) refreshIPv4(now time.Time, addr netip.Addr, source string, retry time.Duration) time.Duration {
	return m.externalIP.refreshIPv4(m.reportIPv4, now, addr, source, retry)
}
