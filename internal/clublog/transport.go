package clublog

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	endpoint       = "https://clublog.org"
	refreshEvery   = 30 * 24 * time.Hour
	recoveryDelay  = 6 * time.Hour
	requestSpacing = 2 * time.Second
	requestTimeout = 15 * time.Second
	maxQuota       = 1_000_000
)

func newTransport() *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Transport{
		Protocols:              protocols,
		DisableKeepAlives:      true,
		DisableCompression:     true,
		Proxy:                  nil,
		DialContext:            (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		TLSHandshakeTimeout:    5 * time.Second,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
		MaxResponseHeaderBytes: 32 << 10,
	}
}

type wireResult struct {
	status    int
	headers   http.Header
	uncertain bool
	invalid   bool
	ranks     ranking
}

func requestPath(key int) string {
	if key == usageKey {
		return "/api/v1/me/usage?days=1"
	}
	band, mode := cellParameters(key)
	return "/api/v1/most-wanted?mode=" + strconv.Itoa(mode) + "&band=" + strconv.Itoa(band) + "&club=0"
}

func (s *Service) request(ctx context.Context, key int, reserved time.Time) wireResult {
	// Use a monotonic deadline anchored before reading the quota clock.
	// Scheduling delays cannot give an already charged request a fresh
	// timeout outside its reserved UTC minute.
	start := time.Now()
	now := s.now().UTC()
	remaining := utcMinuteAfter(reserved).Sub(now)
	if remaining <= 0 || now.Before(reserved) {
		return wireResult{}
	}
	ctx, cancel := context.WithDeadline(ctx, start.Add(min(requestTimeout, remaining)))
	defer cancel()
	if ctx.Err() != nil {
		return wireResult{}
	}
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.origin+requestPath(key), nil)
	if err != nil {
		return wireResult{invalid: true}
	}
	request.Header.Set("User-Agent", "GoCluster/"+s.options.Version+" ("+s.owner.Callsign+")")
	request.Header.Set("Authorization", "Bearer "+s.options.Token)
	request.Header.Set("Accept", "application/json")
	// RoundTrip consumes a single request, so it cannot interpret or follow
	// a redirect. Even an invalid Location leaves the status observable.
	response, err := s.transport.RoundTrip(request)
	if err != nil {
		// After TCP and TLS are established an HTTP write may have started,
		// even if the transport never reports a successful whole write.
		return wireResult{uncertain: connected.Load()}
	}
	defer response.Body.Close()
	result := wireResult{status: response.StatusCode, headers: response.Header}
	// Never let an absent, oversized or malformed error body hide a known stop.
	if result.status != http.StatusOK {
		return result
	}
	const limit = 256 << 10
	if response.ContentLength > limit {
		result.invalid = true
		return result
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || len(body) > limit {
		result.invalid = true
		return result
	}
	if key == usageKey {
		body = bytes.TrimSpace(body)
		result.invalid = len(body) == 0 || body[0] != '{' || !json.Valid(body)
		return result
	}
	result.ranks, err = parseRanking(bytes.NewReader(body))
	result.invalid = err != nil
	return result
}

func isRedirect(status int) bool { return status >= 300 && status <= 399 }

func isRefusal(status int) bool {
	return status == http.StatusNotFound || status == http.StatusConflict ||
		status == http.StatusUnprocessableEntity || isRedirect(status)
}

func retryAfter(now time.Time, headers http.Header) time.Time {
	value := strings.TrimSpace(headers.Get("Retry-After"))
	if strings.Trim(value, "0123456789") == "" && value != "" {
		n, err := strconv.ParseUint(value, 10, 64)
		// An arbitrarily large sequence of decimal digits is still a valid
		// server delay. Never convert an unrepresentable delay into a retry
		// after the default backoff. Persist the latest supported UTC time.
		maxTime := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
		maxDelta := maxTime.Unix() - now.Unix()
		if err != nil || maxDelta <= 0 || n >= uint64(maxDelta) {
			return maxTime
		}
		return time.Unix(now.Unix()+int64(n), int64(now.Nanosecond())).UTC()
	}
	if parsed, err := http.ParseTime(value); err == nil && parsed.After(now) {
		return parsed.UTC()
	}
	return now.Add(recoveryDelay)
}

func (q *allowance) advance(now time.Time) bool {
	minute, day := now.Unix()/60, now.Unix()/86400
	if day < q.Day || minute < q.Minute {
		return false
	}
	if minute != q.Minute {
		q.Minute, q.MinuteUsed = minute, 0
	}
	if day != q.Day {
		q.Day, q.DayUsed = day, 0
	}
	return true
}

func utcDayAfter(now time.Time) time.Time {
	return time.Unix((now.Unix()/86400+1)*86400, 0).UTC()
}

func utcMinuteAfter(now time.Time) time.Time {
	return now.UTC().Truncate(time.Minute).Add(time.Minute)
}

func (q *allowance) observe(now time.Time, headers http.Header) bool {
	if headers.Get("X-RateLimit-Scope") != "general" {
		return false
	}
	minuteMax, a := quotaInt(headers, "X-RateLimit-Limit")
	minuteRemaining, b := quotaInt(headers, "X-RateLimit-Remaining")
	dayMax, c := quotaInt(headers, "X-RateLimit-Limit-Day")
	dayRemaining, d := quotaInt(headers, "X-RateLimit-Remaining-Day")
	reset, err := strconv.ParseInt(headers.Get("X-RateLimit-Reset"), 10, 64)
	// The attempt has one reserved UTC window. A header from another
	// window is not proof that this window's durable charge can be lowered.
	if !a || !b || !c || !d || err != nil || minuteMax < 1 || dayMax < 1 ||
		minuteRemaining > minuteMax || dayRemaining > dayMax || reset != utcMinuteAfter(now).Unix() ||
		q.Minute != now.Unix()/60 || q.Day != now.Unix()/86400 {
		return false
	}
	q.MinuteMax, q.DayMax = minuteMax, dayMax
	q.MinuteUsed = max(q.MinuteUsed, minuteMax-minuteRemaining)
	q.DayUsed = max(q.DayUsed, dayMax-dayRemaining)
	return true
}

func quotaInt(headers http.Header, key string) (int, bool) {
	value, err := strconv.Atoi(headers.Get(key))
	return value, err == nil && value >= 0 && value <= maxQuota
}
