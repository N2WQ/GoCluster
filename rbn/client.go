// Package rbn maintains TCP connections to the Reverse Beacon Network (CW/RTTY
// and FT4/FT8 feeds), parsing telnet lines into canonical *spot.Spot entries
// with optional skew corrections.
package rbn

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dxcluster/internal/ratelimit"
	"dxcluster/skew"
	"dxcluster/spot"
	"dxcluster/strutil"
	ztelnet "github.com/ziutek/telnet"
)

const (
	minRBNDialFrequencyKHz = 100.0
	maxRBNDialFrequencyKHz = 3000000.0
	rbnMaxLineLength       = 1024
	rbnWriteDeadline       = 10 * time.Second
	rbnLoginDelay          = 2 * time.Second
	rbnReconnectInitial    = 5 * time.Second
	rbnReconnectMax        = 60 * time.Second
)

// BadCallReporter receives parse-time callsign drops. Implementations must be
// short and non-blocking because it runs on the telnet read loop.
type BadCallReporter func(source, role, reason, call, deCall, dxCall, mode, detail string)

type rbnDialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// connectionGeneration owns every transport-dependent object for one dial.
// Cleanup must operate on this value, never on Client-wide connection fields,
// so a stale reader or keepalive cannot close a replacement connection.
type connectionGeneration struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer

	ctx    context.Context
	cancel context.CancelFunc

	writeMu   sync.Mutex
	closeOnce sync.Once
	workers   sync.WaitGroup
	failure   chan error
}

func (g *connectionGeneration) close() {
	if g == nil {
		return
	}
	g.cancel()
	g.closeOnce.Do(func() {
		_ = g.conn.Close()
	})
}

// Client represents an RBN telnet client
type Client struct {
	host       string
	port       int
	callsign   string
	name       string
	connected  atomic.Bool
	spotChan   chan *spot.Spot
	skewStore  *skew.Store
	lastLineAt atomic.Int64
	lastSpotAt atomic.Int64
	spotDrops  atomic.Uint64
	keepSSID   bool
	// Client-owned diagnostics survive reconnect generations. Samples are
	// throttled independently per source; counting never depends on logging.
	humanWireTimeRejects ratelimit.Counter

	bufferSize int

	minimalParse bool

	telnetTransport   string
	keepaliveInterval time.Duration
	dial              rbnDialFunc
	loginDelay        time.Duration
	reconnectInitial  time.Duration
	reconnectMax      time.Duration

	// lifecycleMu serializes Start/Stop and active generation replacement.
	// supervisor is the only dial/login/read/retry owner; Stop may only cancel
	// it and close the currently published generation to unblock network I/O.
	lifecycleMu sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	active      *connectionGeneration
	lastHandoff time.Time // Monotonic receipt on the published generation, protected by lifecycleMu.
	started     bool
	stopped     bool
	parentStop  func() bool
	workers     sync.WaitGroup
	stopOnce    sync.Once
	spotsOnce   sync.Once

	// These hooks are configured before Start and owned by the reader. The raw
	// channel remains nonblocking; the reporter must also return promptly.
	rawChan         chan<- RawLine
	rawDropReporter func(line string, receivedAt time.Time)

	badCallReporterMu sync.RWMutex
	badCallReporter   BadCallReporter
}

// RawLine carries the source-reader receipt time across the bounded raw queue.
type RawLine struct {
	Line       string
	ReceivedAt time.Time
}

type spotToken struct {
	raw       string
	clean     string
	start     int
	end       int
	trimStart int
	trimEnd   int
}

var trimPunctuation = [256]bool{
	',': true,
	';': true,
	':': true,
	'!': true,
	'.': true,
}

type errLineTooLong struct {
	length int
}

func (e errLineTooLong) Error() string {
	return "rbn line too long"
}

// Purpose: Tokenize an RBN spot line into position-aware tokens.
// Key aspects: Records raw/clean slices and punctuation-trim indices.
// Upstream: parseSpot for minimal parsing.
// Downstream: None.
func tokenizeSpotLine(line string) []spotToken {
	tokens := make([]spotToken, 0, 16)
	i := 0
	for i < len(line) {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) {
			break
		}
		start := i
		for i < len(line) && line[i] != ' ' && line[i] != '\t' {
			i++
		}
		end := i
		raw := line[start:end]
		trimStart := start
		trimEnd := end
		for trimStart < end && trimPunctuation[line[trimStart]] {
			trimStart++
		}
		for trimEnd > trimStart && trimPunctuation[line[trimEnd-1]] {
			trimEnd--
		}
		clean := line[trimStart:trimEnd]
		tokens = append(tokens, spotToken{
			raw:       raw,
			clean:     clean,
			start:     start,
			end:       end,
			trimStart: trimStart,
			trimEnd:   trimEnd,
		})
	}
	return tokens
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca := a[i]
		cb := b[i]
		if ca == cb {
			continue
		}
		if ca >= 'a' && ca <= 'z' {
			ca -= 'a' - 'A'
		}
		if cb >= 'a' && cb <= 'z' {
			cb -= 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// ConfigureCallCache keeps the RBN startup contract aligned with other sources.
// Key aspects: RBN now uses spot-level DX/spotter normalization caches directly.
// Upstream: Config load or tests.
// Downstream: None.
func ConfigureCallCache(int, time.Duration) {}

// NewClient constructs an RBN telnet client.
// Key aspects: Initializes channels and caches; bufferSize absorbs bursty ingest.
// Upstream: main.go startup.
// Downstream: Client.Connect.
func NewClient(host string, port int, callsign string, name string, skewStore *skew.Store, keepSSID bool, bufferSize int) *Client {
	if bufferSize <= 0 {
		bufferSize = 100 // legacy default; callers should override via config
	}
	return &Client{
		host:                 host,
		port:                 port,
		callsign:             callsign,
		name:                 name,
		spotChan:             make(chan *spot.Spot, bufferSize),
		skewStore:            skewStore,
		keepSSID:             keepSSID,
		bufferSize:           bufferSize,
		humanWireTimeRejects: ratelimit.NewCounter(humanWireTimeRejectLogInterval),
		dial:                 defaultRBNDial,
		loginDelay:           rbnLoginDelay,
		ctx:                  context.Background(),
		cancel:               func() {},
	}
}

// UseMinimalParser enables human comments and a required terminal wire time
// for non-RBN telnet feeds. Mode and report remain optional.
// Key aspects: Extracts DE/DX/frequency and terminal time; mode/report are optional.
// Upstream: main.go for human/relay telnet clients.
// Downstream: parseSpot minimal parsing path.
func (c *Client) UseMinimalParser() {
	if c != nil {
		c.minimalParse = true
	}
}

// SetBadCallReporter installs an optional callback for callsign-validation
// drops. It is safe to call while the read loop is running.
func (c *Client) SetBadCallReporter(reporter BadCallReporter) {
	if c == nil {
		return
	}
	c.badCallReporterMu.Lock()
	c.badCallReporter = reporter
	c.badCallReporterMu.Unlock()
}

// SetTelnetTransport select the telnet transport backend.
// Key aspects: Normalizes values; unrecognized values fall back to native.
// Upstream: Config load or caller setup.
// Downstream: useZiutekTelnet.
func (c *Client) SetTelnetTransport(transport string) {
	if c == nil {
		return
	}
	c.telnetTransport = strings.ToLower(strings.TrimSpace(transport))
}

// SetRawPassthrough install a raw line passthrough channel for minimal parsing.
// Key aspects: Non-blocking delivery to avoid ingest stalls.
// Upstream: main.go wiring for peer/raw feeds.
// Downstream: parseSpot raw line forwarding.
func (c *Client) SetRawPassthrough(ch chan<- RawLine) {
	if c != nil {
		c.rawChan = ch
	}
}

// SetRawPassthroughDropReporter reports full-queue drops without retrying them.
// Configure it before starting the client; the callback must not block.
func (c *Client) SetRawPassthroughDropReporter(fn func(line string, receivedAt time.Time)) {
	if c != nil {
		c.rawDropReporter = fn
	}
}

// EnableKeepalive enables periodic CRLF keepalives for upstream telnet feeds.
// Key aspects: Stores interval for a later keepaliveLoop.
// Upstream: Config load or caller setup.
// Downstream: keepaliveLoop goroutine.
func (c *Client) EnableKeepalive(interval time.Duration) {
	if c == nil {
		return
	}
	if interval <= 0 {
		return
	}
	c.keepaliveInterval = interval
}

// Purpose: Report whether the ziutek telnet backend is selected.
// Key aspects: Case-insensitive check.
// Upstream: Connection setup.
// Downstream: None.
func (c *Client) useZiutekTelnet() bool {
	return strings.EqualFold(c.telnetTransport, "ziutek")
}

// Purpose: Parse a numeric frequency token (kHz).
// Key aspects: Validates against reasonable dial range.
// Upstream: extractCallAndFreq.
// Downstream: strconv.ParseFloat.
func parseFrequencyCandidate(tok string) (float64, bool) {
	if tok == "" {
		return 0, false
	}
	f, err := strconv.ParseFloat(tok, 64)
	if err != nil {
		return 0, false
	}
	if f < minRBNDialFrequencyKHz || f > maxRBNDialFrequencyKHz {
		return 0, false
	}
	return f, true
}

// Purpose: Extract a callsign and frequency from a token like "CALL:freq".
// Key aspects: Uses the raw token to preserve punctuation positions.
// Upstream: Minimal parser in parseSpot.
// Downstream: parseFrequencyCandidate.
func extractCallAndFreq(tok spotToken) (string, float64, bool) {
	if tok.clean == "" {
		return "", 0, false
	}
	raw := tok.raw
	colonIdx := strings.IndexByte(raw, ':')
	if colonIdx == -1 {
		return tok.clean, 0, false
	}
	callPart := strings.TrimSpace(raw[:colonIdx])
	remainder := strings.TrimSpace(strings.Trim(raw[colonIdx+1:], ",;:"))
	freq, ok := parseFrequencyCandidate(remainder)
	return callPart, freq, ok
}

// Connect starts supervision and waits for the first dial result.
// Key aspects: A first-attempt failure terminates this lifecycle; after a
// successful first dial, mid-stream failures continue to reconnect.
// Upstream: main.go startup.
// Downstream: start, connectionSupervisor goroutine.
func (c *Client) Connect() error {
	return c.start(context.Background(), false, true)
}

// ConnectWithInitialRetry starts supervision even when the first dial fails.
// Key aspects: Returns the first error to the caller while bounded background
// retry continues until a connection succeeds or Stop signals shutdown.
// Upstream: cluster startup for enabled RBN feeds.
// Downstream: start, connectionSupervisor goroutine.
func (c *Client) ConnectWithInitialRetry() error {
	return c.start(context.Background(), true, true)
}

// Start begins cancellable connection supervision without waiting for a dial.
// Initial and mid-stream failures retry until ctx is canceled or Stop is
// called. Canceling ctx has the same joined-shutdown semantics as Stop.
func (c *Client) Start(ctx context.Context) error {
	return c.start(ctx, true, false)
}

var errClientAlreadyStarted = errors.New("RBN client already started")

func (c *Client) start(parent context.Context, retryInitial, waitFirst bool) error {
	if c == nil {
		return errors.New("nil RBN client")
	}
	if parent == nil {
		return errors.New("nil RBN client context")
	}

	var first chan error
	if waitFirst {
		first = make(chan error, 1)
	}

	c.lifecycleMu.Lock()
	if c.stopped {
		c.lifecycleMu.Unlock()
		return context.Canceled
	}
	if c.started {
		c.lifecycleMu.Unlock()
		return errClientAlreadyStarted
	}
	clientCtx, cancel := context.WithCancel(parent)
	retainCancel := false
	defer func() {
		if !retainCancel {
			cancel()
		}
	}()
	c.ctx, c.cancel = clientCtx, cancel
	retainCancel = true
	c.started = true
	c.workers.Add(1)
	c.parentStop = context.AfterFunc(parent, c.Stop)
	c.lifecycleMu.Unlock()

	go c.connectionSupervisor(clientCtx, retryInitial, first)
	if first == nil {
		return nil
	}
	return <-first
}

func defaultRBNDial(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 2 * time.Minute, // OS-level keepalive to detect silent mid-path drops
	}
	return dialer.DialContext(ctx, network, addr)
}

// dialGeneration builds but does not publish one complete connection
// generation. The caller either installs it atomically or closes it.
func (c *Client) dialGeneration(ctx context.Context) (*connectionGeneration, error) {
	addr := net.JoinHostPort(c.host, fmt.Sprintf("%d", c.port))
	log.Printf("%s: connecting to %s...", c.displayName(), addr)

	dial := c.dial
	if dial == nil {
		dial = defaultRBNDial
	}
	conn, err := dial(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s: %w", c.displayName(), err)
	}
	if err := ctx.Err(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	readerConn := conn
	writerConn := conn
	if c.useZiutekTelnet() {
		tconn, err := ztelnet.NewConn(conn)
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("failed to wrap telnet connection for %s: %w", c.displayName(), err)
		}
		readerConn = tconn
		writerConn = tconn
	}

	genCtx, cancel := context.WithCancel(ctx)
	retainCancel := false
	defer func() {
		if !retainCancel {
			cancel()
		}
	}()
	gen := &connectionGeneration{
		conn:    conn,
		reader:  bufio.NewReader(readerConn),
		writer:  bufio.NewWriter(writerConn),
		ctx:     genCtx,
		cancel:  cancel,
		failure: make(chan error, 1),
	}
	retainCancel = true
	return gen, nil
}

// connectionSupervisor is the sole owner of dial, login, read, retry, and
// generation replacement. That serialization prevents overlapping readers and
// gives Stop one bounded goroutine tree to join.
func (c *Client) connectionSupervisor(ctx context.Context, retryInitial bool, first chan<- error) {
	defer c.workers.Done()
	firstAttempt := true
	retryAttempt := 0
	for {
		gen, err := c.dialGeneration(ctx)
		if err == nil {
			err = c.installGeneration(gen)
		}
		if firstAttempt && first != nil {
			first <- err
			close(first)
		}
		if err != nil {
			if c.isShutdown() || (firstAttempt && !retryInitial) {
				return
			}
			delay := c.retryDelay(retryAttempt)
			log.Printf("%s: connection failed: %v (retry in %s)", c.displayName(), err, delay)
			if !c.waitRetry(ctx, delay) {
				return
			}
			retryAttempt++
			firstAttempt = false
			continue
		}

		firstAttempt = false
		retryAttempt = 0
		log.Printf("%s: connection established", c.displayName())
		err = c.serveGeneration(gen)
		c.retireGeneration(gen)
		if c.isShutdown() {
			return
		}
		delay := c.retryDelay(retryAttempt)
		log.Printf("%s: connection lost: %v (retry in %s)", c.displayName(), err, delay)
		if !c.waitRetry(ctx, delay) {
			return
		}
		retryAttempt++
	}
}

func (c *Client) installGeneration(gen *connectionGeneration) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.stopped || c.ctx.Err() != nil {
		gen.close()
		return context.Canceled
	}
	// The old reader has exited before the supervisor installs a replacement.
	// Publish the replacement and clear the old receipt in one critical section.
	c.lastHandoff = time.Time{}
	c.active = gen
	c.connected.Store(true)
	return nil
}

func (c *Client) handleLogin(gen *connectionGeneration) error {
	delay := c.loginDelay
	if delay <= 0 {
		delay = rbnLoginDelay
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-gen.ctx.Done():
		return gen.ctx.Err()
	case <-timer.C:
	}
	if c.name != "" {
		log.Printf("Logging in to %s as %s", c.name, c.callsign)
	} else {
		log.Printf("Logging in to RBN as %s", c.callsign)
	}
	// Use CRLF for telnet-style compatibility with RBN servers.
	return c.writeStringLine(gen, c.callsign+"\r\n")
}

// readLineBounded reads a single line with a hard cap to avoid unbounded buffers.
// It discards overlong lines and returns errLineTooLong so callers can continue safely.
func readLineBounded(reader *bufio.Reader, maxLen int) (string, error) {
	if reader == nil {
		return "", io.EOF
	}
	if maxLen <= 0 {
		maxLen = rbnMaxLineLength
	}
	buf := make([]byte, 0, maxLen)
	for {
		chunk, err := reader.ReadSlice('\n')
		if err == nil {
			if len(buf)+len(chunk) > maxLen {
				return "", errLineTooLong{length: len(buf) + len(chunk)}
			}
			buf = append(buf, chunk...)
			return string(buf), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(buf)+len(chunk) > maxLen {
				if discardErr := discardLineRemainder(reader); discardErr != nil {
					return "", discardErr
				}
				return "", errLineTooLong{length: len(buf) + len(chunk)}
			}
			buf = append(buf, chunk...)
			continue
		}
		return "", err
	}
}

func discardLineRemainder(reader *bufio.Reader) error {
	if reader == nil {
		return io.EOF
	}
	for {
		_, err := reader.ReadSlice('\n')
		if err == nil {
			return nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return err
	}
}

func (c *Client) serveGeneration(gen *connectionGeneration) (err error) {
	// Guard the ingest goroutine so malformed input cannot crash the process.
	defer func() {
		if r := recover(); r != nil {
			log.Printf("%s: panic in read loop: %v\n%s", c.displayName(), r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	if err := c.handleLogin(gen); err != nil {
		return fmt.Errorf("login write failed: %w", err)
	}
	if c.keepaliveInterval > 0 {
		gen.workers.Add(1)
		go c.keepaliveLoop(gen)
	}

	for {
		if err := gen.conn.SetReadDeadline(time.Now().UTC().Add(5 * time.Minute)); err != nil {
			return err
		}
		line, readErr := readLineBounded(gen.reader, rbnMaxLineLength)
		if readErr != nil {
			var tooLong errLineTooLong
			if errors.As(readErr, &tooLong) {
				log.Printf("%s: dropping overlong line (%d bytes)", c.displayName(), tooLong.length)
				continue
			}
			select {
			case failure := <-gen.failure:
				return failure
			default:
				return readErr
			}
		}

		now := time.Now().UTC()
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		c.lastLineAt.Store(now.UnixNano())
		if strings.HasPrefix(line, "DX de") {
			c.parseSpotAt(line, now)
			continue
		}
		if c.minimalParse && c.rawChan != nil {
			select {
			case c.rawChan <- RawLine{Line: line, ReceivedAt: now}:
			default:
				if c.rawDropReporter != nil {
					c.rawDropReporter(line, now)
				}
			}
		}
	}
}

// Purpose: Normalize the spotter callsign while preserving SSIDs.
// Key aspects: Leaves SSID in place so dedup/history keep per-skimmer identity.
// Upstream: parseSpot.
// Downstream: spot.NormalizeCallsign.
func (c *Client) normalizeSpotter(raw string) string {
	return spot.NormalizeCallsign(raw)
}

const rbnMaxFutureSkew = 2 * time.Minute

// Purpose: Parse RBN HHMMZ timestamps into full UTC times.
// Key aspects: Uses today's UTC date; clamps future times beyond a small skew.
// Upstream: parseSpot.
// Downstream: time.Date, time.Now.
func parseTimeFromRBN(timeStr string) time.Time {
	return parseTimeFromRBNAt(timeStr, time.Now().UTC())
}

func parseTimeFromRBNAt(timeStr string, now time.Time) time.Time {
	at, _ := parseRBNObservationAt(timeStr, now)
	return at
}

// Keep the display clock and its origin together. A fallback can equal a
// legitimate minute timestamp, so comparing the returned time to now cannot
// establish that the sender supplied it.
func parseRBNObservationAt(timeStr string, now time.Time) (time.Time, bool) {
	// timeStr format is "HHMMZ" e.g. "0531Z"
	if len(timeStr) != 5 || !strings.HasSuffix(timeStr, "Z") {
		// Invalid format, return current time as fallback
		log.Printf("Warning: Invalid RBN time format: %s", timeStr)
		return now, false
	}

	// Extract hour and minute
	hourStr := timeStr[0:2]
	minStr := timeStr[2:4]

	hour, err1 := strconv.Atoi(hourStr)
	min, err2 := strconv.Atoi(minStr)

	if err1 != nil || err2 != nil || hour < 0 || hour > 23 || min < 0 || min > 59 {
		log.Printf("Warning: Failed to parse RBN time: %s", timeStr)
		return now, false
	}

	// Construct timestamp with parsed HH:MM and today's date.
	// Set seconds to 0 since RBN doesn't provide seconds.
	year, month, day := now.Date()
	spotTime := time.Date(year, month, day, hour, min, 0, 0, time.UTC)

	if spotTime.After(now.Add(rbnMaxFutureSkew)) {
		return now, false
	}

	return spotTime, true
}

// Purpose: Build a comment string from unconsumed tokens.
// Key aspects: Human input retains raw token barriers; legacy RBN uses cleaned parts.
// Upstream: parseSpot minimal parsing.
// Downstream: None.
func buildComment(tokens []spotToken, consumed []bool, preserveSource bool) string {
	if len(tokens) == 0 || len(consumed) == 0 {
		return ""
	}
	totalLen := 0
	count := 0
	for i, tok := range tokens {
		if consumed[i] {
			continue
		}
		text := tok.clean
		if preserveSource {
			text = tok.raw
		}
		if text == "" {
			continue
		}
		if count > 0 {
			totalLen++
		}
		totalLen += len(text)
		count++
	}
	if count == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(totalLen)
	written := 0
	for i, tok := range tokens {
		text := tok.clean
		if preserveSource {
			text = tok.raw
		}
		if consumed[i] || text == "" {
			continue
		}
		if written > 0 {
			_ = b.WriteByte(' ')
		}
		_, _ = b.WriteString(text)
		written++
	}
	return b.String()
}

func stripRBNSpeedCQComment(mode, comment string) string {
	// Purpose: Remove speed-only payloads after the RBN spot class is consumed.
	// Key aspects: Exact 2-token speed match, digit-only speed, mode-specific unit gating.
	// Upstream: parseSpot (RBN path only).
	// Downstream: Spot.Comment assignment and fixed-width output formatting.
	if comment == "" || mode == "" {
		return comment
	}
	fields := strings.Fields(comment)
	if len(fields) != 2 && len(fields) != 3 {
		return comment
	}
	if !strutil.IsAllDigitsASCII(fields[0]) {
		return comment
	}
	if len(fields) == 3 && !strings.EqualFold(fields[2], "CQ") {
		return comment
	}
	if strings.EqualFold(mode, "CW") && strings.EqualFold(fields[1], "WPM") {
		return ""
	}
	if strings.EqualFold(mode, "RTTY") && strings.EqualFold(fields[1], "BPS") {
		return ""
	}
	return comment
}

func hasRBNWPM(tokens []spotToken, consumed []bool) bool {
	embeddedWPM := false
	for i := range tokens {
		if consumed[i] {
			continue
		}
		// The canonical parser trims outer whitespace before it trims token
		// punctuation. Mirror that order conservatively for the trace gate;
		// raw tokens alone still decide whether a speed pair is recognized.
		clean := strings.Trim(strings.TrimSpace(tokens[i].clean), ",;:!.")
		if equalFoldASCII(clean, "WPM") {
			return true
		}
		// The canonical parser can peel HHMMZ from the beginning of a token
		// before classifying its remainder. This only enables cleanup tracing;
		// speed pairs are still recognized from the original raw tokens.
		if len(clean) > 5 && (clean[4] == 'Z' || clean[4] == 'z') &&
			strutil.IsAllDigitsASCII(clean[:4]) && equalFoldASCII(strings.TrimSpace(clean[5:]), "WPM") {
			return true
		}
		for start := 0; start+3 <= len(clean); start++ {
			if (clean[start] == 'W' || clean[start] == 'w') && equalFoldASCII(clean[start:start+3], "WPM") {
				embeddedWPM = true
				break
			}
		}
	}
	if embeddedWPM {
		// Unicode uppercase can change byte widths while the canonical
		// scanner retains source offsets. Its WPM match can then land inside
		// a longer word; trace only this unusual combination conservatively.
		for i := range tokens {
			if consumed[i] {
				continue
			}
			for j := 0; j < len(tokens[i].clean); j++ {
				if tokens[i].clean[j] >= 0x80 {
					return true
				}
			}
		}
	}
	return false
}

// rbnCWDisplayProjection recognizes pairs from original tokens, while using
// the canonical parse's cleanup decisions for every other token. The trace
// offsets refer to the compact comment built from the unconsumed clean tokens.
// The scanner's line limit bounds the transient projection and speed labels.
func rbnCWDisplayProjection(tokens []spotToken, consumed []bool, trace []spot.CommentDisplayToken) (string, []string, bool) {
	projectionConsumed := append([]bool(nil), consumed...)
	var speeds []string
	for i := 0; i+1 < len(tokens); i++ {
		if projectionConsumed[i] || projectionConsumed[i+1] || !equalFoldASCII(tokens[i+1].raw, "WPM") || !strutil.IsAllDigitsASCII(tokens[i].raw) {
			continue
		}
		value, err := strconv.Atoi(tokens[i].raw)
		if err != nil || value > 200 {
			continue
		}
		speeds = append(speeds, strings.Clone(tokens[i].raw)+" WPM")
		projectionConsumed[i], projectionConsumed[i+1] = true, true
		i++
	}
	var parts []string
	var offset, traceIndex, count int
	for i, token := range tokens {
		if consumed[i] || token.clean == "" {
			continue
		}
		if count > 0 {
			offset++
		}
		start := offset
		offset += len(token.clean)
		count++
		// The parser may trim a whole whitespace-only token at the ends of
		// the assembled comment. All other tokens map by their byte offsets.
		if traceIndex >= len(trace) || trace[traceIndex].Start < start || trace[traceIndex].Start >= offset {
			continue
		}
		decision := trace[traceIndex]
		traceIndex++
		if projectionConsumed[i] || decision.Removed {
			continue
		}
		if !decision.TimePeeled && decision.Start == start && decision.End == offset {
			parts = append(parts, token.raw)
			continue
		}
		// Only bytes excluded by canonical outer trimming or the peeled time
		// prefix are removed. Punctuation outside the clean token remains
		// ordinary source text, including punctuation around a time prefix.
		cleanStart := token.trimStart - token.start
		cleanEnd := token.trimEnd - token.start
		visibleStart := cleanStart + decision.Start - start
		visibleEnd := cleanStart + decision.End - start
		prefix, suffix := token.raw[:cleanStart], token.raw[cleanEnd:]
		if decision.TimePeeled {
			timeStart := cleanStart + decision.TimeStart - start
			timeEnd := cleanStart + decision.TimeEnd - start
			parts = append(parts, prefix+token.raw[visibleStart:timeStart]+decision.TimeRemainder+token.raw[timeEnd:visibleEnd]+suffix)
		} else {
			parts = append(parts, prefix+token.raw[visibleStart:visibleEnd]+suffix)
		}
	}
	return strings.Join(parts, " "), speeds, true
}

func consumeRBNSpotClass(tokens []spotToken, consumed []bool) (SpotClass, bool) {
	for idx := 0; idx < len(tokens); idx++ {
		if consumed[idx] {
			continue
		}
		clean := tokens[idx].clean
		switch {
		case equalFoldASCII(clean, "CQ"):
			consumed[idx] = true
			return SpotClassCQ, true
		case equalFoldASCII(clean, "DX"):
			consumed[idx] = true
			return SpotClassDX, true
		case equalFoldASCII(clean, "BEACON"):
			consumed[idx] = true
			return SpotClassBeacon, true
		case equalFoldASCII(clean, "NCDXF"):
			next := nextUnconsumedCleanToken(tokens, consumed, idx+1)
			if next >= 0 && equalFoldASCII(tokens[next].clean, "B") {
				consumed[idx] = true
				consumed[next] = true
				return SpotClassNCDXFB, true
			}
		}
	}
	return SpotClassUnknown, false
}

func nextUnconsumedCleanToken(tokens []spotToken, consumed []bool, start int) int {
	for idx := start; idx < len(tokens); idx++ {
		if consumed[idx] || tokens[idx].clean == "" {
			continue
		}
		return idx
	}
	return -1
}

// Purpose: Parse a DX line into a canonical Spot.
// Key aspects: Extracts DE/DX/freq/time locally and delegates comment parsing.
// Upstream: readLoop for RBN/minimal feeds.
// Downstream: spot.ParseHumanSpotComment, spot.ParseSpotComment, skew.ApplyCorrection.
// parseSpot converts a DX cluster-style telnet line into a canonical Spot.
// Human wire time belongs to the final raw field, never to comment metadata.
// RBN retains its legacy mode/report/time cleanup and speed projection.
// Minimal-parse/human feeds may continue without an explicit mode; RBN skimmer
// feeds require one at ingest.
func (c *Client) parseSpot(line string) {
	c.parseSpotAt(line, time.Now().UTC())
}

func (c *Client) parseSpotAt(line string, receivedAt time.Time) {
	// The reader calls this synchronously for each complete DX line. Reserve
	// order before parsing so other feeds cannot overtake us during parsing.
	var receipt uint64
	if !c.minimalParse {
		receipt = spot.NextModeReceipt()
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	tokens := tokenizeSpotLine(line)
	if len(tokens) < 3 {
		return
	}
	if !equalFoldASCII(tokens[0].clean, "DX") || !equalFoldASCII(tokens[1].clean, "DE") {
		return
	}
	consumed := make([]bool, len(tokens))
	consumed[0], consumed[1] = true, true

	deCallRaw, freqFromCall, freqOK := extractCallAndFreq(tokens[2])
	if strings.TrimSpace(deCallRaw) == "" {
		c.reportBadCall("DE", "missing_callsign", deCallRaw, deCallRaw, "", "")
		log.Printf("RBN spot missing spotter callsign: %s", line)
		return
	}
	consumed[2] = true
	deCall := c.normalizeSpotter(deCallRaw)

	freq := freqFromCall
	hasFreq := freqOK

	var dxCall string

	for idx := 3; idx < len(tokens); idx++ {
		tok := tokens[idx]
		clean := tok.clean
		if clean == "" {
			// A punctuation-only human token still interrupts shorthand
			// adjacency. Let the human parser own its later text cleanup.
			if !c.minimalParse {
				consumed[idx] = true
			}
			continue
		}
		if !hasFreq {
			if f, ok := parseFrequencyCandidate(clean); ok {
				freq = f
				hasFreq = true
				consumed[idx] = true
				continue
			}
		}

		if hasFreq && dxCall == "" && spot.IsValidCallsign(clean) {
			dxCall = spot.NormalizeSpotDXCallsign(clean)
			consumed[idx] = true
			continue
		}
	}

	if !hasFreq {
		log.Printf("RBN spot missing numeric frequency: %s", line)
		return
	}
	if dxCall == "" {
		c.reportBadCall("DX", "no_valid_dx", "", deCall, "", "")
		return
	}
	var humanWireTime string
	if c.minimalParse {
		var ok bool
		humanWireTime, ok = consumeHumanWireTime(tokens, consumed)
		if !ok {
			c.reportHumanWireTimeReject(line)
			return
		}
	}

	var spotClass SpotClass
	if !c.minimalParse {
		class, hasClass := consumeRBNSpotClass(tokens, consumed)
		if !hasClass || !class.Accepted() {
			return
		}
		spotClass = class
	}

	commentInput := buildComment(tokens, consumed, c.minimalParse)
	var parsed spot.CommentParseResult
	var displayTrace []spot.CommentDisplayToken
	if c.minimalParse {
		parsed = spot.ParseHumanSpotComment(commentInput, freq)
	} else if hasRBNWPM(tokens, consumed) {
		parsed, displayTrace = spot.ParseSpotCommentWithDisplayTrace(commentInput, freq)
	} else {
		parsed = spot.ParseSpotComment(commentInput, freq)
	}
	mode := parsed.Mode
	if !spot.IsValidNormalizedCallsign(dxCall) {
		c.reportBadCall("DX", "invalid_callsign", dxCall, deCall, dxCall, mode)
		return
	}
	if !spot.IsValidNormalizedCallsign(deCall) {
		c.reportBadCall("DE", "invalid_callsign", deCallRaw, deCallRaw, dxCall, mode)
		return
	}
	if !c.minimalParse && strings.TrimSpace(mode) == "" {
		return
	}

	comment := parsed.Comment
	if !c.minimalParse {
		comment = stripRBNSpeedCQComment(mode, comment)
	}
	report := parsed.Report
	hasReport := parsed.HasReport

	if !c.minimalParse && !hasReport {
		return
	}
	if !c.minimalParse && hasReport && report == 0 {
		return
	}

	rawFreq := freq
	if !c.minimalParse {
		freq = skew.ApplyCorrection(c.skewStore, deCallRaw, freq)
	}

	s := spot.NewSpotNormalized(dxCall, deCall, freq, mode)
	if !c.minimalParse && (mode == "CW" || mode == "RTTY") {
		s.RBNReceivedAt = receivedAt
	}
	if spotClass == SpotClassCQ && mode == "CW" {
		s.RBNCQReceivedAt = receivedAt
		s.RBNCQRawKHz = rawFreq
	}
	if mode != "" {
		s.ModeProvenance = spot.ModeProvenanceCommentExplicit
	}
	if c.minimalParse {
		s.Time = parseTimeFromRBN(humanWireTime)
	} else if parsed.TimeToken != "" {
		var original bool
		s.Time, original = parseRBNObservationAt(parsed.TimeToken, time.Now().UTC())
		// Display tolerates small future skew. Mode evidence must have
		// already occurred at receipt, even if processing was delayed.
		if original && !s.Time.After(receivedAt) {
			s.ModeReceipt = receipt
		}
	}
	if hasReport {
		s.Report = report
		s.HasReport = true
	}
	if comment != "" {
		s.Comment = comment
	}
	if !c.minimalParse && mode == "CW" && displayTrace != nil {
		s.CWDisplayComment, s.CWSpeeds, s.CWDisplayAvailable = rbnCWDisplayProjection(tokens, consumed, displayTrace)
	}
	s.Events = parsed.Events
	s.IsHuman = c.minimalParse
	if c.minimalParse {
		s.SourceType = spot.SourceUpstream
		if strings.TrimSpace(c.name) != "" {
			s.SourceNode = c.name
		}
	} else {
		switch s.Mode {
		case "FT8":
			s.SourceType = spot.SourceFT8
		case "FT4":
			s.SourceType = spot.SourceFT4
		default:
			s.SourceType = spot.SourceRBN
		}
		if c.port == 7001 {
			s.SourceNode = "RBN-DIGITAL"
		} else {
			s.SourceNode = "RBN"
		}
	}

	if spotClass.IsBeacon() {
		s.BeaconSourceClass = true
		if spotClass == SpotClassNCDXFB {
			s.BeaconComment = spot.BeaconCommentNCDXF
		}
	}
	s.RefreshBeaconFlag()

	c.lastSpotAt.Store(time.Now().UTC().UnixNano())
	select {
	case c.spotChan <- s:
		if !c.minimalParse {
			// The send has already succeeded. Capture its time before waiting
			// for observers, and leave the queue independent of the lifecycle lock.
			handoff := time.Now()
			c.lifecycleMu.Lock()
			// The sole reader publishes before its generation can be replaced.
			// Stop may already have disconnected it while the send was in flight.
			if c.connected.Load() {
				c.lastHandoff = handoff
			}
			c.lifecycleMu.Unlock()
		}
	default:
		c.spotDrops.Add(1)
		log.Printf("%s: Spot channel full (capacity=%d), dropping spot", c.displayName(), cap(c.spotChan))
	}
}

// GetSpotChannel exposes the output spot channel.
// Key aspects: Read-only channel for downstream consumers.
// Upstream: main.go pipeline wiring.
// Downstream: None.
func (c *Client) GetSpotChannel() <-chan *spot.Spot {
	return c.spotChan
}

// IsConnected reports whether the client is connected.
// Key aspects: Tracks connection state via a boolean flag.
// Upstream: Diagnostics/health checks.
// Downstream: None.
func (c *Client) IsConnected() bool {
	if c == nil {
		return false
	}
	return c.connected.Load()
}

// HealthSnapshot reports recent activity and queue state for diagnostics.
type HealthSnapshot struct {
	Connected            bool
	LastLineAt           time.Time
	LastSpotAt           time.Time
	LastHandoffAt        time.Time // Successful enqueue on the currently connected RBN session.
	HandoffSampledAt     time.Time // Local observation of connection and handoff, with monotonic time.
	SpotQueueLen         int
	SpotQueueCap         int
	SpotDrops            uint64
	HumanWireTimeRejects uint64
}

// HealthSnapshot provides a consistent ingest health snapshot.
// Key aspects: Reads the RBN connection and its handoff timestamp together; other diagnostics use atomics.
// Upstream: ingest health monitor.
// Downstream: None.
func (c *Client) HealthSnapshot() HealthSnapshot {
	if c == nil {
		return HealthSnapshot{}
	}
	snap := HealthSnapshot{
		SpotQueueLen:         len(c.spotChan),
		SpotQueueCap:         cap(c.spotChan),
		SpotDrops:            c.spotDrops.Load(),
		HumanWireTimeRejects: c.humanWireTimeRejects.Total(),
	}
	if c.minimalParse {
		snap.Connected = c.connected.Load()
	} else {
		generation, handoff, sampledAt := c.currentConnectionHandoff()
		snap.Connected = generation != nil
		snap.LastHandoffAt = handoff
		snap.HandoffSampledAt = sampledAt
	}
	if ns := c.lastLineAt.Load(); ns > 0 {
		snap.LastLineAt = time.Unix(0, ns)
	}
	if ns := c.lastSpotAt.Load(); ns > 0 {
		snap.LastSpotAt = time.Unix(0, ns)
	}
	return snap
}

// currentConnectionHandoff samples the generation, published receipt and
// observation time under one lock. Keep monotonic time for the elapsed-age
// check, including when Stop has disconnected a still-published generation.
func (c *Client) currentConnectionHandoff() (*connectionGeneration, time.Time, time.Time) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	sampledAt := time.Now()
	if !c.connected.Load() {
		return nil, time.Time{}, sampledAt
	}
	return c.active, c.lastHandoff, sampledAt
}

func (c *Client) reportBadCall(role, reason, call, deCall, dxCall, mode string) {
	if c == nil {
		return
	}
	c.badCallReporterMu.RLock()
	reporter := c.badCallReporter
	c.badCallReporterMu.RUnlock()
	if reporter == nil {
		return
	}
	reporter(c.badCallSource(), role, reason, call, deCall, dxCall, mode, "source_parser")
}

func (c *Client) badCallSource() string {
	if c == nil {
		return "RBN"
	}
	if source := strings.TrimSpace(c.name); source != "" {
		return source
	}
	if c.minimalParse {
		return string(spot.SourceUpstream)
	}
	if c.port == 7001 {
		return "RBN-DIGITAL"
	}
	return "RBN"
}

// Stop cancels and joins the complete client goroutine tree.
// The spot channel closes only after the supervisor and every generation
// worker have stopped, so downstream range loops never race a producer.
// Upstream: main.go shutdown.
// Downstream: active generation close, worker join, spot channel close.
func (c *Client) Stop() {
	if c == nil {
		return
	}
	log.Printf("Stopping %s client...", c.displayName())
	c.stopOnce.Do(func() {
		c.lifecycleMu.Lock()
		c.stopped = true
		c.cancel()
		parentStop := c.parentStop
		active := c.active
		c.connected.Store(false)
		c.lifecycleMu.Unlock()

		if parentStop != nil {
			parentStop()
		}
		if active != nil {
			active.close()
		}
		c.workers.Wait()
		c.spotsOnce.Do(func() {
			close(c.spotChan)
		})
	})
}

// Purpose: Report whether shutdown has been signaled.
// Key aspects: Non-blocking channel check.
// Upstream: readLoop, connectionSupervisor, requestReconnect.
// Downstream: None.
func (c *Client) isShutdown() bool {
	return c == nil || c.ctx.Err() != nil
}

func (c *Client) retireGeneration(gen *connectionGeneration) {
	if gen == nil {
		return
	}
	gen.close()
	gen.workers.Wait()

	c.lifecycleMu.Lock()
	if c.active == gen {
		c.active = nil
		c.connected.Store(false)
	}
	c.lifecycleMu.Unlock()
}

func (c *Client) waitRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// retryDelay returns deterministic endpoint/attempt jitter while preserving
// hard configured bounds. Determinism avoids synchronized reconnect storms
// without adding shared RNG state or making shutdown tests probabilistic.
func (c *Client) retryDelay(attempt int) time.Duration {
	initial := c.reconnectInitial
	if initial <= 0 {
		initial = rbnReconnectInitial
	}
	maximum := c.reconnectMax
	if maximum <= 0 {
		maximum = rbnReconnectMax
	}
	if initial > maximum {
		initial = maximum
	}
	if initial == maximum {
		return initial
	}

	base := initial
	for i := 0; i < attempt && base < maximum; i++ {
		if base > maximum/2 {
			base = maximum
			break
		}
		base *= 2
	}
	window := base / 5
	low := base
	if base == maximum && window > 0 {
		low = maximum - window
	} else if remaining := maximum - base; window > remaining {
		window = remaining
	}
	if window <= 0 {
		return base
	}
	hash := uint64(1469598103934665603)
	for _, b := range []byte(c.Endpoint()) {
		hash ^= uint64(b)
		hash *= 1099511628211
	}
	hash ^= uint64(attempt + 1)
	hash *= 1099511628211
	return low + time.Duration(hash%uint64(window)) + 1
}

// Purpose: Return a human-friendly name for logging.
// Key aspects: Uses configured name or port-based defaults.
// Upstream: Logging in multiple client methods.
// Downstream: None.
func (c *Client) displayName() string {
	if c.name != "" {
		return c.name
	}
	if c.port == 7001 {
		return "RBN Digital"
	}
	return "RBN"
}

func (c *Client) Endpoint() string {
	if c == nil {
		return ""
	}
	return net.JoinHostPort(c.host, fmt.Sprintf("%d", c.port))
}

// keepaliveLoop belongs to one generation. A failed write closes only that
// generation, which unblocks its supervisor-owned reader and starts retry.
func (c *Client) keepaliveLoop(gen *connectionGeneration) {
	defer gen.workers.Done()
	ticker := time.NewTicker(c.keepaliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-gen.ctx.Done():
			return
		case <-ticker.C:
			if err := c.writeStringLine(gen, "\r\n"); err != nil {
				log.Printf("%s: keepalive write failed: %v", c.displayName(), err)
				select {
				case gen.failure <- err:
				default:
				}
				gen.close()
				return
			}
		}
	}
}

func (c *Client) writeStringLine(gen *connectionGeneration, line string) error {
	if c == nil || gen == nil {
		return errors.New("nil RBN client")
	}
	gen.writeMu.Lock()
	defer gen.writeMu.Unlock()
	if gen.conn == nil || gen.writer == nil {
		return errors.New("RBN connection not initialized")
	}
	if err := gen.conn.SetWriteDeadline(time.Now().UTC().Add(rbnWriteDeadline)); err != nil {
		return err
	}
	defer func() {
		if err := gen.conn.SetWriteDeadline(time.Time{}); err != nil && gen.ctx.Err() == nil {
			log.Printf("%s: failed to clear write deadline: %v", c.displayName(), err)
		}
	}()
	if _, err := gen.writer.WriteString(line); err != nil {
		return err
	}
	return gen.writer.Flush()
}
