// File role: Zero-allocation band, DX callsign, and physical skimmer-family
// identity normalizers for the behavioral classifier hot path.
// Crawler notes: Start here when auditing skimmer-family parity with
// internal/correctionflow.CWReceiverFamily or zero-alloc guarantees.
// Related tests: internal/bandmapclean/identity_test.go.
package bandmapclean

const (
	maxDXCallBytes      = 16
	maxSkimmerRawBytes  = 64
	minCallsignLength   = 3
	maxCallsignLength   = 15
	maxCanonicalBands   = 20
	maxBandModeSlots    = maxCanonicalBands * 2
	fnvOffset64         = 14695981039346656037
	fnvPrime64          = 1099511628211
	invalidSkimmerHash  = 0
)

var canonicalBandNames = [maxCanonicalBands]string{
	"2200m", "630m", "160m", "80m", "60m",
	"40m", "30m", "20m", "17m", "15m",
	"12m", "10m", "6m", "4m", "2m",
	"1.25m", "70cm", "33cm", "23cm", "13cm",
}

// lookupBandID maps a band token to its fixed [0..maxCanonicalBands-1] index
// without allocating. Matches canonical names case-insensitively with optional
// surrounding ASCII whitespace.
func lookupBandID(raw string) (uint8, bool) {
	s := trimASCIIWhitespace(raw)
	if len(s) == 0 || len(s) > 8 {
		return 0, false
	}
	var buf [8]byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[i] = c
	}
	n := len(s)
	for id, name := range canonicalBandNames {
		if len(name) != n {
			continue
		}
		match := true
		for i := 0; i < n; i++ {
			if buf[i] != name[i] {
				match = false
				break
			}
		}
		if match {
			return uint8(id), true
		}
	}
	return 0, false
}

// encodeDXCall normalizes an uppercase ASCII DX callsign into a fixed 16-byte
// value key without allocating. Empty or >16-byte inputs are rejected rather
// than truncated so distinct callsigns can never collide.
func encodeDXCall(raw string) ([maxDXCallBytes]byte, uint8, bool) {
	var out [maxDXCallBytes]byte
	s := trimASCIIWhitespace(raw)
	if len(s) == 0 || len(s) > maxDXCallBytes {
		return out, 0, false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c <= ' ' || c > '~' {
			return out, 0, false
		}
		out[i] = c
	}
	return out, uint8(len(s)), true
}

// SkimmerFamilyHash hashes the physical base-station identity of a skimmer
// without allocating. Returns 0 for empty, invalid, or >64-byte inputs.
func SkimmerFamilyHash(raw string) uint64 {
	return skimmerFamilyHash(raw)
}

// NormalizeSkimmerFamily returns the canonical physical base-station callsign
// for a skimmer, matching internal/correctionflow.CWReceiverFamily.
func NormalizeSkimmerFamily(raw string) (string, bool) {
	var buf [maxSkimmerRawBytes]byte
	n, ok := normalizeSkimmerFamilyBytes(raw, &buf)
	if !ok || n == 0 {
		return "", false
	}
	return string(buf[:n]), true
}

// skimmerFamilyHash hashes the physical base-station identity of a skimmer
// without allocating. It mirrors internal/correctionflow.CWReceiverFamily
// (which normalizes via spot.NormalizeCallsign, cuts at the first '-', validates
// the callsign, and selects the base segment on slash calls via
// spot.CorrectionFamilyKeyPair). Returns 0 for empty, invalid, or >64-byte inputs.
func skimmerFamilyHash(raw string) uint64 {
	var buf [maxSkimmerRawBytes]byte
	n, ok := normalizeSkimmerFamilyBytes(raw, &buf)
	if !ok || n == 0 {
		return invalidSkimmerHash
	}
	return hashBytesNonZero(buf[:n])
}

// normalizeSkimmerFamilyBytes writes the canonical physical skimmer base call
// into dst and returns its length. Matches correctionflow.CWReceiverFamily.
func normalizeSkimmerFamilyBytes(raw string, dst *[maxSkimmerRawBytes]byte) (int, bool) {
	if len(raw) == 0 || len(raw) > maxSkimmerRawBytes {
		return 0, false
	}
	// Step 1: spot.NormalizeCallsign(raw)
	//   strutil.NormalizeUpper -> ReplaceAll(".", "/") -> TrimSuffix("/") -> TrimSpace -> strip one portableSuffix
	s := trimASCIIWhitespace(raw)
	if len(s) == 0 || len(s) > maxSkimmerRawBytes {
		return 0, false
	}
	var work [maxSkimmerRawBytes]byte
	n := len(s)
	for i := 0; i < n; i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		} else if c == '.' {
			c = '/'
		}
		work[i] = c
	}
	if n > 0 && work[n-1] == '/' {
		n--
	}
	start, end := trimASCIIWhitespaceBounds(work[:n])
	n = copy(work[:], work[start:end])
	n = stripOnePortableSuffix(work[:n])

	// Step 2: strings.Cut(..., "-") — keep segment before first '-'
	for i := 0; i < n; i++ {
		if work[i] == '-' {
			n = i
			break
		}
	}
	// Step 3: spot.IsValidNormalizedCallsign(key)
	if !isValidNormalizedCallsignBytes(work[:n]) {
		return 0, false
	}

	// Step 4: If no '/', key is already the physical family.
	hasSlash := false
	for i := 0; i < n; i++ {
		if work[i] == '/' {
			hasSlash = true
			break
		}
	}
	if !hasSlash {
		copy(dst[:], work[:n])
		return n, true
	}

	// Step 5: Mirror spot.CorrectionFamilyKeyPair(key) -> base segment selection.
	var segStart [16]int
	var segEnd [16]int
	segCount := 0
	i := 0
	for i <= n && segCount < len(segStart) {
		j := i
		for j < n && work[j] != '/' {
			j++
		}
		ts, te := trimASCIIWhitespaceBounds(work[i:j])
		if te > ts {
			segStart[segCount] = i + ts
			segEnd[segCount] = i + te
			segCount++
		}
		i = j + 1
	}
	if segCount == 0 {
		return 0, false
	}
	bestIdx := 0
	if segCount > 1 {
		bestScore := segmentScore(work[segStart[0]:segEnd[0]])
		for k := 1; k < segCount; k++ {
			cur := work[segStart[k]:segEnd[k]]
			best := work[segStart[bestIdx]:segEnd[bestIdx]]
			score := segmentScore(cur)
			if score > bestScore {
				bestIdx = k
				bestScore = score
				continue
			}
			if score < bestScore {
				continue
			}
			if len(cur) > len(best) {
				bestIdx = k
				continue
			}
			if len(cur) < len(best) {
				continue
			}
			if bytesLess(cur, best) {
				bestIdx = k
			}
		}
	}
	chosen := work[segStart[bestIdx]:segEnd[bestIdx]]
	copy(dst[:], chosen)
	return len(chosen), true
}

func stripOnePortableSuffix(b []byte) int {
	n := len(b)
	if n >= 4 && b[n-4] == '/' && b[n-3] == 'Q' && b[n-2] == 'R' && b[n-1] == 'P' {
		return n - 4
	}
	if n >= 3 && b[n-3] == '/' && b[n-2] == 'M' && b[n-1] == 'M' {
		return n - 3
	}
	if n >= 3 && b[n-3] == '/' && b[n-2] == 'A' && b[n-1] == 'M' {
		return n - 3
	}
	if n >= 2 && b[n-2] == '/' && b[n-1] == 'M' {
		return n - 2
	}
	if n >= 2 && b[n-2] == '/' && b[n-1] == 'P' {
		return n - 2
	}
	return n
}

// isValidNormalizedCallsignBytes mirrors spot.validateNormalizedCallsign:
// len in [3..15], regex ^[A-Z0-9]+(?:[/-][A-Z0-9#]+)*$, and at least one
// callsign identity segment (<=2 leading letters, >=1 digit, >=1 letter after digit).
func isValidNormalizedCallsignBytes(b []byte) bool {
	n := len(b)
	if n < minCallsignLength || n > maxCallsignLength {
		return false
	}
	// First segment: [A-Z0-9]+
	if !isASCIIUpperAlnum(b[0]) {
		return false
	}
	inSep := false
	seenSep := false
	for i := 0; i < n; i++ {
		c := b[i]
		if c == '/' || c == '-' {
			if inSep || i == n-1 {
				return false
			}
			inSep = true
			seenSep = true
			continue
		}
		if isASCIIUpperAlnum(c) || (seenSep && c == '#') {
			inSep = false
			continue
		}
		return false
	}
	if inSep {
		return false
	}
	// hasCallsignIdentitySegment
	leadingLetters := 0
	sawDigit := false
	sawLetterAfterDigit := false
	for i := 0; i <= n; i++ {
		if i == n || b[i] == '/' || b[i] == '-' {
			if sawDigit && sawLetterAfterDigit && leadingLetters <= 2 {
				return true
			}
			leadingLetters = 0
			sawDigit = false
			sawLetterAfterDigit = false
			continue
		}
		ch := b[i]
		if ch >= '0' && ch <= '9' {
			sawDigit = true
			continue
		}
		if ch >= 'A' && ch <= 'Z' {
			if sawDigit {
				sawLetterAfterDigit = true
			} else {
				leadingLetters++
			}
		}
	}
	return false
}

func segmentScore(seg []byte) int {
	if len(seg) == 0 {
		return -1000
	}
	score := 0
	if isValidNormalizedCallsignBytes(seg) {
		score += 100
	}
	hasAlpha := false
	hasDigit := false
	onlyDigits := true
	for _, ch := range seg {
		if ch >= 'A' && ch <= 'Z' {
			hasAlpha = true
			onlyDigits = false
			continue
		}
		if ch >= '0' && ch <= '9' {
			hasDigit = true
			continue
		}
		onlyDigits = false
	}
	if hasAlpha && hasDigit {
		score += 40
	}
	if len(seg) >= 4 {
		score += 20
	}
	if onlyDigits {
		score -= 50
	}
	score += len(seg)
	return score
}

func isASCIIUpperAlnum(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func bytesLess(a, b []byte) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return len(a) < len(b)
}

func trimASCIIWhitespace(s string) string {
	start := 0
	end := len(s)
	for start < end && isASCIIWhitespace(s[start]) {
		start++
	}
	for end > start && isASCIIWhitespace(s[end-1]) {
		end--
	}
	return s[start:end]
}

func trimASCIIWhitespaceBounds(b []byte) (int, int) {
	start := 0
	end := len(b)
	for start < end && isASCIIWhitespace(b[start]) {
		start++
	}
	for end > start && isASCIIWhitespace(b[end-1]) {
		end--
	}
	return start, end
}

func isASCIIWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

func hashBytesNonZero(b []byte) uint64 {
	h := uint64(fnvOffset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= fnvPrime64
	}
	if h == 0 {
		return 1
	}
	return h
}
