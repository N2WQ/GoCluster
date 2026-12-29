// File role: Decides when two peer deliveries are the same spot. Flood control
// lets such copies share one charge, so any difference must stay visible here.
package peer

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/zeebo/xxh3"

	"dxcluster/spot"
)

// peerContentSeed changes on every start, which makes it impractical to prepare
// spots that share a fingerprint. A collision only saves a charge.
var peerContentSeed = rand.Uint64() //nolint:gosec // hash seed, not a secret

// peerSpotContent fingerprints the spotter as sent, with SSID and skimmer marker,
// the normalized DX call, the time stamp, the frequency to 10 Hz and the comment
// without outer spaces, which DXSpider removes. The frame type, hop, origin node
// and spotter address differ by route and are left out. Each text has its own
// digest, so moving characters between fields changes the result.
func peerSpotContent(original *Frame, local *spot.Spot, stamp time.Time) xxh3.Uint128 {
	var parts [64]byte
	spotter := xxh3.HashString128Seed(original.Fields[5], peerContentSeed)
	dx := xxh3.HashString128Seed(local.DXCall, peerContentSeed)
	comment := xxh3.HashString128Seed(strings.Trim(original.Fields[4], " "), peerContentSeed)
	binary.LittleEndian.PutUint64(parts[0:], spotter.Hi)
	binary.LittleEndian.PutUint64(parts[8:], spotter.Lo)
	binary.LittleEndian.PutUint64(parts[16:], comment.Hi)
	binary.LittleEndian.PutUint64(parts[24:], comment.Lo)
	binary.LittleEndian.PutUint64(parts[32:], dx.Hi)
	binary.LittleEndian.PutUint64(parts[40:], dx.Lo)
	binary.LittleEndian.PutUint64(parts[48:], uint64(stamp.Unix()))
	binary.LittleEndian.PutUint64(parts[56:], uint64(math.Round(local.Frequency*100)))
	return xxh3.Hash128Seed(parts[:], peerContentSeed)
}
