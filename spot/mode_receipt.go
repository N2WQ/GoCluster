// File role: Give simultaneous RBN and PSKReporter observations a common
// receipt order before any asynchronous work.
package spot

import "sync/atomic"

// Shared across automated readers and reconnects. The network read, not
// worker completion or an equal-resolution wall clock, orders exact ties.
var modeReceiptSequence atomic.Uint64

// NextModeReceipt orders complete incoming reports before dispatch. Readers
// must discard the token if the original observation clock is unreliable.
func NextModeReceipt() uint64 {
	return modeReceiptSequence.Add(1)
}
