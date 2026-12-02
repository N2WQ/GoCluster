package cluster

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
	"unsafe"

	"dxcluster/internal/testsupport"
	"dxcluster/pathreliability"
	"dxcluster/spot"
	"dxcluster/strutil"
)

func TestLiveGridPrecisionPreservesH3Geometry(t *testing.T) {
	requirePathReportH3Mappings(t)
	for _, tc := range []struct{ input, want string }{
		{"FN42", "FN42"}, {"FN42A", "FN42A"}, {"FN42ZZ", "FN42ZZ"}, {"fn42ab", "FN42AB"},
		{" kn15kv90 ", "KN15KV"}, {"KN15KV90ax", "KN15KV"}, {"KN15KV00aa", "KN15KV"},
		{"FN42ABgarbage/\xff☁", "FN42AB"}, {"FN42ZZ90", ""}, {"FN42Aé90", ""},
		{"FN42 A90", ""}, {"FN42AB90", "FN42AB"}, {"", ""},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got := strutil.LimitNormalizedMaidenheadGrid(strutil.NormalizeUpper(tc.input))
			if got != tc.want {
				t.Fatalf("limited locator = %q, want %q", got, tc.want)
			}
			lat, lon, valid := pathreliability.GridCenterLatLon(tc.input)
			if gotLat, gotLon, gotValid := pathreliability.GridCenterLatLon(got); lat != gotLat || lon != gotLon || valid != gotValid {
				t.Fatalf("locator center changed: %v %v %t -> %v %v %t", lat, lon, valid, gotLat, gotLon, gotValid)
			}
			for _, encode := range []func(string) pathreliability.CellID{pathreliability.EncodeCell, pathreliability.EncodeCoarseCell} {
				before := encode(tc.input)
				if after := encode(got); before != after || (valid && after == pathreliability.InvalidCell) {
					t.Fatalf("encoded cell changed or unavailable: %v -> %v", before, after)
				}
			}
		})
	}
}

func TestPathGridLookupHydrationAndCounts(t *testing.T) {
	requirePathReportH3Mappings(t)
	lookup := new(pathGridLookup)
	a := spotWithPathGrids("FN42ab", " em12aa ")
	b := spotWithPathGrids("FN42AB", "EM12AA")
	legacy := spotWithPathGrids("FN42AB12", "?")
	reference := spotWithPathGrids("FN42AB", "EM12AA")
	fine := hydratePathCellsUncached(&reference, false)
	both := hydratePathCellsUncached(&reference, true)
	if both.dxFine == 0 || both.deFine == 0 || both.dxCoarse == 0 || both.deCoarse == 0 {
		t.Fatalf("cache fixture failed to map both endpoints: %+v", both)
	}
	if got := lookup.hydrateFine(&a); got != fine {
		t.Fatalf("normalized fine cells = %+v, want %+v", got, fine)
	}
	entry := lookup.slots[pathGridSlotIndex(pathGridKey("FN42AB"))]
	if entry.key != pathGridKey("FN42AB") || entry.fine != fine.dxFine || entry.coarse != 0 {
		t.Fatalf("fine-only hydration populated the wrong slot: %+v", entry)
	}
	if got := lookup.counts(); got != (pathGridLookupCounts{misses: 2}) {
		t.Fatalf("fresh fine requests = %+v", got)
	}
	if got := lookup.hydrateBoth(&b); got != both {
		t.Fatalf("second spot cells = %+v, want %+v", got, both)
	}
	if got := lookup.hydrateBoth(&b); got != both {
		t.Fatalf("resident spot cells = %+v, want %+v", got, both)
	}
	if got := lookup.counts(); got != (pathGridLookupCounts{hits: 2, misses: 4}) {
		t.Fatalf("mixed-resolution and sidecar counts = %+v", got)
	}
	if got := lookup.hydrateBoth(&a); got != both {
		t.Fatalf("first spot's coarse cells = %+v, want %+v", got, both)
	}
	legacyReference := spotWithPathGrids("FN42AB12", "?")
	if got, want := lookup.hydrateBoth(&legacy), hydratePathCellsUncached(&legacyReference, true); got != want || want.dxFine == 0 || want.deFine != 0 {
		t.Fatalf("bypassed legacy and invalid inputs = %+v, want %+v", got, want)
	}
	if got := lookup.counts(); got != (pathGridLookupCounts{hits: 4, misses: 4, bypasses: 4}) {
		t.Fatalf("final counts = %+v", got)
	}
	if allocs := testing.AllocsPerRun(100, func() { lookup.cell("FN42AB", false) }); allocs != 0 {
		t.Fatalf("warm hit allocated %.2f objects per lookup", allocs)
	}
}

func TestPathGridLookupPrecisionAndChurn(t *testing.T) {
	requirePathReportH3Mappings(t)
	lookup := new(pathGridLookup)
	// These points share a grid square. Find a subsquare whose fine ID on
	// this backend distinguishes it from the four-character square center.
	var square, sub string
	for i := 0; i < 18*18*100 && sub == ""; i++ {
		square = pathGridTestLocator(i * 24 * 24)[:4]
		wantSquare := pathreliability.EncodeCell(square)
		for _, corner := range []string{"AA", "AX", "XA", "XX"} {
			grid := square + corner
			if id := pathreliability.EncodeCell(grid); id != 0 && wantSquare != 0 && id != wantSquare {
				sub = grid
				break
			}
		}
	}
	if sub == "" || pathGridKey(square) == pathGridKey(sub) {
		t.Fatal("four- and six-character precision fixture did not distinguish keys and cell IDs")
	}
	for _, grid := range []string{square, sub, square, sub} {
		if got, want := lookup.cell(grid, false), pathreliability.EncodeCell(grid); got != want {
			t.Fatalf("fine %s = %d, want %d", grid, got, want)
		}
	}

	if runtime.GOARCH == "amd64" && unsafe.Sizeof(lookup.slots) != pathGridLookupSlots*16 {
		t.Fatalf("slot backing bytes = %d, want %d", unsafe.Sizeof(lookup.slots), pathGridLookupSlots*16)
	}
	resident := make(map[uint64]bool)
	for i := range pathGridLookupSlots + 1024 {
		grid := pathGridTestLocator(i)
		want := pathreliability.EncodeCoarseCell(grid)
		if got := lookup.cell(grid, true); want == 0 || got != want {
			t.Fatalf("coarse %s = %d, want nonzero %d", grid, got, want)
		}
	}
	for index, entry := range lookup.slots {
		if entry.key == 0 {
			continue
		}
		if resident[entry.key] || pathGridSlotIndex(entry.key) != index || (entry.fine == 0 && entry.coarse == 0) {
			t.Fatalf("invalid resident at %d: %+v", index, entry)
		}
		resident[entry.key] = true
	}
	if len(resident) == 0 || len(resident) > pathGridLookupSlots {
		t.Fatalf("resident keys = %d for %d slots", len(resident), pathGridLookupSlots)
	}
}

func TestPathGridLookupConcurrent(t *testing.T) {
	requirePathReportH3Mappings(t)
	const grid = "FN42AB"
	const calls = 512
	lookup := new(pathGridLookup)
	fine, coarse := pathreliability.EncodeCell(grid), pathreliability.EncodeCoarseCell(grid)
	if fine == 0 || coarse == 0 {
		t.Fatal("concurrent fixture needs two valid IDs")
	}
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i, want := range []pathreliability.CellID{fine, coarse} {
		workers.Go(func() {
			<-start
			for range calls {
				if got := lookup.cell(grid, i == 1); got != want {
					t.Errorf("resolution %d = %d, want %d", i, got, want)
					return
				}
			}
		})
	}
	close(start)
	workers.Wait()
	if got := lookup.counts(); got != (pathGridLookupCounts{hits: 2*calls - 2, misses: 2}) {
		t.Fatalf("concurrent resolution counts = %+v", got)
	}
	key := pathGridKey(grid)
	index := pathGridSlotIndex(key)
	if got := lookup.slots[index]; got != (pathGridSlot{key: key, fine: fine, coarse: coarse}) {
		t.Fatalf("same-key writes did not merge: %+v", got)
	}

	collision := ""
	var otherFine pathreliability.CellID
	for i := range 18 * 18 * 100 * 24 * 24 {
		other := pathGridTestLocator(i)
		if other != grid && pathGridSlotIndex(pathGridKey(other)) == index {
			if id := pathreliability.EncodeCell(other); id != fine && id != 0 {
				collision = other
				otherFine = id
				break
			}
		}
	}
	if collision == "" {
		t.Fatal("no distinguishable colliding grid")
	}
	start = make(chan struct{})
	for i, other := range []string{grid, collision} {
		want := []pathreliability.CellID{fine, otherFine}[i]
		workers.Go(func() {
			<-start
			for range calls {
				if got := lookup.cell(other, false); got != want {
					t.Errorf("colliding grid = %d, want %d", got, want)
					return
				}
			}
		})
	}
	close(start)
	workers.Wait()
	counts := lookup.counts()
	if counts.hits+counts.misses != 4*calls || counts.misses < 3 || counts.bypasses != 0 {
		t.Fatalf("colliding request counts = %+v", counts)
	}
	got := lookup.slots[index]
	wantGrid := pathGridSlot{key: key, fine: fine}
	wantCollision := pathGridSlot{key: pathGridKey(collision), fine: otherFine}
	if got != wantGrid && got != wantCollision {
		t.Fatalf("colliding slot retained mixed identities: %+v", got)
	}
}

func TestPathGridLookupColdMapping(t *testing.T) {
	const childEnv = "GOCLUSTER_PATH_GRID_LOOKUP_COLD_CHILD"
	const marker = "cold H3 lookup control completed"
	const grid = "FN42AB"
	if dir := os.Getenv(childEnv); dir != "" {
		lookup := new(pathGridLookup)
		index := pathGridSlotIndex(pathGridKey(grid))
		if got := lookup.cell(grid, false); got != 0 {
			t.Fatalf("first lookup already has a mapper: %d", got)
		}
		if got := lookup.slots[index]; got != (pathGridSlot{}) {
			t.Fatalf("lookup installed an unavailable result: %+v", got)
		}
		if err := pathreliability.InitRequiredH3Mappings(dir); err != nil {
			t.Fatal(err)
		}
		fine := pathreliability.EncodeCell(grid)
		if got := lookup.cell(grid, false); got != fine || fine == 0 {
			t.Fatalf("lookup after H3 installation = %d, want nonzero %d", got, fine)
		}
		if want := pathreliability.EncodeCoarseCell(grid); want != 0 {
			t.Fatalf("fixture retained the omitted coarse ID: %d", want)
		}
		if got := lookup.cell(grid, true); got != 0 {
			t.Fatalf("lookup found a coarse ID absent from the mapping: %d", got)
		}
		if got, want := lookup.slots[index], (pathGridSlot{key: pathGridKey(grid), fine: fine}); got != want {
			t.Fatalf("missing coarse ID modified the fine slot: %+v, want %+v", got, want)
		}
		if got := lookup.cell(grid, false); got != fine {
			t.Fatalf("fine value after coarse miss = %d, want %d", got, fine)
		}
		if got := lookup.counts(); got != (pathGridLookupCounts{hits: 1, misses: 3}) {
			t.Fatalf("cold, missing coarse, and warm counts = %+v", got)
		}
		t.Log(marker)
		return
	}

	requirePathReportH3Mappings(t)
	coarse := pathreliability.EncodeCoarseCell(grid)
	if coarse == 0 {
		t.Fatal("fixture requires a coarse ID to omit")
	}
	source := testsupport.H3TableDir(t)
	dir := t.TempDir()
	for _, name := range []string{"res1.bin", "res2.bin"} {
		data, err := os.ReadFile(filepath.Join(source, name))
		if err != nil {
			t.Fatal(err)
		}
		if name == "res1.bin" {
			offset := (int(coarse) - 1) * 8
			clear(data[offset : offset+8])
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestPathGridLookupColdMapping$", "-test.v")
	cmd.Env = append(os.Environ(), childEnv+"="+dir)
	out, err := cmd.CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte(marker)) {
		t.Fatalf("cold lookup subprocess: %v\n%s", err, out)
	}
}

func pathGridTestLocator(i int) string {
	var key [6]byte
	for j, base := range []int{24, 24, 10, 10, 18, 18} {
		offset := byte('A')
		if base == 10 {
			offset = '0'
		}
		key[5-j] = offset + byte(i%base)
		i /= base
	}
	return string(key[:])
}

func spotWithPathGrids(dx, de string) spot.Spot {
	return spot.Spot{DXMetadata: spot.CallMetadata{Grid: dx}, DEMetadata: spot.CallMetadata{Grid: de}}
}

// This is the pre-cache spot hydration sequence, calling the original
// encoders directly. Callers use fresh spots so both paths do the same work.
func hydratePathCellsUncached(s *spot.Spot, coarse bool) spotPathCells {
	s.EnsureNormalized()
	if s.DXCellID == 0 {
		s.DXCellID = uint16(pathreliability.EncodeCell(s.DXGridNorm))
	}
	if s.DECellID == 0 {
		s.DECellID = uint16(pathreliability.EncodeCell(s.DEGridNorm))
	}
	if coarse {
		if s.DXCoarseCellID == 0 {
			s.DXCoarseCellID = uint16(pathreliability.EncodeCoarseCell(s.DXGridNorm))
		}
		if s.DECoarseCellID == 0 {
			s.DECoarseCellID = uint16(pathreliability.EncodeCoarseCell(s.DEGridNorm))
		}
	}
	return spotPathCells{
		dxFine: pathreliability.CellID(s.DXCellID), deFine: pathreliability.CellID(s.DECellID),
		dxCoarse: pathreliability.CellID(s.DXCoarseCellID), deCoarse: pathreliability.CellID(s.DECoarseCellID),
	}
}

func pathGridBenchmarkDigestStep(digest uint64, cells spotPathCells) uint64 {
	packed := uint64(cells.dxFine) | uint64(cells.deFine)<<16 | uint64(cells.dxCoarse)<<32 | uint64(cells.deCoarse)<<48
	return digest*1099511628211 ^ packed
}

func pathGridBenchmarkResolve(lookup *pathGridLookup, dx, de string, coarse bool) spotPathCells {
	// Ingest already normalizes these grids. Each timed operation starts
	// with cold spot-owned IDs, without copying synchronization fields.
	s := spot.Spot{DXGridNorm: dx, DEGridNorm: de}
	if lookup == nil {
		return hydratePathCellsUncached(&s, coarse)
	}
	if coarse {
		return lookup.hydrateBoth(&s)
	}
	return lookup.hydrateFine(&s)
}

func BenchmarkPathGridLookup(b *testing.B) {
	requirePathReportH3Mappings(b)
	const sampleSize = 8192
	type endpoints struct{ dx, de string }
	var inputs [sampleSize]endpoints
	var expected [sampleSize]spotPathCells
	// Repeat a geographically spread working set with intermittent fresh
	// endpoints. The live qualification measures the admitted traffic mix.
	locator := func(index int) string {
		return pathGridTestLocator(index * 104729 % (18 * 18 * 100 * 24 * 24))
	}
	for i := range inputs {
		dx := locator((i*173 + i/32) % 1024)
		de := locator((i*199 + i/11) % 256)
		if i%16 == 0 {
			dx = locator(4096 + i)
		}
		if i%32 == 1 {
			dx = dx[:4]
		}
		if i%256 == 0 {
			de += "12"
		}
		inputs[i] = endpoints{dx: dx, de: de}
		expected[i] = pathGridBenchmarkResolve(nil, dx, de, i&1 != 0)
	}
	for _, mode := range []string{"Uncached", "Cached"} {
		b.Run(mode, func(b *testing.B) {
			var lookup *pathGridLookup
			if mode == "Cached" {
				lookup = new(pathGridLookup)
			}
			for i, input := range inputs {
				if got := pathGridBenchmarkResolve(lookup, input.dx, input.de, i&1 != 0); got != expected[i] {
					b.Fatalf("%s input %d = %+v, want %+v", mode, i, got, expected[i])
				}
			}
			var workers sync.WaitGroup
			var result, want [2]uint64
			for worker := range len(want) {
				start, end := b.N*worker/len(want), b.N*(worker+1)/len(want)
				for i := start; i < end; i++ {
					want[worker] = pathGridBenchmarkDigestStep(want[worker], expected[i%len(expected)])
				}
			}
			b.ResetTimer()
			for worker := range len(result) {
				workers.Go(func() {
					var checksum uint64
					start, end := b.N*worker/len(result), b.N*(worker+1)/len(result)
					for i := start; i < end; i++ {
						at := i % len(inputs)
						input := inputs[at]
						cells := pathGridBenchmarkResolve(lookup, input.dx, input.de, at&1 != 0)
						checksum = pathGridBenchmarkDigestStep(checksum, cells)
					}
					result[worker] = checksum
				})
			}
			workers.Wait()
			b.StopTimer()
			if result != want {
				b.Fatalf("%s timed worker results %x, want %x", mode, result, want)
			}
		})
	}
}
