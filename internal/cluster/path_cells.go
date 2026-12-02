// File role: Hydrates per-spot H3 path cells for the output and PSKReporter
// path-only ingest paths before they update path reliability state.
// Crawler notes: Start here when path metrics and predictor updates appear to
// duplicate grid-to-H3 work or when spot-owned path cell cache behavior changes.
// Related docs: pathreliability/README.md, docs/decisions/ADR-0146-h3-path-cell-duplicate-work-removal.md.
// Related tests: internal/cluster/path_cells_test.go, internal/cluster/path_report_metrics_test.go.
package cluster

import (
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

type spotPathCells struct {
	dxFine   pathreliability.CellID
	deFine   pathreliability.CellID
	dxCoarse pathreliability.CellID
	deCoarse pathreliability.CellID
}

// hydrateSpotFinePathCells preserves the existing output-pipeline contract that
// fine path cells are available on fanout spots when path prediction is enabled.
func hydrateSpotFinePathCells(s *spot.Spot) spotPathCells {
	return spotGridCells.hydrateFine(s)
}

func (lookup *pathGridLookup) hydrateFine(s *spot.Spot) spotPathCells {
	if s == nil {
		return spotPathCells{}
	}
	s.EnsureNormalized()
	if s.DXCellID == 0 {
		s.DXCellID = uint16(lookup.cell(s.DXGridNorm, false))
	}
	if s.DECellID == 0 {
		s.DECellID = uint16(lookup.cell(s.DEGridNorm, false))
	}
	return spotPathCells{
		dxFine: pathreliability.CellID(s.DXCellID),
		deFine: pathreliability.CellID(s.DECellID),
	}
}

// hydrateSpotPathCells reuses the spot-owned fine and coarse IDs until
// Spot.InvalidateMetadataCache clears them when metadata grids change.
// Zero remains unresolved.
func hydrateSpotPathCells(s *spot.Spot) spotPathCells {
	return spotGridCells.hydrateBoth(s)
}

func (lookup *pathGridLookup) hydrateBoth(s *spot.Spot) spotPathCells {
	cells := lookup.hydrateFine(s)
	if s == nil {
		return cells
	}
	if s.DXCoarseCellID == 0 {
		s.DXCoarseCellID = uint16(lookup.cell(s.DXGridNorm, true))
	}
	if s.DECoarseCellID == 0 {
		s.DECoarseCellID = uint16(lookup.cell(s.DEGridNorm, true))
	}
	cells.dxCoarse = pathreliability.CellID(s.DXCoarseCellID)
	cells.deCoarse = pathreliability.CellID(s.DECoarseCellID)
	return cells
}
