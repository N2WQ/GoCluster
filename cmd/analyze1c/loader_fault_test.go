package main

import (
	"database/sql"
	"database/sql/driver"
	"testing"

	"dxcluster/internal/testsupport"
)

func loaderFixture() testsupport.LoaderFixture {
	return testsupport.LoaderFixture{
		Query:   "FROM decisions",
		Columns: []string{"distance", "decision", "winner_confidence", "reason"},
		Good:    []driver.Value{int64(1), "APPLIED", int64(40), nil},
		BadScan: []driver.Value{int64(2), "pending", "bad-score", nil},
	}
}

func TestDistanceAnalysisLoaderNextAndCloseFailuresRetireRows(t *testing.T) {
	loaderFixture().CheckFailures(t, func(t *testing.T, db *sql.DB) error {
		a, err := loadDistanceAnalysis(db)
		if a != nil {
			t.Fatalf("partial result on failure: %+v err=%v", a, err)
		}
		return err
	}, "iterate distance summaries", "scan distance-summary row", "close distance-summary rows", "bad-score")
}

func TestDistanceAnalysisLoaderFaultConnectorPositiveControl(t *testing.T) {
	db := loaderFixture().Open(t)
	a, err := loadDistanceAnalysis(db)
	if err != nil || a == nil || a.totalDecisions != 1 || a.appliedCount != 1 || a.rejectedCount != 0 || a.unknownCount != 0 || len(a.byDistance) != 1 || len(a.unknownOutcomes) != 0 {
		t.Fatalf("connector positive witness: %+v err=%v", a, err)
	}
	oneCRequireGroup(t, a, 1, 1, 1, 0, 0, []int{40}, nil)
}
