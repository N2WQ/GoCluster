package main

import (
	"database/sql"
	"database/sql/driver"
	"testing"

	"dxcluster/internal/testsupport"
)

func loaderFixture() testsupport.LoaderFixture {
	return testsupport.LoaderFixture{
		Query: "FROM decisions WHERE distance > 0 AND distance <= 3",
		Columns: []string{"id", "subject", "winner", "distance", "winner_confidence", "winner_support", "subject_support", "total_reporters",
			"min_reports", "min_advantage", "min_confidence", "decision", "reason"},
		Good: []driver.Value{int64(1), " good ", " w1xyz ", int64(1), int64(55), int64(3), int64(1), int64(4),
			int64(3), int64(1), int64(60), "applied", ""},
		BadScan: []driver.Value{int64(2), "BAD", "W1XYZ", int64(1), int64(55), "bad-support", int64(1), int64(4),
			int64(3), int64(1), int64(60), "applied", ""},
	}
}

func TestThresholdLoaderNextAndCloseFailuresRetireRows(t *testing.T) {
	loaderFixture().CheckFailures(t, func(t *testing.T, db *sql.DB) error {
		rows, err := loadAllDecisions(db)
		if rows != nil {
			t.Fatalf("partial result on failure: %+v err=%v", rows, err)
		}
		return err
	}, "iterate threshold decisions", "scan threshold decision", "close threshold rows", "bad-support")
}

func TestThresholdLoaderFaultConnectorPositiveControl(t *testing.T) {
	db := loaderFixture().Open(t)
	rows, err := loadAllDecisions(db)
	want := decisionRecord{id: 1, subject: "GOOD", winner: "W1XYZ", distance: 1, winnerConfidence: 55,
		winnerSupport: 3, subjectSupport: 1, totalReporters: 4, minReports: 3, minAdvantage: 1, minConfidence: 60,
		decision: sql.NullString{String: "applied", Valid: true}}
	if err != nil || len(rows) != 1 || rows[0] != want {
		t.Fatalf("connector positive witness: %+v err=%v", rows, err)
	}
}
