package main

import (
	"database/sql"
	"database/sql/driver"
	"testing"

	"dxcluster/internal/testsupport"
)

func loaderFixture() testsupport.LoaderFixture {
	return testsupport.LoaderFixture{
		Query:   "FROM decisions WHERE distance = 3",
		Columns: []string{"subject", "winner", "winner_support", "subject_support", "total_reporters", "winner_confidence", "decision", "reason"},
		Good:    []driver.Value{"GOOD", "W1XYZ", int64(3), int64(1), int64(4), int64(65), "applied", ""},
		BadScan: []driver.Value{"BAD", "W1XYZ", "bad-support", int64(1), int64(4), int64(65), "applied", ""},
	}
}

func TestDistance3LoaderNextAndCloseFailuresRetireRows(t *testing.T) {
	loaderFixture().CheckFailures(t, func(t *testing.T, db *sql.DB) error {
		cases, err := loadDistance3Cases(db)
		if cases != nil {
			t.Fatalf("partial result on failure: %+v err=%v", cases, err)
		}
		return err
	}, "iterate distance-3 decisions", "scan distance-3 decision", "close distance-3 rows", "bad-support")
}

func TestDistance3LoaderFaultConnectorPositiveControl(t *testing.T) {
	db := loaderFixture().Open(t)
	cases, err := loadDistance3Cases(db)
	if err != nil || len(cases) != 1 || cases[0].subject != "GOOD" || cases[0].winnerSupport != 3 || cases[0].decision != (sql.NullString{String: "applied", Valid: true}) {
		t.Fatalf("connector positive witness: %+v err=%v", cases, err)
	}
}
