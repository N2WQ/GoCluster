package clublog

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadTokenSelectsClubLogKeyAndValidatesFormat(t *testing.T) {
	const token = "cl_actual-synthetic_1"
	path := filepath.Join(t.TempDir(), ".env")
	for _, tc := range []struct{ value, want string }{
		{token, token},
		{"valid-ipinfo._~-", ""},
		{"cl_disallowed.period", ""},
	} {
		body := "IPINFO_DOWNLOAD_TOKEN=ipinfo._~-\nCLUBLOG_TOKEN_EXTRA=cl_decoy\nCLUBLOG_TOKEN=" + tc.value + "\n"
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := ReadToken(path)
		if got != tc.want || (err == nil) != (tc.want != "") {
			t.Fatalf("Club Log credential admission and selection did not match expectation, err=%v", err)
		}
	}
}
