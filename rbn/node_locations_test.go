package rbn

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"dxcluster/internal/rbnlocation"
)

func nodeFixture(t testing.TB) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/node_locations.html")
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestRBNNodeLocationParser(t *testing.T) {
	body := nodeFixture(t)
	got, err := parseNodeLocations(t.Context(), body)
	want := map[string]string{
		"KM3T-1": "FN42ET", "KM3T-2": "FN31PR", "KM3T": "FN20", "KM3T/P": "FM19",
		"DG6FL": "JN49DW", "DL9NDV-RP": "JO31AB", "EA8/KM3T-123456": "IL38BP",
	}
	if err != nil || !maps.Equal(got.Nodes, want) || got.UnkeyedRows != 0 {
		t.Fatalf("parsed %+v, error %v; want %v", got, err, want)
	}
	firstClosedRow := bytes.Index(body, []byte("</tr>")) + len("</tr>")
	got, err = parseNodeLocations(t.Context(), body[:firstClosedRow])
	if err != nil || !maps.Equal(got.Nodes, map[string]string{"KM3T-1": "FN42ET"}) {
		t.Fatalf("closed partial listing = %+v, %v", got, err)
	}
	for name, input := range map[string][]byte{
		"empty":           nil,
		"open row":        body[:firstClosedRow-2],
		"open next tag":   append(bytes.Clone(body[:firstClosedRow]), []byte("<tr")...),
		"open comment":    append(bytes.Clone(body[:firstClosedRow]), []byte("<!--")...),
		"open anchor":     bytes.Replace(body, []byte("KM3T-1 </a>"), []byte("KM3T-1 "), 1),
		"missing cell":    bytes.Replace(body, []byte("<td>5</td>"), nil, 1),
		"link mismatch":   bytes.Replace(body, []byte("c=KM3T-1"), []byte("c=KM3T-5"), 1),
		"unlinked label":  bytes.Replace(body, []byte("KM3T-1 </a>"), []byte("</a> KM3T-1"), 1),
		"split label":     bytes.Replace(body, []byte("KM3T-1 </a>"), []byte("KM3<br>T-1 </a>"), 1),
		"ambiguous query": bytes.Replace(body, []byte("c=KM3T-1"), []byte("c=KM3T-1&c=KM3T-2"), 1),
		"row limit":       bytes.Repeat([]byte(nodeTestRow("KM3T", "FN20")), rbnlocation.MaxNodes+1),
	} {
		t.Run(name, func(t *testing.T) {
			if result, err := parseNodeLocations(t.Context(), input); err == nil || result.Nodes != nil {
				t.Fatalf("accepted invalid listing: %+v, %v", result, err)
			}
		})
	}
}

func TestRBNNodeLocationQuarantinesGridMarkup(t *testing.T) {
	body := bytes.Replace(nodeFixture(t), []byte("JN49dw"), []byte("JN49<br>dw"), 1)
	got, err := parseNodeLocations(t.Context(), body)
	if grid, quarantined := got.Nodes["DG6FL"]; err != nil || !quarantined || grid != "" || got.Nodes["KM3T-1"] != "FN42ET" {
		t.Fatalf("split locator must be quarantined without affecting other rows: %+v, %v", got, err)
	}
}

func nodeTestRow(call, grid string) string {
	return fmt.Sprintf(`<tr><td><a href="/dxsd1.php?f=0&c=%s&t=de">%s</a></td><td></td><td>%s</td><td></td><td></td><td></td><td></td><td></td><td></td></tr>`, call, call, grid)
}

func TestRBNNodeLocationDuplicates(t *testing.T) {
	for _, tt := range []struct {
		name, first, second, want string
	}{
		{"case-equivalent", "JN49dw", "JN49DW", "JN49DW"},
		{"conflict", "JN49DW", "JN49DX", ""},
		{"conflict reversed", "JN49DX", "JN49DW", ""},
		{"invalid then valid", "bad", "JN49DW", ""},
		{"valid then invalid", "JN49DW", "bad", ""},
		{"invalid empty", "", "JN49DW", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := nodeTestRow("dg6fl", tt.first) + nodeTestRow("DG6FL", tt.second) + nodeTestRow("KM3T", "FN20")
			result, err := parseNodeLocations(t.Context(), []byte(body))
			if err != nil || !maps.Equal(result.Nodes, map[string]string{"DG6FL": tt.want, "KM3T": "FN20"}) {
				t.Fatalf("parsed %+v, %v", result, err)
			}
		})
	}
	if _, err := parseNodeLocations(t.Context(), []byte(nodeTestRow("KM3T", "ZZ00"))); err == nil {
		t.Fatal("accepted a listing with only an invalid grid")
	}
	fragment := nodeTestRow("KM3T-1-%23", "FN20")
	fragment = strings.Replace(fragment, ">KM3T-1-%23</", ">KM3T-1-#</", 1)
	result, err := parseNodeLocations(t.Context(), []byte(fragment+nodeTestRow("KM3T", "FN20")))
	if err != nil || result.UnkeyedRows != 1 || len(result.Nodes) != 1 {
		t.Fatalf("wire marker in published key was not rejected: %+v, %v", result, err)
	}
}

func TestRBNNodeLocationHTTP(t *testing.T) {
	fixture := nodeFixture(t)
	compressed := func(extra int) []byte {
		var buf bytes.Buffer
		z := gzip.NewWriter(&buf)
		_, _ = z.Write(fixture)
		_, _ = z.Write(bytes.Repeat([]byte{' '}, nodeLocationMaxBody-len(fixture)+extra))
		_ = z.Close()
		return buf.Bytes()
	}
	exact, oversized := compressed(0), compressed(1)
	var redirected atomic.Int32
	for _, name := range []string{"valid", "exact gzip cap", "over gzip cap", "bad gzip trailer", "short HTTP", "partial", "range on 200", "redirect", "wrong media"} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/target" {
					redirected.Add(1)
				}
				if r.Header.Get("User-Agent") != "GoCluster/test (RBN node directory)" || r.Header.Get("Accept") != "text/html" {
					t.Error("unexpected request headers")
				}
				w.Header().Set("Content-Type", "text/html; charset=UTF-8")
				switch name {
				case "exact gzip cap", "over gzip cap", "bad gzip trailer":
					w.Header().Set("Content-Encoding", "gzip")
					body := exact
					switch name {
					case "over gzip cap":
						body = oversized
					case "bad gzip trailer":
						body = exact[:len(exact)-4]
					}
					_, _ = w.Write(body)
					return
				case "short HTTP":
					w.Header().Set("Content-Length", fmt.Sprint(len(fixture)+10))
				case "partial":
					w.WriteHeader(http.StatusPartialContent)
				case "range on 200":
					w.Header().Set("Content-Range", "bytes 0-10/100")
				case "redirect":
					http.Redirect(w, r, "/target", http.StatusFound)
					return
				case "wrong media":
					w.Header().Set("Content-Type", "text/plain")
				}
				_, _ = w.Write(fixture)
			}))
			defer server.Close()
			got, err := FetchNodeLocations(t.Context(), server.URL, "test")
			if name == "valid" || name == "exact gzip cap" {
				if err != nil || got.Nodes["DG6FL"] != "JN49DW" {
					t.Fatalf("valid fetch: %+v, %v", got, err)
				}
			} else if err == nil || got.Nodes != nil {
				t.Fatalf("accepted invalid response: %+v, %v", got, err)
			}
		})
	}
	if got := redirected.Load(); got != 0 {
		t.Fatalf("redirect destination received %d requests", got)
	}
}

func FuzzParseRBNNodeLocations(f *testing.F) {
	f.Add(nodeFixture(f))
	f.Add([]byte("<tr><td>"))
	f.Fuzz(func(t *testing.T, input []byte) {
		got, err := parseNodeLocations(context.Background(), input)
		if err != nil {
			if got.Nodes != nil {
				t.Fatal("rejection exposed partial results")
			}
			return
		}
		usable := 0
		for call, grid := range got.Nodes {
			if !rbnlocation.ValidCall(call) || (grid != "" && !rbnlocation.ValidGrid(grid)) {
				t.Fatalf("invalid canonical result %q = %q", call, grid)
			}
			if grid != "" {
				usable++
			}
		}
		if usable == 0 || len(got.Nodes)+got.UnkeyedRows > rbnlocation.MaxNodes {
			t.Fatalf("invalid result count: %d usable in %d keys", usable, len(got.Nodes))
		}
	})
}
