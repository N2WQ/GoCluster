// File role: Fetches and validates the first-party RBN simple-list fragment.
// A complete row list can cover only part of RBN, so absence isn't deletion.
package rbn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"dxcluster/internal/rbnlocation"
	"golang.org/x/net/html"
)

const (
	// NodeLocationsURL is the row endpoint loaded by RBN's simple node list.
	NodeLocationsURL    = "https://www.reversebeacon.net/cont_includes/status.php?t=skt"
	nodeLocationTimeout = 20 * time.Second
	nodeLocationMaxBody = 1 << 20
)

// FetchNodeLocations makes one bounded attempt. The runtime supplies the fixed
// source URL; an alternate URL lets integration tests use the same HTTP path.
func FetchNodeLocations(ctx context.Context, endpoint, version string) (rbnlocation.Listing, error) {
	ctx, cancel := context.WithTimeout(ctx, nodeLocationTimeout)
	defer cancel()
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: nodeLocationTimeout}).DialContext,
		ForceAttemptHTTP2: true,
		DisableKeepAlives: true,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return rbnlocation.Listing{}, err
	}
	req.Header.Set("User-Agent", "GoCluster/"+version+" (RBN node directory)")
	req.Header.Set("Accept", "text/html")
	resp, err := client.Do(req)
	if err != nil {
		return rbnlocation.Listing{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(resp.Header.Values("Content-Range")) != 0 {
		return rbnlocation.Listing{}, fmt.Errorf("RBN directory expected complete HTTP 200, got %s", resp.Status)
	}
	if media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err != nil || media != "text/html" {
		return rbnlocation.Listing{}, errors.New("RBN directory expected text/html")
	}
	if resp.ContentLength > nodeLocationMaxBody {
		return rbnlocation.Listing{}, errors.New("RBN directory exceeds response limit")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, nodeLocationMaxBody+1))
	if err != nil {
		return rbnlocation.Listing{}, fmt.Errorf("read RBN directory: %w", err)
	}
	return parseNodeLocations(ctx, body)
}

func parseNodeLocations(ctx context.Context, body []byte) (rbnlocation.Listing, error) {
	if len(body) > nodeLocationMaxBody {
		return rbnlocation.Listing{}, errors.New("RBN directory exceeds response limit")
	}
	z := html.NewTokenizer(bytes.NewReader(body))
	result := rbnlocation.Listing{Nodes: make(map[string]string)}
	var row *nodeLocationRow
	rows := 0
	for {
		if err := ctx.Err(); err != nil {
			return rbnlocation.Listing{}, err
		}
		token := z.Next()
		switch {
		case token == html.ErrorToken:
			if err := z.Err(); !errors.Is(err, io.EOF) {
				return rbnlocation.Listing{}, fmt.Errorf("read RBN directory markup: %w", err)
			}
			if row != nil || rows == 0 || len(bytes.TrimSpace(z.Raw())) != 0 {
				return rbnlocation.Listing{}, errors.New("RBN directory has no rows or ends inside a row")
			}
			for _, grid := range result.Nodes {
				if grid != "" {
					return result, nil
				}
			}
			return rbnlocation.Listing{}, errors.New("RBN directory has no usable receivers")
		case token == html.CommentToken:
			if !bytes.HasSuffix(z.Raw(), []byte("-->")) {
				return rbnlocation.Listing{}, errors.New("RBN directory has an open comment")
			}
			continue
		case row == nil:
			if token == html.TextToken && len(bytes.TrimSpace(z.Text())) == 0 {
				continue
			}
			if token != html.StartTagToken || z.Token().Data != "tr" {
				return rbnlocation.Listing{}, errors.New("RBN directory expected a table row")
			}
			rows++
			if rows > rbnlocation.MaxNodes {
				return rbnlocation.Listing{}, errors.New("RBN directory exceeds row limit")
			}
			row = &nodeLocationRow{}
		default:
			t := z.Token()
			if t.Type == html.EndTagToken && t.Data == "tr" {
				if err := row.addTo(&result); err != nil {
					return rbnlocation.Listing{}, fmt.Errorf("RBN directory row %d: %w", rows, err)
				}
				row = nil
			} else if err := row.consume(t); err != nil {
				return rbnlocation.Listing{}, fmt.Errorf("RBN directory row %d: %w", rows, err)
			}
		}
	}
}

type nodeLocationRow struct {
	cells       int
	inCell      bool
	links       int
	href        string
	call, grid  strings.Builder
	gridInvalid bool
	anchorOpen  bool
}

func (r *nodeLocationRow) consume(t html.Token) error {
	if t.Type == html.TextToken {
		if !r.inCell {
			if strings.TrimSpace(t.Data) != "" {
				return errors.New("unexpected text outside a cell")
			}
			return nil
		}
		switch r.cells {
		case 1:
			if !r.anchorOpen {
				if strings.TrimSpace(t.Data) != "" {
					return errors.New("receiver label text is outside its link")
				}
				return nil
			}
			if r.call.Len()+len(t.Data) > 256 {
				return errors.New("receiver cell exceeds text limit")
			}
			r.call.WriteString(t.Data)
		case 3:
			// A valid grid is at most six characters. Keep only enough
			// information to quarantine an overlong grid rather than the row.
			if r.grid.Len()+len(t.Data) > 256 {
				r.gridInvalid = true
			} else if !r.gridInvalid {
				r.grid.WriteString(t.Data)
			}
		}
		return nil
	}
	switch {
	case t.Data == "td" && t.Type == html.StartTagToken && !r.inCell:
		r.cells++
		r.inCell = true
	case t.Data == "td" && t.Type == html.EndTagToken && r.inCell:
		if r.anchorOpen {
			return errors.New("receiver link ends outside its cell")
		}
		r.inCell = false
	case !r.inCell || t.Data == "tr" || t.Data == "td" || t.Data == "table" || t.Data == "script" || t.Data == "style":
		return errors.New("invalid node table structure")
	case r.cells == 1 && t.Type == html.StartTagToken && t.Data == "a":
		r.links++
		r.anchorOpen = true
		hasHref := false
		for _, a := range t.Attr {
			if a.Key == "href" {
				if hasHref {
					return errors.New("receiver link has multiple href attributes")
				}
				r.href = a.Val
				hasHref = true
			}
		}
	case r.cells == 1 && t.Type == html.EndTagToken && t.Data == "a":
		r.anchorOpen = false
	case r.cells == 1:
		return errors.New("receiver label must be plain text")
	case r.cells == 3:
		// The source renders a locator as plain text. Combining separated
		// HTML fragments could manufacture a grid absent from the list.
		r.gridInvalid = true
	}
	return nil
}

func (r *nodeLocationRow) addTo(result *rbnlocation.Listing) error {
	if r.inCell || r.cells != 9 || r.links != 1 || len(r.href) > 512 {
		return errors.New("expected nine closed cells and one receiver link")
	}
	link, err := url.Parse(r.href)
	if err != nil || !strings.HasPrefix(r.href, "/dxsd1.php?") || link.Host != "" || link.Fragment != "" {
		return errors.New("invalid receiver link")
	}
	query, err := url.ParseQuery(link.RawQuery)
	if err != nil || len(query["c"]) != 1 || len(query["f"]) != 1 || query.Get("f") != "0" ||
		len(query["t"]) != 1 || query.Get("t") != "de" {
		return errors.New("invalid receiver link parameters")
	}
	visible := strings.TrimSpace(r.call.String())
	if !strings.EqualFold(visible, strings.TrimSpace(query.Get("c"))) {
		return errors.New("receiver link differs from its visible label")
	}
	call := rbnlocation.NormalizeCall(visible)
	if call == "" {
		result.UnkeyedRows++
		return nil
	}
	if call != rbnlocation.NormalizeCall(query.Get("c")) {
		return errors.New("receiver link is not the same canonical identity")
	}
	grid := ""
	if !r.gridInvalid {
		grid = rbnlocation.NormalizeGrid(r.grid.String())
	}
	if previous, exists := result.Nodes[call]; exists && previous != grid {
		grid = ""
	}
	result.Nodes[call] = grid
	return nil
}
