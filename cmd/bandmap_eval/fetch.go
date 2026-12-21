// File role: Bounded HTTP fetcher and local cache helpers for RBN history zips
// (reusing dxcluster/download) and public CQ WW / CQ WW RTTY Cabrillo logs.
// Crawler notes: Uses context cancellation, explicit timeouts, concurrency<=4,
// response byte caps, and strict filename sanitization against path traversal
// and slash callsigns. Accepts injectable http.RoundTripper for socket-free tests.
// Related tests: cmd/bandmap_eval/eval_test.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"dxcluster/download"
)

const (
	maxRBNZipBytes       = 512 << 20 // 512 MiB cap per RBN day zip
	maxIndexHTMLBytes    = 8 << 20   // 8 MiB cap for publiclogs index HTML
	maxCabrilloFileBytes = 16 << 20  // 16 MiB cap per Cabrillo log
	fetchConcurrency     = 4
	defaultHTTPTimeout   = 60 * time.Second
)

var cabrilloHrefRe = regexp.MustCompile(`(?i)href=["']([^"'?#]+\.(?:log|cbr))["']`)

// FetchRBNDates downloads any missing RBN YYYYMMDD.zip archives into cacheDir
// using dxcluster/download and returns their local paths in input order.
func FetchRBNDates(ctx context.Context, dates []string, cacheDir string, existingDirs []string) ([]string, error) {
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir rbn cache: %w", err)
	}
	paths := make([]string, 0, len(dates))
	for _, raw := range dates {
		compact := strings.ReplaceAll(strings.TrimSpace(raw), "-", "")
		if len(compact) != 8 {
			return nil, fmt.Errorf("invalid RBN date %q (expected YYYYMMDD or YYYY-MM-DD)", raw)
		}
		// Reuse existing read-only local CSV/ZIP archives if present.
		if found := findExistingRBNFile(compact, existingDirs); found != "" {
			paths = append(paths, found)
			continue
		}
		dest := filepath.Join(cacheDir, compact+".zip")
		if info, err := os.Stat(dest); err == nil && info.Size() > 0 {
			paths = append(paths, dest)
			continue
		}
		endpoint := fmt.Sprintf("https://data.reversebeacon.net/rbn_history/%s.zip", compact)
		_, err := download.Download(ctx, download.Request{
			URL:         endpoint,
			Destination: dest,
			Timeout:     5 * time.Minute,
			MaxBytes:    maxRBNZipBytes,
			UserAgent:   "gocluster-bandmap-eval/1.0",
		})
		if err != nil {
			return nil, fmt.Errorf("download RBN %s: %w", compact, err)
		}
		paths = append(paths, dest)
	}
	return paths, nil
}

func findExistingRBNFile(compact string, dirs []string) string {
	for _, d := range dirs {
		if d == "" {
			continue
		}
		for _, ext := range []string{".zip", ".csv"} {
			candidate := filepath.Join(d, compact+ext)
			if info, err := os.Stat(candidate); err == nil && info.Size() > 0 {
				return candidate
			}
		}
	}
	return ""
}

// FetchCabrilloSample fetches the publiclogs index at baseURL, selects a seeded
// subset of log links (maxLogs <= 0 fetches all), and downloads them politely
// into destDir with bounded concurrency and safe local filenames.
func FetchCabrilloSample(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	destDir string,
	maxLogs int,
	seed int64,
) (int, error) {
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	parsedBase, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (parsedBase.Scheme != "http" && parsedBase.Scheme != "https") {
		return 0, fmt.Errorf("invalid cabrillo base URL %q", baseURL)
	}
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return 0, fmt.Errorf("mkdir cabrillo dest: %w", err)
	}

	links, err := fetchCabrilloIndex(ctx, client, parsedBase)
	if err != nil {
		return 0, err
	}
	if len(links) == 0 {
		return 0, fmt.Errorf("no .log/.cbr links found at %s", baseURL)
	}
	sort.Strings(links)
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic seeded sampling, non-cryptographic
	rng.Shuffle(len(links), func(i, j int) { links[i], links[j] = links[j], links[i] })
	if maxLogs > 0 && maxLogs < len(links) {
		links = links[:maxLogs]
	}

	sem := make(chan struct{}, fetchConcurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	fetched := 0
	var firstErr error

	var loopErr error
	for _, rel := range links {
		localName, ok := sanitizeCabrilloFilename(rel)
		if !ok {
			continue
		}
		dest := filepath.Join(destDir, localName)
		if info, err := os.Stat(dest); err == nil && info.Size() > 0 {
			mu.Lock()
			fetched++
			mu.Unlock()
			continue
		}

		ref, err := url.Parse(rel)
		if err != nil {
			continue
		}
		fullURL := parsedBase.ResolveReference(ref).String()

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			loopErr = ctx.Err()
		}
		if loopErr != nil {
			break
		}
		wg.Add(1)
		go func(targetURL, targetDest string) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := downloadBoundedFile(ctx, client, targetURL, targetDest, maxCabrilloFileBytes); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			mu.Lock()
			fetched++
			mu.Unlock()
		}(fullURL, dest)
	}
	wg.Wait()
	if loopErr != nil {
		return fetched, loopErr
	}
	if fetched == 0 && firstErr != nil {
		return 0, firstErr
	}
	return fetched, nil
}

func fetchCabrilloIndex(ctx context.Context, client *http.Client, base *url.URL) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "gocluster-bandmap-eval/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch index %s: %w", base.String(), err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch index %s: status %d", base.String(), resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxIndexHTMLBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxIndexHTMLBytes {
		return nil, fmt.Errorf("index page exceeded %d byte cap", maxIndexHTMLBytes)
	}
	matches := cabrilloHrefRe.FindAllStringSubmatch(string(body), -1)
	seen := make(map[string]struct{}, len(matches))
	links := make([]string, 0, len(matches))
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		href := strings.TrimSpace(m[1])
		if href == "" || strings.HasPrefix(href, "http://") || strings.HasPrefix(href, "https://") {
			continue
		}
		if _, dup := seen[href]; dup {
			continue
		}
		seen[href] = struct{}{}
		links = append(links, href)
	}
	return links, nil
}

// sanitizeCabrilloFilename converts a scraped href (including slash callsigns
// like "p4/w2gd.log") into a flat safe filename with zero path traversal risk.
func sanitizeCabrilloFilename(href string) (string, bool) {
	cleaned := strings.TrimSpace(href)
	if cleaned == "" || strings.Contains(cleaned, "..") || strings.Contains(cleaned, "\\") {
		return "", false
	}
	cleaned = strings.TrimLeft(cleaned, "/")
	if cleaned == "" {
		return "", false
	}
	var b strings.Builder
	b.Grow(len(cleaned))
	for i := 0; i < len(cleaned); i++ {
		c := cleaned[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_':
			b.WriteByte(c)
		case c == '/':
			b.WriteByte('_')
		default:
			return "", false
		}
	}
	name := b.String()
	lower := strings.ToLower(name)
	if !strings.HasSuffix(lower, ".log") && !strings.HasSuffix(lower, ".cbr") {
		return "", false
	}
	return name, true
}

func downloadBoundedFile(ctx context.Context, client *http.Client, endpoint, dest string, maxBytes int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "gocluster-bandmap-eval/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", endpoint, resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maxBytes {
		return errors.New("response exceeded max byte cap")
	}
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		if rmErr := os.Remove(tmp); rmErr != nil {
			return fmt.Errorf("rename %s: %w (cleanup tmp: %w)", dest, err, rmErr)
		}
		return err
	}
	return nil
}
