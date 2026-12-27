package libgen

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jmrplens/libgen-mcp/v2/internal/netguard"
)

// libgenpwAPIBase is the LibGen.pw API behind the libgen.pw and libgen.me
// book pages. Both sites are client-rendered SPAs; their server-side API still
// maps an md5 to the numeric file id and lists the sibling mirrors that serve
// the file bytes.
const libgenpwAPIBase = "https://libgen.pw"

// libgenpwMaxBody bounds the JSON API responses (a few kilobytes).
const libgenpwMaxBody = 1 << 20

// ErrLibgenpwNoLinks reports that libgen.pw knows the item but offers no usable
// mirror for it.
var ErrLibgenpwNoLinks = errors.New("libgenpw: no usable download mirror")

// libgenpwSource resolves an md5 through libgen.pw's API and races the sibling
// file hosts named by links-by-id (libgen.fyi, libgen.stream, libgen.me …) for
// the first one that actually returns file bytes. The "links" array is ignored:
// those "?l=" tokens open landing pages, not files, as verified against the
// sibling randombook API.
type libgenpwSource struct {
	http *http.Client // injectable for tests; nil uses http.DefaultClient
	base string       // injectable for tests; empty uses libgenpwAPIBase
}

var _ DownloadSource = libgenpwSource{}

func (s libgenpwSource) Name() string { return "libgenpw" }

func (s libgenpwSource) Supports(it Item) bool { return it.MD5 != "" }

func (s libgenpwSource) client() *http.Client { return httpClientOr(s.http) }

func (s libgenpwSource) baseURL() string {
	if s.base != "" {
		return strings.TrimRight(s.base, "/")
	}
	return libgenpwAPIBase
}

type libgenpwByIDResponse struct {
	Result struct {
		ID string `json:"id"`
	} `json:"result"`
	IsError bool `json:"isError"`
}

type libgenpwLinksResponse struct {
	Result struct {
		List  []string `json:"list"`
		Links []string `json:"links"`
	} `json:"result"`
	IsError bool `json:"isError"`
}

// Resolve looks up the numeric file id by md5, fetches the sibling mirror list,
// and returns the first mirror whose /api/download?id=<id> answers with bytes
// rather than an HTML shell. MD5 verification stays on so a wrong mirror cannot
// silently deliver a different edition.
func (s libgenpwSource) Resolve(ctx context.Context, it Item) (Resolved, error) {
	var byID libgenpwByIDResponse
	if err := s.getJSON(ctx, "/api/search/by-id?id="+url.QueryEscape(it.MD5), &byID); err != nil {
		return Resolved{}, err
	}
	if byID.IsError || byID.Result.ID == "" {
		return Resolved{}, notIndexed(errors.New("libgenpw: md5 not indexed"))
	}
	id := byID.Result.ID

	var links libgenpwLinksResponse
	if err := s.getJSON(ctx, "/api/download/links-by-id?id="+url.QueryEscape(id), &links); err != nil {
		return Resolved{}, err
	}
	if links.IsError {
		return Resolved{}, refused(errors.New("libgenpw: links lookup rejected"))
	}

	// Probe host origins in parallel so a dead mirror (libgen.me often times out)
	// never holds up a live sibling like libgen.fyi.
	candidates := make([]string, 0, len(links.Result.List))
	for _, raw := range links.Result.List {
		host := normalizeMirrorBase(raw)
		if host == "" || strings.Contains(host, "libgen.pw") {
			continue // the SPA itself has no server-side file route
		}
		origin := host
		if u, perr := url.Parse(host); perr == nil && u.Scheme != "" && u.Host != "" {
			origin = u.Scheme + "://" + u.Host
		}
		candidates = append(candidates, origin+"/api/download?id="+url.QueryEscape(id))
	}
	if len(candidates) == 0 {
		return Resolved{}, ErrLibgenpwNoLinks
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	results := make(chan string, len(candidates))
	for _, fileURL := range candidates {
		go func(u string) {
			if s.probe(probeCtx, u) {
				results <- u
			}
		}(fileURL)
	}
	for range candidates {
		select {
		case u := <-results:
			return Resolved{FileURL: u, VerifyMD5: true}, nil
		case <-probeCtx.Done():
			return Resolved{}, ErrLibgenpwNoLinks
		}
	}
	return Resolved{}, ErrLibgenpwNoLinks
}

// probe checks that a candidate URL returns the start of a file (206 for a Range
// request, or a non-HTML 200), without pulling the whole body.
func (s libgenpwSource) probe(ctx context.Context, fileURL string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, http.NoBody)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", userAgent())
	req.Header.Set("Range", "bytes=0-0")
	resp, err := s.client().Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return false
	}
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/html") {
		return false
	}
	_, err = io.CopyN(io.Discard, resp.Body, 1)
	return err == nil
}

func (s libgenpwSource) getJSON(ctx context.Context, endpoint string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL()+endpoint, http.NoBody)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", userAgent())
	req.Header.Set("Accept", "application/json")
	resp, err := s.client().Do(req)
	if err != nil {
		return netguard.RedactTransportError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("libgenpw: %s returned HTTP %d", endpoint, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, libgenpwMaxBody+1))
	if err != nil {
		return err
	}
	if len(body) > libgenpwMaxBody {
		return ErrLayoutChanged
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%w: libgenpw JSON: %v", ErrLayoutChanged, err)
	}
	return nil
}
