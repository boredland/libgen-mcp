package libgen

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newHedgeClient() *Client {
	c := New(staticMirrors{}, baseChainConfig())
	c.raceMD5 = true
	c.hedgeDelay = 5 * time.Second
	c.stallTimeout = 200 * time.Millisecond
	c.startRetryWaits = nil
	return c
}

// The leader sends one byte (so the hedge timer is disarmed) and then stalls.
// Siblings must be launched on that failure rather than leaving the caller
// waiting for outcomes that were never started.
func TestHedgedSourcesLeaderStallsAfterFirstByte(t *testing.T) {
	payload := []byte("a complete public domain book")
	sum := md5.Sum(payload)
	wantMD5 := hex.EncodeToString(sum[:])

	// Send enough bytes to pass the HTML sniff and fire the progress callback,
	// then stop: the leader disarms the hedge timer and fails afterwards.
	stall := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte(strings.Repeat("x", 4096)))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	defer stall.Close()
	good := fileCDN(t, payload, "")

	c := newHedgeClient()
	c.hedgeDelay = 5 * time.Second // sibling must start well before this expires
	c.stallTimeout = 200 * time.Millisecond
	dir := t.TempDir()
	req := downloadReq{
		item:     Item{MD5: wantMD5},
		dir:      dir,
		partials: &attemptedPartials{},
	}
	srcs := []DownloadSource{
		stubSource{name: "libgen", supports: true, resolved: Resolved{FileURL: stall.URL + "/file", VerifyMD5: true}},
		stubSource{name: "randombook", supports: true, resolved: Resolved{FileURL: good.URL + "/file", VerifyMD5: true}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := time.Now()
	res, errs := c.hedgedSources(ctx, srcs, req)
	elapsed := time.Since(started)
	if res == nil {
		t.Fatalf("expected sibling to rescue the stalled leader, errors = %v", errs)
	}
	if !res.Verified {
		t.Error("Verified = false, want true")
	}
	if elapsed > 2*time.Second {
		t.Errorf("took %v; sibling should have started on the leader's failure, not after hedgeDelay", elapsed)
	}
	c.sweepPartials(req.partials)
}

// The leader sends a first byte but then crawls below hedgeMinRate. Siblings
// must join on throughput, not wait for the leader to stall or finish.
func TestHedgedSourcesSlowLeaderLaunchesSiblings(t *testing.T) {
	payload := []byte(strings.Repeat("a complete public domain book", 100))
	sum := md5.Sum(payload)
	wantMD5 := hex.EncodeToString(sum[:])

	trickle := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte(strings.Repeat("x", 4096)))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tick.C:
				_, _ = w.Write([]byte("x"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
		}
	}))
	defer trickle.Close()
	good := fileCDN(t, payload, "")

	c := newHedgeClient()
	c.hedgeDelay = 150 * time.Millisecond
	c.hedgeMinRate = 200 * 1024
	c.stallTimeout = 2 * time.Second
	dir := t.TempDir()
	req := downloadReq{
		item:     Item{MD5: wantMD5},
		dir:      dir,
		partials: &attemptedPartials{},
	}
	srcs := []DownloadSource{
		stubSource{name: "libgen", supports: true, resolved: Resolved{FileURL: trickle.URL + "/file", VerifyMD5: true}},
		stubSource{name: "randombook", supports: true, resolved: Resolved{FileURL: good.URL + "/file", VerifyMD5: true}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	res, errs := c.hedgedSources(ctx, srcs, req)
	if res == nil {
		t.Fatalf("expected sibling to rescue the slow leader, errors = %v", errs)
	}
	if time.Since(started) > 2*time.Second {
		t.Errorf("sibling took %v; slow leader should have triggered it on throughput", time.Since(started))
	}
	c.sweepPartials(req.partials)
}

// At most one replacement leg may run alongside another. When both active legs
// trickle below hedgeMinRate, the slower one is dropped and the next source joins.
func TestHedgedSourcesCapsConcurrentLegs(t *testing.T) {
	payload := []byte(strings.Repeat("a complete public domain book", 100))
	sum := md5.Sum(payload)
	wantMD5 := hex.EncodeToString(sum[:])

	var active, peak atomic.Int64
	trickle := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := active.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		defer active.Add(-1)
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte(strings.Repeat("x", 4096)))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tick.C:
				_, _ = w.Write([]byte("x"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
		}
	}))
	defer trickle.Close()
	good := fileCDN(t, payload, "")

	c := newHedgeClient()
	c.hedgeDelay = 100 * time.Millisecond
	c.hedgeMinRate = 200 * 1024
	c.stallTimeout = 2 * time.Second
	dir := t.TempDir()
	req := downloadReq{
		item:     Item{MD5: wantMD5},
		dir:      dir,
		partials: &attemptedPartials{},
	}
	srcs := []DownloadSource{
		stubSource{name: "libgen", supports: true, resolved: Resolved{FileURL: trickle.URL + "/file", VerifyMD5: true}},
		stubSource{name: "randombook", supports: true, resolved: Resolved{FileURL: trickle.URL + "/file", VerifyMD5: true}},
		stubSource{name: "libgenpw", supports: true, resolved: Resolved{FileURL: good.URL + "/file", VerifyMD5: true}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, errs := c.hedgedSources(ctx, srcs, req)
	if res == nil {
		t.Fatalf("expected third source to win after both slow legs were dropped, errors = %v", errs)
	}
	if peak.Load() > 2 {
		t.Errorf("peak concurrent legs = %d, want at most 2", peak.Load())
	}
	c.sweepPartials(req.partials)
}

// The first replacement fails fast (404), leaving the crawling leader alone.
// The timer must rearm so the third source still gets a chance.
func TestHedgedSourcesFastFailingReplacement(t *testing.T) {
	payload := []byte(strings.Repeat("a complete public domain book", 100))
	sum := md5.Sum(payload)
	wantMD5 := hex.EncodeToString(sum[:])

	trickle := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte(strings.Repeat("x", 4096)))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tick.C:
				_, _ = w.Write([]byte("x"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
		}
	}))
	defer trickle.Close()
	notFound := httptest.NewServer(http.NotFoundHandler())
	defer notFound.Close()
	good := fileCDN(t, payload, "")

	c := newHedgeClient()
	c.hedgeDelay = 100 * time.Millisecond
	c.hedgeMinRate = 200 * 1024
	c.stallTimeout = 2 * time.Second
	dir := t.TempDir()
	req := downloadReq{
		item:     Item{MD5: wantMD5},
		dir:      dir,
		partials: &attemptedPartials{},
	}
	srcs := []DownloadSource{
		stubSource{name: "libgen", supports: true, resolved: Resolved{FileURL: trickle.URL + "/file", VerifyMD5: true}},
		stubSource{name: "randombook", supports: true, resolved: Resolved{FileURL: notFound.URL + "/file", VerifyMD5: true}},
		stubSource{name: "libgenpw", supports: true, resolved: Resolved{FileURL: good.URL + "/file", VerifyMD5: true}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	res, errs := c.hedgedSources(ctx, srcs, req)
	if res == nil {
		t.Fatalf("expected third source to rescue a crawling leader after a fast-failing replacement, errors = %v", errs)
	}
	if time.Since(started) > 2*time.Second {
		t.Errorf("took %v; third source should have joined after the replacement failed", time.Since(started))
	}
	c.sweepPartials(req.partials)
}

// When every leg fails, the real errors must reach the caller rather than an
// empty error slice that would report "no download source supports" instead.
func TestHedgedSourcesReturnsErrors(t *testing.T) { 
	c := newHedgeClient()
	c.hedgeDelay = 10 * time.Millisecond
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "gone", http.StatusGone)
	}))
	defer bad.Close()
	srcs := []DownloadSource{
		stubSource{name: "libgen", supports: true, resolved: Resolved{FileURL: bad.URL + "/file"}},
		stubSource{name: "randombook", supports: true, resolved: Resolved{FileURL: bad.URL + "/file"}},
		stubSource{name: "libgenpw", supports: true, resolveErr: ErrLibgenpwNoLinks},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, errs := c.hedgedSources(ctx, srcs, downloadReq{
		item:     Item{MD5: "0123456789abcdef0123456789abcdef"},
		dir:      t.TempDir(),
		partials: &attemptedPartials{},
	})
	if res != nil {
		t.Fatalf("expected no result, got %+v", res)
	}
	if len(errs) == 0 {
		t.Fatal("expected the source errors to be returned, got none")
	}
}
