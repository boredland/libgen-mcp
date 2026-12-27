package libgen

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLibgenpwSourceResolve(t *testing.T) {
	payload := []byte("a public domain book text")
	sum := md5.Sum(payload)
	wantMD5 := hex.EncodeToString(sum[:])

	var srv *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/api/search/by-id", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("id") != wantMD5 {
			http.Error(w, "wrong md5", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]string{"id": "92590553"}})
	})
	mux.HandleFunc("/api/download/links-by-id", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("id") != "92590553" {
			http.Error(w, "wrong id", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{
			"list":  []string{srv.URL},
			"links": []string{srv.URL + "/?l=opaque-token"},
		}})
	})
	mux.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(payload)
	})
	srv = httptest.NewServer(mux)
	defer srv.Close()

	src := libgenpwSource{http: srv.Client(), base: srv.URL}
	got, err := src.Resolve(context.Background(), Item{MD5: wantMD5})
	if err != nil {
		t.Fatalf("Resolve error = %v", err)
	}
	if got.FileURL != srv.URL+"/api/download?id=92590553" {
		t.Errorf("FileURL = %q, want %q", got.FileURL, srv.URL+"/api/download?id=92590553")
	}
	if !got.VerifyMD5 {
		t.Error("VerifyMD5 = false, want true for md5 items")
	}
}

func TestLibgenpwSourceSkipsHTMLShells(t *testing.T) {
	shell := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<div id="__nuxt"></div>`))
	}))
	defer shell.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte("bytes"))
	}))
	defer good.Close()

	var srv *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/api/search/by-id", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]string{"id": "42"}})
	})
	mux.HandleFunc("/api/download/links-by-id", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{
			"list": []string{shell.URL, good.URL},
		}})
	})
	srv = httptest.NewServer(mux)
	defer srv.Close()

	src := libgenpwSource{http: srv.Client(), base: srv.URL}
	got, err := src.Resolve(context.Background(), Item{MD5: "0123456789abcdef0123456789abcdef"})
	if err != nil {
		t.Fatalf("Resolve error = %v", err)
	}
	if got.FileURL != good.URL+"/api/download?id=42" {
		t.Errorf("FileURL = %q, want the non-HTML candidate", got.FileURL)
	}
}

func TestLibgenpwSourceNotIndexed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]string{}, "isError": false})
	}))
	defer srv.Close()

	src := libgenpwSource{http: srv.Client(), base: srv.URL}
	_, err := src.Resolve(context.Background(), Item{MD5: "0123456789abcdef0123456789abcdef"})
	if !settledFailure(err) {
		t.Fatalf("expected a settled not-indexed failure, got %v", err)
	}
}
