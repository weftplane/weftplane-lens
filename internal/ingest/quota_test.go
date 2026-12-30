package ingest

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/quota"
)

func quotaServer(t *testing.T, fs *fakeStore, limiter *quota.Limiter) *httptest.Server {
	t.Helper()
	h := New(fs, []string{"dev-token"}, slog.New(slog.DiscardHandler))
	h.SetLimiter(limiter)
	mux := http.NewServeMux()
	h.Mount(mux)
	return httptest.NewServer(mux)
}

func testLimiter(rate float64) *quota.Limiter {
	return quota.New(quota.Config{
		ClusterSpansPerSec:   rate,
		ClusterBytesPerSec:   1 << 20,
		WorkspaceSpansPerSec: 1000,
		BurstMultiplier:      1,
	}, func() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) })
}

func TestUsageQuotaBatchAtomicAnd429(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := quotaServer(t, fs, testLimiter(1))

	before := testutil.ToFloat64(metrics.QuotaRejected.WithLabelValues("cluster_spans"))
	resp := postUsage(t, srv, "dev-token", "["+validRecord+","+validRecord+"]")
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("batch status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content type %q", ct)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "1" {
		t.Fatalf("Retry-After %q", ra)
	}
	if resp.Header.Get("X-Request-Id") == "" {
		t.Fatal("X-Request-Id missing on quota response")
	}
	raw, _ := io.ReadAll(resp.Body)
	var problem map[string]any
	if err := json.Unmarshal(raw, &problem); err != nil {
		t.Fatalf("problem decode: %v", err)
	}
	if problem["type"] != "https://weftplane.io/problems/telemetry-quota-exceeded" {
		t.Fatalf("problem type %v", problem["type"])
	}
	if len(fs.rows) != 0 {
		t.Fatalf("denied batch must not persist: %d rows", len(fs.rows))
	}
	if got := testutil.ToFloat64(metrics.QuotaRejected.WithLabelValues("cluster_spans")) - before; got != 1 {
		t.Fatalf("quota metric delta %v, want 1", got)
	}

	// The denied batch consumed no tokens: a single record still fits.
	resp = postUsage(t, srv, "dev-token", "["+validRecord+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("single status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}

	resp = postUsage(t, srv, "dev-token", "["+validRecord+"]")
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("burst exhausted status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("denied record must not persist: %d rows", len(fs.rows))
	}
}
