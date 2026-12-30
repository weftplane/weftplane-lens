package quota

import (
	"testing"
	"time"
)

func TestConfigFromEnv(t *testing.T) {
	cfg, err := ConfigFromEnv(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if cfg != DefaultConfig() {
		t.Fatalf("defaults changed: %+v", cfg)
	}
	env := map[string]string{
		"LENS_QUOTA_CLUSTER_SPANS_PER_SEC":   "100",
		"LENS_QUOTA_CLUSTER_BYTES_PER_SEC":   "2048",
		"LENS_QUOTA_WORKSPACE_SPANS_PER_SEC": "0",
		"LENS_QUOTA_BURST_MULTIPLIER":        "3",
	}
	cfg, err = ConfigFromEnv(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ClusterSpansPerSec != 100 || cfg.ClusterBytesPerSec != 2048 || cfg.WorkspaceSpansPerSec != 0 || cfg.BurstMultiplier != 3 {
		t.Fatalf("parsed config wrong: %+v", cfg)
	}
	for _, bad := range []string{"nope", "-1"} {
		if _, err := ConfigFromEnv(func(k string) string {
			if k == "LENS_QUOTA_CLUSTER_SPANS_PER_SEC" {
				return bad
			}
			return ""
		}); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
	if _, err := ConfigFromEnv(func(k string) string {
		if k == "LENS_QUOTA_BURST_MULTIPLIER" {
			return "0.5"
		}
		return ""
	}); err == nil {
		t.Fatal("expected burst multiplier error")
	}
}

func TestClusterSpansBurstAndRefill(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	l := New(Config{ClusterSpansPerSec: 10, ClusterBytesPerSec: 0, WorkspaceSpansPerSec: 0, BurstMultiplier: 2}, func() time.Time { return now })
	req := Request{Cluster: "c1", Spans: 1}
	for i := 0; i < 20; i++ {
		if d := l.Allow(req); !d.Allowed {
			t.Fatalf("burst request %d denied: %+v", i, d)
		}
	}
	if d := l.Allow(req); d.Allowed || d.Scope != "cluster_spans" {
		t.Fatalf("expected cluster_spans denial, got %+v", d)
	} else if d.RetryAfter <= 0 || RetryAfterSeconds(d.RetryAfter) < 1 {
		t.Fatalf("retry-after missing: %+v", d)
	}
	now = now.Add(110 * time.Millisecond)
	if d := l.Allow(req); !d.Allowed {
		t.Fatalf("refilled request denied: %+v", d)
	}
	if d := l.Allow(req); d.Allowed {
		t.Fatal("second request at 10/s must be denied after 110ms refill")
	}
}

func TestBytesAndWorkspaceScopes(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	l := New(Config{ClusterSpansPerSec: 100, ClusterBytesPerSec: 1000, WorkspaceSpansPerSec: 5, BurstMultiplier: 2}, func() time.Time { return now })
	if d := l.Allow(Request{Cluster: "c1", Workspace: "w1", Spans: 1, Bytes: 2001}); d.Allowed || d.Scope != "cluster_bytes" {
		t.Fatalf("expected cluster_bytes denial, got %+v", d)
	}
	for i := 0; i < 10; i++ {
		if d := l.Allow(Request{Cluster: "c1", Workspace: "w1", Spans: 1, Bytes: 10}); !d.Allowed {
			t.Fatalf("workspace burst request %d denied: %+v", i, d)
		}
	}
	if d := l.Allow(Request{Cluster: "c1", Workspace: "w1", Spans: 1}); d.Allowed || d.Scope != "workspace_spans" {
		t.Fatalf("expected workspace_spans denial, got %+v", d)
	}
	if d := l.Allow(Request{Cluster: "c1", Workspace: "w2", Spans: 1}); !d.Allowed {
		t.Fatalf("other workspace must be independent: %+v", d)
	}
	now = now.Add(time.Second)
	if d := l.Allow(Request{Cluster: "c1", Workspace: "w1", Spans: 1}); !d.Allowed {
		t.Fatalf("refill after 1s denied: %+v", d)
	}
}

func TestAllowBatchIsAtomic(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	l := New(Config{ClusterSpansPerSec: 100, ClusterBytesPerSec: 1000, WorkspaceSpansPerSec: 1, BurstMultiplier: 2}, func() time.Time { return now })
	if d := l.AllowBatch([]Request{{Cluster: "c1", Workspace: "w1", Spans: 1, Bytes: 100}}); !d.Allowed {
		t.Fatalf("first batch denied: %+v", d)
	}
	// Workspace w1 is now empty (rate 1/s, burst 2 → 1 left after first
	// charge? burst is 2, so one left; charge 2 to exceed).
	denied := l.AllowBatch([]Request{
		{Cluster: "c1", Workspace: "w1", Spans: 2, Bytes: 200},
		{Cluster: "c1", Workspace: "w2", Spans: 1, Bytes: 100},
	})
	if denied.Allowed || denied.Scope != "workspace_spans" {
		t.Fatalf("expected workspace denial, got %+v", denied)
	}
	// Cluster bytes bucket started at 2000; first request consumed 100 →
	// 1900. If the denied batch had partially consumed, this 1900-byte
	// request could not fit.
	if d := l.AllowBatch([]Request{{Cluster: "c1", Workspace: "w3", Spans: 1, Bytes: 1900}}); !d.Allowed {
		t.Fatalf("denied batch was not atomic: %+v", d)
	}
}

func TestDisabledDimension(t *testing.T) {
	l := New(Config{ClusterSpansPerSec: 0, ClusterBytesPerSec: 0, WorkspaceSpansPerSec: 0, BurstMultiplier: 2}, nil)
	for i := 0; i < 100; i++ {
		if d := l.Allow(Request{Cluster: "c", Workspace: "w", Spans: 10_000, Bytes: 1 << 30}); !d.Allowed {
			t.Fatalf("disabled limiter denied: %+v", d)
		}
	}
}
