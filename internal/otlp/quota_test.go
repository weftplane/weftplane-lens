package otlp

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/quota"
)

func fixedLimiter(rate float64) *quota.Limiter {
	return quota.New(quota.Config{
		ClusterSpansPerSec:   rate,
		ClusterBytesPerSec:   1 << 20,
		WorkspaceSpansPerSec: 1000,
		BurstMultiplier:      1,
	}, func() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) })
}

func TestHTTPQuotaRejects429(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	svc.SetLimiter(fixedLimiter(2))
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	body, _ := proto.Marshal(reqWith(testSpan()))
	for i := 0; i < 2; i++ {
		resp := postTraces(t, srv, testBinding.Token, "application/x-protobuf", body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d: status %d", i, resp.StatusCode)
		}
	}
	before := testutil.ToFloat64(metrics.QuotaRejected.WithLabelValues("cluster_spans"))
	resp := postTraces(t, srv, testBinding.Token, "application/x-protobuf", body)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content type %q", ct)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "1" {
		t.Fatalf("Retry-After %q", ra)
	}
	raw, _ := io.ReadAll(resp.Body)
	var problem map[string]any
	if err := json.Unmarshal(raw, &problem); err != nil {
		t.Fatalf("problem decode: %v", err)
	}
	if problem["type"] != "https://weftplane.io/problems/telemetry-quota-exceeded" {
		t.Fatalf("problem type %v", problem["type"])
	}
	if got := testutil.ToFloat64(metrics.QuotaRejected.WithLabelValues("cluster_spans")) - before; got != 1 {
		t.Fatalf("quota metric delta %v, want 1", got)
	}
	if len(fs.rows) != 2 {
		t.Fatalf("denied export must not persist: rows %d", len(fs.rows))
	}
}

func TestGRPCQuotaResourceExhausted(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	svc.SetLimiter(fixedLimiter(1))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	collectorpb.RegisterTraceServiceServer(gs, svc)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := collectorpb.NewTraceServiceClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(),
		"authorization", "Bearer "+testBinding.Token)

	if _, err := client.Export(ctx, reqWith(testSpan())); err != nil {
		t.Fatalf("first export: %v", err)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}

	before := testutil.ToFloat64(metrics.QuotaRejected.WithLabelValues("cluster_spans"))
	var trailer metadata.MD
	_, err = client.Export(ctx, reqWith(testSpan()), grpc.Trailer(&trailer))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("want ResourceExhausted, got %v", err)
	}
	if !strings.Contains(status.Convert(err).Message(), "cluster_spans") {
		t.Fatalf("status message %q", status.Convert(err).Message())
	}
	if got := trailer.Get("retry-after"); len(got) != 1 || got[0] != "1" {
		t.Fatalf("retry-after trailer %v", got)
	}
	if got := testutil.ToFloat64(metrics.QuotaRejected.WithLabelValues("cluster_spans")) - before; got != 1 {
		t.Fatalf("quota metric delta %v, want 1", got)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("denied export must not persist: rows %d", len(fs.rows))
	}
}
