package otlp

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/store"
)

type fakeSpanStore struct {
	rows      []store.SpanRow
	usageRows []store.UsageRow
	bodyRows  []store.SpanBodyRow
	err       error
	inserted  int // forced return; -1 = report len(rows)
}

func (f *fakeSpanStore) InsertSpans(_ context.Context, rows []store.SpanRow) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.rows = append(f.rows, rows...)
	if f.inserted < 0 {
		return len(rows), nil
	}
	return f.inserted, nil
}

func (f *fakeSpanStore) InsertUsageRecords(_ context.Context, rows []store.UsageRow) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.usageRows = append(f.usageRows, rows...)
	return len(rows), nil
}

func (f *fakeSpanStore) InsertSpanBodies(_ context.Context, rows []store.SpanBodyRow) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.bodyRows = append(f.bodyRows, rows...)
	return len(rows), nil
}

func testService(t *testing.T, st *fakeSpanStore) *Service {
	t.Helper()
	return New(st, []Binding{testBinding}, slog.New(slog.DiscardHandler))
}

func postTraces(t *testing.T, srv *httptest.Server, token, contentType string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/traces", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestGRPCTransportAuthAndWriteThrough(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)

	// No binding in context → Unauthenticated, nothing persisted.
	_, err := svc.Export(context.Background(), reqWith(testSpan()))
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("want Unauthenticated, got %v", err)
	}
	if len(fs.rows) != 0 {
		t.Fatal("unauthenticated export must not persist")
	}

	// With the binding's token the export is written through before the
	// response; a clean ack carries no partial success.
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs("authorization", "Bearer "+testBinding.Token))
	resp, err := svc.Export(ctx, reqWith(testSpan()))
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if resp.GetPartialSuccess().GetRejectedSpans() != 0 {
		t.Fatalf("unexpected partial success: %+v", resp.GetPartialSuccess())
	}
	if len(fs.rows) != 1 {
		t.Fatalf("ack returned before durable insert: %d rows", len(fs.rows))
	}
	if fs.rows[0].Cluster != "t2" {
		t.Fatalf("cluster not stamped from binding: %q", fs.rows[0].Cluster)
	}
}

func TestGRPCTransportStoreDown(t *testing.T) {
	fs := &fakeSpanStore{err: context.DeadlineExceeded}
	svc := testService(t, fs)
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs("authorization", "Bearer "+testBinding.Token))
	_, err := svc.Export(ctx, reqWith(testSpan()))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
}

func TestGRPCTransportPartialSuccess(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	bad := testSpan()
	dropAttr(bad, "weftplane.release.digest")
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs("authorization", "Bearer "+testBinding.Token))
	resp, err := svc.Export(ctx, reqWith(testSpan(), bad))
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	ps := resp.GetPartialSuccess()
	if ps.GetRejectedSpans() != 1 || !strings.Contains(ps.GetErrorMessage(), "missing_required:weftplane.release.digest") {
		t.Fatalf("partial success: %+v", ps)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("valid span must persist: %d rows", len(fs.rows))
	}
}

func TestHTTPTracesProtobuf(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	body, err := proto.Marshal(reqWith(testSpan()))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp := postTraces(t, srv, testBinding.Token, "application/x-protobuf", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/x-protobuf" {
		t.Fatalf("content type %q", ct)
	}
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	ack := &collectorpb.ExportTraceServiceResponse{}
	if proto.Unmarshal(out, ack) != nil {
		t.Fatalf("response decode: %v", err)
	}
	if len(fs.rows) != 1 || fs.rows[0].WorkspaceID != testWorkspaceID {
		t.Fatalf("rows %+v", fs.rows)
	}
}

func TestHTTPTracesJSON(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	body, err := protojson.Marshal(reqWith(testSpan()))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp := postTraces(t, srv, testBinding.Token, "application/json", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}
}

func TestHTTPTracesAuthRequired(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)
	body, _ := proto.Marshal(reqWith(testSpan()))

	for _, token := range []string{"", "wrong-token"} {
		resp := postTraces(t, srv, token, "application/x-protobuf", body)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("token %q: status %d", token, resp.StatusCode)
		}
	}
	if len(fs.rows) != 0 {
		t.Fatal("unauthenticated export must not persist")
	}
}

func TestHTTPTracesMalformed(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	resp := postTraces(t, srv, testBinding.Token, "application/json", []byte("{not json"))
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp = postTraces(t, srv, testBinding.Token, "application/x-protobuf", []byte{0xde, 0xad})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("proto garbage status %d", resp.StatusCode)
	}
}

func TestHTTPTracesStoreDown(t *testing.T) {
	fs := &fakeSpanStore{err: context.DeadlineExceeded}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	body, _ := proto.Marshal(reqWith(testSpan()))
	resp := postTraces(t, srv, testBinding.Token, "application/x-protobuf", body)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestHTTPTracesPartialSuccess(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	bad := testSpan()
	dropAttr(bad, "weftplane.release.digest")
	body, _ := proto.Marshal(reqWith(testSpan(), bad))
	resp := postTraces(t, srv, testBinding.Token, "application/x-protobuf", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	ack := &collectorpb.ExportTraceServiceResponse{}
	if err := proto.Unmarshal(out, ack); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got := ack.GetPartialSuccess().GetRejectedSpans(); got != 1 {
		t.Fatalf("rejected spans %d", got)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}
}

func TestHTTPTracesBodyCap(t *testing.T) {
	fs := &fakeSpanStore{inserted: -1}
	svc := testService(t, fs)
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	req := reqWith(testSpan())
	// Inflate the resource attributes past the 4 MiB bound with a valid
	// OTLP shape; the transport must refuse whole.
	pad := strings.Repeat("x", 5<<20)
	req.ResourceSpans[0].Resource.Attributes = append(req.ResourceSpans[0].Resource.Attributes,
		kv("pad", strV(pad)))
	body, _ := proto.Marshal(req)
	resp := postTraces(t, srv, testBinding.Token, "application/x-protobuf", body)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

// TestUnboundTokenHygiene is the pin regression: an unbound bearer is
// refused (401/Unauthenticated), counted once per attempt, and warned
// about at most once per distinct token FINGERPRINT — never the token
// material or the raw Authorization header.
func TestUnboundTokenHygiene(t *testing.T) {
	var logs bytes.Buffer
	fs := &fakeSpanStore{inserted: -1}
	svc := New(fs, []Binding{testBinding}, slog.New(slog.NewTextHandler(&logs, nil)))
	mux := http.NewServeMux()
	svc.MountHTTP(mux)
	srv := httptest.NewServer(mux)

	const hostile = "sk-hostile-token-material-99"
	body, _ := proto.Marshal(reqWith(testSpan()))
	httpBefore := testutil.ToFloat64(metrics.UnboundTokens.WithLabelValues("http"))
	for i := 0; i < 3; i++ {
		resp := postTraces(t, srv, hostile, "application/x-protobuf", body)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("attempt %d: status %d", i, resp.StatusCode)
		}
	}
	// A second distinct garbage token gets its own single warn.
	resp := postTraces(t, srv, "sk-second-garbage-token-01", "application/x-protobuf", body)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("second token: status %d", resp.StatusCode)
	}

	warns := strings.Count(logs.String(), "unbound ingest token refused")
	if warns != 2 {
		t.Fatalf("want one warn per distinct token, got %d in:\n%s", warns, logs.String())
	}
	if strings.Contains(logs.String(), hostile) || strings.Contains(logs.String(), "sk-second") {
		t.Fatalf("token material leaked to the log:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "fingerprint=") {
		t.Fatalf("fingerprint not logged:\n%s", logs.String())
	}
	if got := testutil.ToFloat64(metrics.UnboundTokens.WithLabelValues("http")) - httpBefore; got != 4 {
		t.Fatalf("unbound counter delta %v, want 4", got)
	}

	// gRPC path counts its own transport label.
	grpcBefore := testutil.ToFloat64(metrics.UnboundTokens.WithLabelValues("grpc"))
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs("authorization", "Bearer "+hostile))
	if _, err := svc.Export(ctx, reqWith(testSpan())); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("grpc want Unauthenticated, got %v", err)
	}
	if got := testutil.ToFloat64(metrics.UnboundTokens.WithLabelValues("grpc")) - grpcBefore; got != 1 {
		t.Fatalf("grpc unbound counter delta %v, want 1", got)
	}
}
