package otlp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/ingest"
	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// Store is the write-through persistence boundary for spans.
type Store interface {
	InsertSpans(ctx context.Context, rows []store.SpanRow) (int, error)
}

// maxUnboundWarns bounds the fingerprint dedup table; past it, new
// unbound fingerprints stay silent (the counter still moves).
const maxUnboundWarns = 1024

// Service implements the OTLP gRPC trace exporter. Auth is the ruled
// bearer-only mechanism: the per-cluster token maps to its binding, and
// with no valid token the surface fails closed.
type Service struct {
	collectorpb.UnimplementedTraceServiceServer
	store    Store
	bindings []Binding
	logger   *slog.Logger

	unboundMu sync.Mutex
	unbound   map[string]bool // token fingerprints already warned about
}

func New(st Store, bindings []Binding, logger *slog.Logger) *Service {
	return &Service{store: st, bindings: bindings, logger: logger}
}

// Export validates, stamps, and persists one export request. Invalid
// spans are dropped with a metric and reported via partial_success —
// never a retryable failure (the emitter's retry would poison-loop on a
// malformed span otherwise). OK still means every accepted span is
// durably persisted.
func (s *Service) Export(ctx context.Context, req *collectorpb.ExportTraceServiceRequest) (*collectorpb.ExportTraceServiceResponse, error) {
	b, token := s.bindingFromCtx(ctx)
	if b == nil {
		s.noteUnbound("grpc", token)
		return nil, status.Error(codes.Unauthenticated, "a valid per-cluster ingest token is required")
	}
	_, rejects, err := s.persist(ctx, req, b)
	if err != nil {
		s.logger.Error("span write-through failed", "err", err)
		return nil, status.Error(codes.Unavailable, "store unavailable; retry the batch")
	}
	if len(rejects) > 0 {
		s.logger.Warn("spans rejected", "count", len(rejects))
	}
	return partialResponse(rejects), nil
}

// persist is the shared transport pipeline: convert (scrub, stamp,
// validate) then write-through. Both gRPC and HTTP take this exact
// ordering.
func (s *Service) persist(ctx context.Context, req *collectorpb.ExportTraceServiceRequest, b *Binding) (int, []IngestReject, error) {
	rows, rejects := ConvertSpans(req, b)
	if len(rows) == 0 {
		return 0, rejects, nil
	}
	inserted, err := s.store.InsertSpans(ctx, rows)
	if err != nil {
		return 0, nil, err
	}
	metrics.SpansAccepted.Add(float64(len(rows)))
	metrics.SpansDuplicates.Add(float64(len(rows) - inserted))
	return inserted, rejects, nil
}

// bindingFromCtx resolves the bearer token from gRPC metadata, returning
// the token too so the refusal path can fingerprint it.
func (s *Service) bindingFromCtx(ctx context.Context) (*Binding, string) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, ""
	}
	for _, v := range md.Get("authorization") {
		token, ok := ingest.BearerToken(v)
		if !ok {
			continue
		}
		if b := Lookup(s.bindings, token); b != nil {
			return b, token
		}
		return nil, token
	}
	return nil, ""
}

// noteUnbound records a refused bearer: counter always, warn at most
// once per distinct token FINGERPRINT (sha256 prefix) — never the token
// material or the raw Authorization header. A hostile client can send
// unlimited garbage tokens without flooding the log.
func (s *Service) noteUnbound(transport, token string) {
	metrics.UnboundTokens.WithLabelValues(transport).Inc()
	if token == "" {
		return
	}
	sum := sha256.Sum256([]byte(token))
	fp := hex.EncodeToString(sum[:6])
	s.unboundMu.Lock()
	defer s.unboundMu.Unlock()
	if s.unbound == nil {
		s.unbound = make(map[string]bool, maxUnboundWarns)
	}
	if s.unbound[fp] || len(s.unbound) >= maxUnboundWarns {
		return
	}
	s.unbound[fp] = true
	s.logger.Warn("unbound ingest token refused", "transport", transport, "fingerprint", fp)
}

// summarize renders the reject reasons into the bounded partial_success
// message: per-reason counts, deterministic order, hard length cap.
func summarize(rejects []IngestReject) string {
	counts := map[string]int{}
	for _, r := range rejects {
		counts[r.Reason]++
	}
	reasons := make([]string, 0, len(counts))
	for r := range counts {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	var b strings.Builder
	b.WriteString("rejected spans: ")
	for i, r := range reasons {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s x%d", r, counts[r])
	}
	s := b.String()
	if len(s) > 512 {
		s = s[:509] + "..."
	}
	return s
}
