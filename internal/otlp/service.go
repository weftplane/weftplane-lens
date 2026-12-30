package otlp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/ingest"
	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/quota"
	"github.com/weftplane/weftplane-lens/internal/settings"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// Store is the write-through persistence boundary for spans, aggregate
// metering rows, and opt-in bodies.
type Store interface {
	InsertSpans(ctx context.Context, rows []store.SpanRow) (int, error)
	InsertUsageRecords(ctx context.Context, rows []store.UsageRow) (int, error)
	InsertSpanBodies(ctx context.Context, rows []store.SpanBodyRow) (int, error)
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
	limiter  *quota.Limiter
	settings *settings.Cache

	unboundMu sync.Mutex
	unbound   map[string]bool // token fingerprints already warned about
}

func New(st Store, bindings []Binding, logger *slog.Logger) *Service {
	return &Service{store: st, bindings: bindings, logger: logger}
}

// SetLimiter enables the per-pod ingest quota gate.
func (s *Service) SetLimiter(l *quota.Limiter) { s.limiter = l }

// SetSettings enables opt-in body capture via the workspace settings cache.
func (s *Service) SetSettings(c *settings.Cache) { s.settings = c }

func countSpans(req *collectorpb.ExportTraceServiceRequest) int64 {
	var n int64
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			n += int64(len(ss.GetSpans()))
		}
	}
	return n
}

// checkQuota atomically admits the whole export across cluster/workspace
// span and byte dimensions. All-or-nothing avoids partial writes when a
// dimension is tight.
func (s *Service) checkQuota(req *collectorpb.ExportTraceServiceRequest, b *Binding) (quota.Decision, bool) {
	if s.limiter == nil {
		return quota.Decision{Allowed: true}, false
	}
	d := s.limiter.Allow(quota.Request{
		Cluster:   b.Cluster,
		Workspace: b.WorkspaceID,
		Spans:     countSpans(req),
		Bytes:     int64(proto.Size(req)),
	})
	return d, !d.Allowed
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
	if d, denied := s.checkQuota(req, b); denied {
		secs := quota.RetryAfterSeconds(d.RetryAfter)
		_ = grpc.SetTrailer(ctx, metadata.Pairs("retry-after", strconv.Itoa(secs)))
		metrics.QuotaRejected.WithLabelValues(d.Scope).Inc()
		return nil, status.Errorf(codes.ResourceExhausted,
			"ingest quota exceeded (%s); retry after %d seconds", d.Scope, secs)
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
// validate, split aggregates/bodies) then write-through. Both gRPC and
// HTTP take this exact ordering. Metrics move only after every row class
// is durably persisted.
func (s *Service) persist(ctx context.Context, req *collectorpb.ExportTraceServiceRequest, b *Binding) (int, []IngestReject, error) {
	c := Convert(req, b, ConvertOptions{Settings: s.settings})
	spanInserted, usageInserted, bodyInserted := 0, 0, 0
	if len(c.Spans) > 0 {
		n, err := s.store.InsertSpans(ctx, c.Spans)
		if err != nil {
			return 0, nil, err
		}
		spanInserted = n
	}
	if len(c.Bodies) > 0 {
		n, err := s.store.InsertSpanBodies(ctx, c.Bodies)
		if err != nil {
			return 0, nil, err
		}
		bodyInserted = n
	}
	if len(c.Usage) > 0 {
		n, err := s.store.InsertUsageRecords(ctx, c.Usage)
		if err != nil {
			return 0, nil, err
		}
		usageInserted = n
	}
	if len(c.Spans) > 0 {
		metrics.SpansAccepted.Add(float64(len(c.Spans)))
		metrics.SpansDuplicates.Add(float64(len(c.Spans) - spanInserted))
	}
	if len(c.Bodies) > 0 {
		metrics.SpanBodiesStored.Add(float64(bodyInserted))
	}
	if len(c.Usage) > 0 {
		metrics.UsageAccepted.Add(float64(len(c.Usage)))
		metrics.UsageDuplicates.Add(float64(len(c.Usage) - usageInserted))
	}
	return len(c.Spans), c.Rejects, nil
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
