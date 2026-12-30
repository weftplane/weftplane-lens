// Package ingest is the receiver side of the C8→C9 metering seam: the
// usage-v1 batch endpoint (bearer auth, bare-array envelope,
// write-through ack with canonical-hash dedup) and, from the OTLP batch,
// the trace listeners. The gateway owns the emitter; this package is the
// frozen contract's enforcement point and must not drift from
// api/schemas/usage-v1.json (the fixture suite pins it).
package ingest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/quota"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// maxBodyBytes matches the OTLP message-size bound (design-lens §7.5):
// oversized batches are rejected whole, never partially buffered.
const maxBodyBytes = 4 << 20

// UsageStore is the write-through persistence boundary.
type UsageStore interface {
	InsertUsageRecords(ctx context.Context, rows []store.UsageRow) (int, error)
}

// Handler serves the ingest surface.
type Handler struct {
	store   UsageStore
	tokens  []string
	logger  *slog.Logger
	limiter *quota.Limiter
}

// New builds the ingest handler. Tokens must be non-empty: with no token
// configured the endpoint fails closed (deny by default).
func New(st UsageStore, tokens []string, logger *slog.Logger) *Handler {
	return &Handler{store: st, tokens: tokens, logger: logger}
}

// SetLimiter enables the per-pod ingest quota gate. Nil leaves quotas
// disabled (unit tests, benches).
func (h *Handler) SetLimiter(l *quota.Limiter) { h.limiter = l }

// WriteQuotaExceeded emits the shared 429 problem+json quota response and
// counts the rejection; exported for the OTLP HTTP transport.
func WriteQuotaExceeded(w http.ResponseWriter, d quota.Decision) {
	metrics.QuotaRejected.WithLabelValues(d.Scope).Inc()
	secs := quota.RetryAfterSeconds(d.RetryAfter)
	w.Header().Set("Retry-After", strconv.Itoa(secs))
	WriteProblem(w, http.StatusTooManyRequests, "telemetry-quota-exceeded",
		"Ingest quota exceeded",
		fmt.Sprintf("%s quota exceeded; retry after %d seconds", d.Scope, secs))
}

// Mount registers the ingest routes.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.Handle("POST /v1/ingest/usage", h.requestID(h.handleUsage))
}

func (h *Handler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="lens-ingest"`)
		writeProblem(w, http.StatusUnauthorized, "unauthorized",
			"Unauthorized", "a valid ingest token is required")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		if errors.Is(err, http.ErrBodyReadAfterClose) || errors.As(err, new(*http.MaxBytesError)) {
			writeProblem(w, http.StatusRequestEntityTooLarge, "telemetry-schema-rejected",
				"Batch too large", "the batch exceeds the 4 MiB ingest bound")
			return
		}
		writeProblem(w, http.StatusBadRequest, "telemetry-schema-rejected",
			"Unreadable body", err.Error())
		return
	}
	if !startsWithArray(body) {
		writeProblem(w, http.StatusUnsupportedMediaType, "telemetry-unsupported-media-type",
			"Unsupported media type",
			"expected a bare JSON array of usage-v1 records; NDJSON and envelopes are rejected")
		return
	}
	rows, rejects, err := ParseBatch(body)
	if err != nil {
		if errors.Is(err, ErrBatchTooLarge) {
			writeProblem(w, http.StatusRequestEntityTooLarge, "telemetry-schema-rejected",
				"Batch too large",
				"the batch exceeds the per-batch record cap; split it into smaller batches")
			return
		}
		writeProblem(w, http.StatusUnprocessableEntity, "telemetry-schema-rejected",
			"Batch is not valid JSON", "the body must be a JSON array of usage-v1 records")
		return
	}

	// Write-through before the response (the ack semantics): 2xx means
	// durably persisted. Duplicates (canonical-hash conflicts) count as
	// persisted — they are already there.
	if len(rows) > 0 {
		if h.limiter != nil {
			reqs := make([]quota.Request, len(rows))
			for i := range rows {
				reqs[i] = quota.Request{
					Cluster:   rows[i].ReleaseCluster,
					Workspace: rows[i].WorkspaceID,
					Spans:     1,
					Bytes:     int64(len(rows[i].Raw)),
				}
			}
			if d := h.limiter.AllowBatch(reqs); !d.Allowed {
				WriteQuotaExceeded(w, d)
				return
			}
		}
		inserted, err := h.store.InsertUsageRecords(r.Context(), rows)
		if err != nil {
			h.logger.Error("usage write-through failed", "err", err)
			writeProblem(w, http.StatusServiceUnavailable, "store-unavailable",
				"Store unavailable", "records were not persisted; retry the batch")
			return
		}
		metrics.UsageAccepted.Add(float64(len(rows)))
		metrics.UsageDuplicates.Add(float64(len(rows) - inserted))
	}
	if len(rejects) > 0 {
		h.logger.Warn("usage records rejected", "count", len(rejects))
	}
	writeJSON(w, http.StatusAccepted, ackResponse{
		Accepted: len(rows),
		Rejected: rejects,
	})
}

type ackResponse struct {
	Accepted int      `json:"accepted"`
	Rejected []Reject `json:"rejected"`
}

// startsWithArray checks the first non-whitespace byte; anything else
// (objects, NDJSON lines) is not the accepted envelope.
func startsWithArray(body []byte) bool {
	for _, b := range body {
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		case '[':
			return true
		default:
			return false
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// requestID echoes the caller's X-Request-Id or mints one for
// correlation; every ingest response carries it.
func (h *Handler) requestID(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-Id")
		if id == "" {
			var b [8]byte
			if _, err := rand.Read(b[:]); err == nil {
				id = hex.EncodeToString(b[:])
			}
		}
		w.Header().Set("X-Request-Id", id)
		next(w, r)
	})
}
