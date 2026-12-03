package otlp

import (
	"io"
	"net/http"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/ingest"
)

// maxBodyBytes matches the usage endpoint's bound (design-lens §7.5):
// oversized exports are rejected whole, never partially buffered.
const maxBodyBytes = 4 << 20

// MountHTTP registers the OTLP/HTTP trace receiver on the ingest mux
// (4318 shares the bearer-authenticated ingest surface with the
// usage-v1 endpoint).
func (s *Service) MountHTTP(mux *http.ServeMux) {
	mux.Handle("POST /v1/traces", http.HandlerFunc(s.handleHTTPTraces))
}

func (s *Service) handleHTTPTraces(w http.ResponseWriter, r *http.Request) {
	token, ok := ingest.BearerToken(r.Header.Get("Authorization"))
	if !ok {
		unauthorized(w)
		return
	}
	b := Lookup(s.bindings, token)
	if b == nil {
		s.noteUnbound("http", token)
		unauthorized(w)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}

	req := &collectorpb.ExportTraceServiceRequest{}
	jsonMode := r.Header.Get("Content-Type") == "application/json"
	if jsonMode {
		// OTLP/JSON: camelCase or original field names, unknown fields
		// tolerated for forward compatibility.
		opts := protojson.UnmarshalOptions{DiscardUnknown: true}
		if opts.Unmarshal(body, req) != nil {
			http.Error(w, "request body is not a valid ExportTraceServiceRequest", http.StatusBadRequest)
			return
		}
	} else {
		// application/x-protobuf is the OTLP/HTTP default media type.
		if proto.Unmarshal(body, req) != nil {
			http.Error(w, "request body is not a valid ExportTraceServiceRequest", http.StatusBadRequest)
			return
		}
	}

	_, rejects, err := s.persist(r.Context(), req, b)
	if err != nil {
		http.Error(w, "store unavailable; retry the batch", http.StatusServiceUnavailable)
		return
	}
	resp := partialResponse(rejects)

	var out []byte
	if jsonMode {
		out, err = protojson.Marshal(resp)
	} else {
		out, err = proto.Marshal(resp)
	}
	if err != nil {
		http.Error(w, "response encode failed", http.StatusInternalServerError)
		return
	}
	ct := "application/x-protobuf"
	if jsonMode {
		ct = "application/json"
	}
	w.Header().Set("Content-Type", ct)
	_, _ = w.Write(out)
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="lens-otlp"`)
	http.Error(w, "a valid per-cluster ingest token is required", http.StatusUnauthorized)
}

// partialResponse builds the ExportTraceServiceResponse; a non-empty
// reject set reports via partial_success rather than a failed status.
func partialResponse(rejects []IngestReject) *collectorpb.ExportTraceServiceResponse {
	resp := &collectorpb.ExportTraceServiceResponse{}
	if len(rejects) > 0 {
		resp.PartialSuccess = &collectorpb.ExportTracePartialSuccess{
			RejectedSpans: int64(len(rejects)),
			ErrorMessage:  summarize(rejects),
		}
	}
	return resp
}
