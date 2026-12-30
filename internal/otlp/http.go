package otlp

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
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
		// tolerated for forward compatibility. Ids are hex per OTLP/JSON
		// while protojson expects base64 for bytes fields.
		normalized, nerr := normalizeOTLPJSONIDs(body)
		if nerr == nil {
			opts := protojson.UnmarshalOptions{DiscardUnknown: true}
			nerr = opts.Unmarshal(normalized, req)
		}
		if nerr != nil {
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

	if d, denied := s.checkQuota(req, b); denied {
		ingest.WriteQuotaExceeded(w, d)
		return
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

// otlpJSONIDHexLen maps OTLP/JSON hex id field names to their byte length.
var otlpJSONIDHexLen = map[string]int{
	"traceId":        16,
	"trace_id":       16,
	"spanId":         8,
	"span_id":        8,
	"parentSpanId":   8,
	"parent_span_id": 8,
}

// normalizeOTLPJSONIDs rewrites hex id strings to base64 so protojson
// decodes the original bytes. Non-hex or wrong-length values are left
// untouched for protojson (base64 clients keep working).
func normalizeOTLPJSONIDs(body []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("trailing data after JSON body")
	}
	normalizeJSONIDs(doc)
	return json.Marshal(doc)
}

func normalizeJSONIDs(v any) {
	switch node := v.(type) {
	case map[string]any:
		for k, child := range node {
			if n, ok := otlpJSONIDHexLen[k]; ok {
				if s, ok := child.(string); ok {
					if b, err := hex.DecodeString(s); err == nil && len(b) == n {
						node[k] = base64.StdEncoding.EncodeToString(b)
						continue
					}
				}
			}
			normalizeJSONIDs(child)
		}
	case []any:
		for _, child := range node {
			normalizeJSONIDs(child)
		}
	}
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
