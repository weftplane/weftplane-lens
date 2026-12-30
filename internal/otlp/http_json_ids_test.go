package otlp

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

const (
	hexTraceID     = "0102030405060708090a0b0c0d0e0f10"
	hexSpanID      = "15161718191a1b1c"
	hexParentID    = "a1b2c3d4e5f60718"
	hexLinkTraceID = "ffeeddccbbaa99887766554433221100"
	hexLinkSpanID  = "0011223344556677"
)

func otlpJSONPayload(t *testing.T, protoNames bool, mutate func(span map[string]any)) []byte {
	t.Helper()
	opts := protojson.MarshalOptions{UseProtoNames: protoNames}
	raw, err := opts.Marshal(reqWith(testSpan()))
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}
	rsKey, ssKey := "resourceSpans", "scopeSpans"
	if protoNames {
		rsKey, ssKey = "resource_spans", "scope_spans"
	}
	rs := doc[rsKey].([]any)[0].(map[string]any)
	ss := rs[ssKey].([]any)[0].(map[string]any)
	span := ss["spans"].([]any)[0].(map[string]any)
	if mutate != nil {
		mutate(span)
	}
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return out
}

func decodeOTLPJSON(t *testing.T, body []byte) *collectorpb.ExportTraceServiceRequest {
	t.Helper()
	norm, err := normalizeOTLPJSONIDs(body)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	req := &collectorpb.ExportTraceServiceRequest{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(norm, req); err != nil {
		t.Fatalf("protojson unmarshal: %v", err)
	}
	return req
}

func normalizedSpan(t *testing.T, body []byte, protoNames bool) map[string]any {
	t.Helper()
	norm, err := normalizeOTLPJSONIDs(body)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(norm, &doc); err != nil {
		t.Fatalf("unmarshal normalized: %v", err)
	}
	rsKey, ssKey := "resourceSpans", "scopeSpans"
	if protoNames {
		rsKey, ssKey = "resource_spans", "scope_spans"
	}
	rs := doc[rsKey].([]any)[0].(map[string]any)
	ss := rs[ssKey].([]any)[0].(map[string]any)
	return ss["spans"].([]any)[0].(map[string]any)
}

func TestNormalizeOTLPJSONIDs(t *testing.T) {
	t.Run("camelCaseHexIDs", func(t *testing.T) {
		body := otlpJSONPayload(t, false, func(span map[string]any) {
			span["traceId"] = hexTraceID
			span["spanId"] = hexSpanID
			span["parentSpanId"] = hexParentID
		})
		req := decodeOTLPJSON(t, body)
		sp := req.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
		if got := hex.EncodeToString(sp.GetTraceId()); got != hexTraceID {
			t.Fatalf("trace id: %q", got)
		}
		if got := hex.EncodeToString(sp.GetSpanId()); got != hexSpanID {
			t.Fatalf("span id: %q", got)
		}
		if got := hex.EncodeToString(sp.GetParentSpanId()); got != hexParentID {
			t.Fatalf("parent span id: %q", got)
		}
	})

	t.Run("snakeCaseHexIDs", func(t *testing.T) {
		body := otlpJSONPayload(t, true, func(span map[string]any) {
			span["trace_id"] = hexTraceID
			span["span_id"] = hexSpanID
			span["parent_span_id"] = hexParentID
		})
		req := decodeOTLPJSON(t, body)
		sp := req.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
		if got := hex.EncodeToString(sp.GetTraceId()); got != hexTraceID {
			t.Fatalf("trace id: %q", got)
		}
		if got := hex.EncodeToString(sp.GetSpanId()); got != hexSpanID {
			t.Fatalf("span id: %q", got)
		}
		if got := hex.EncodeToString(sp.GetParentSpanId()); got != hexParentID {
			t.Fatalf("parent span id: %q", got)
		}
	})

	t.Run("linksHexIDs", func(t *testing.T) {
		body := otlpJSONPayload(t, false, func(span map[string]any) {
			span["traceId"] = hexTraceID
			span["spanId"] = hexSpanID
			span["links"] = []any{map[string]any{
				"traceId": hexLinkTraceID,
				"spanId":  hexLinkSpanID,
			}}
		})
		req := decodeOTLPJSON(t, body)
		sp := req.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
		links := sp.GetLinks()
		if len(links) != 1 {
			t.Fatalf("links: %d", len(links))
		}
		if got := hex.EncodeToString(links[0].GetTraceId()); got != hexLinkTraceID {
			t.Fatalf("link trace id: %q", got)
		}
		if got := hex.EncodeToString(links[0].GetSpanId()); got != hexLinkSpanID {
			t.Fatalf("link span id: %q", got)
		}
	})

	t.Run("emptyParentSpanIDStaysEmpty", func(t *testing.T) {
		body := otlpJSONPayload(t, false, func(span map[string]any) {
			span["traceId"] = hexTraceID
			span["spanId"] = hexSpanID
			span["parentSpanId"] = ""
		})
		span := normalizedSpan(t, body, false)
		if v, ok := span["parentSpanId"].(string); !ok || v != "" {
			t.Fatalf("parentSpanId: %#v", span["parentSpanId"])
		}
		req := decodeOTLPJSON(t, body)
		sp := req.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
		if len(sp.GetParentSpanId()) != 0 {
			t.Fatalf("parent span id: %x", sp.GetParentSpanId())
		}
	})

	t.Run("nonHexAndBase64Untouched", func(t *testing.T) {
		nonHex32 := strings.Repeat("z", 32)
		body := otlpJSONPayload(t, false, func(span map[string]any) {
			span["traceId"] = nonHex32
			span["spanId"] = "not base64!"
		})
		span := normalizedSpan(t, body, false)
		if span["traceId"] != nonHex32 {
			t.Fatalf("32-char non-hex rewritten: %#v", span["traceId"])
		}
		if span["spanId"] != "not base64!" {
			t.Fatalf("non-base64 rewritten: %#v", span["spanId"])
		}

		// An existing base64 client value keeps its original bytes.
		base64Trace := base64.StdEncoding.EncodeToString([]byte{
			1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
		})
		body = otlpJSONPayload(t, false, func(span map[string]any) {
			span["traceId"] = base64Trace
		})
		span = normalizedSpan(t, body, false)
		if span["traceId"] != base64Trace {
			t.Fatalf("base64 trace id rewritten: %#v", span["traceId"])
		}
		req := decodeOTLPJSON(t, body)
		sp := req.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
		if got := hex.EncodeToString(sp.GetTraceId()); got != hexTraceID {
			t.Fatalf("base64 trace id bytes: %q", got)
		}
	})
}

func TestHTTPTracesJSONHexIDs(t *testing.T) {
	for _, tc := range []struct {
		name       string
		protoNames bool
	}{
		{"camelCase", false},
		{"snake_case", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := otlpJSONPayload(t, tc.protoNames, func(span map[string]any) {
				tk, sk, pk := "traceId", "spanId", "parentSpanId"
				if tc.protoNames {
					tk, sk, pk = "trace_id", "span_id", "parent_span_id"
				}
				span[tk] = hexTraceID
				span[sk] = hexSpanID
				span[pk] = hexParentID
			})
			fs := &fakeSpanStore{inserted: -1}
			svc := testService(t, fs)
			mux := http.NewServeMux()
			svc.MountHTTP(mux)
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)

			resp := postTraces(t, srv, testBinding.Token, "application/json", body)
			if resp.StatusCode != http.StatusOK {
				b, _ := io.ReadAll(resp.Body)
				t.Fatalf("status %d: %s", resp.StatusCode, b)
			}
			if len(fs.rows) != 1 {
				t.Fatalf("rows %d", len(fs.rows))
			}
			row := fs.rows[0]
			if row.TraceID != hexTraceID || row.SpanID != hexSpanID || row.ParentSpanID != hexParentID {
				t.Fatalf("stored ids: trace=%q span=%q parent=%q", row.TraceID, row.SpanID, row.ParentSpanID)
			}
		})
	}
}
