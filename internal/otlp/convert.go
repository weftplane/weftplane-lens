package otlp

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"time"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/redact"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// ingestSchemaVersion is the accepted major (§5.1); additive within a
// major, breaking changes bump it.
const ingestSchemaVersion = 1

// maxResourceAttrsBytes bounds the resource-attributes JSON persisted
// PER ROW: one resource's attributes would otherwise be duplicated into
// every span of the batch, amplifying wire bytes ~4 orders of
// magnitude. Over-cap resources are truncated deterministically (sorted
// keys) with a marker attribute; full normalization (side table) is a
// later optimization. maxSpansPerExport bounds per-export amplification;
// it sits above the OTel BatchSpanProcessor (512) and collector (8192)
// batch defaults, and excess spans drop via the per-span
// partial_success semantics (never a whole-export retryable failure).
const (
	maxResourceAttrsBytes = 32 << 10
	maxSpansPerExport     = 10_000
)

var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// IngestReject carries one dropped span's position in the export and its
// stable reason (surfaced via partial_success and metrics).
type IngestReject struct {
	Index  int
	Reason string
}

// ConvertSpans maps an export request to persistable rows, applying the
// §7.2 redaction defense-in-depth pass, the §7.1 server-side stamping,
// and §5.1 validation. Dropped spans come back as rejects aligned to
// export order; they never reach the store.
func ConvertSpans(req *collectorpb.ExportTraceServiceRequest, b *Binding) ([]store.SpanRow, []IngestReject) {
	var rows []store.SpanRow
	var rejects []IngestReject
	idx := 0
	for _, rs := range req.GetResourceSpans() {
		// The resource is identical for every span it carries: scrub,
		// marshal (and truncate) ONCE per resource and share the bytes —
		// a per-row copy is the amplification vector.
		resAttrs := kvMap(rs.GetResource().GetAttributes())
		if scrubJSONMap(resAttrs) {
			metrics.RedactionHits.WithLabelValues("span_resource_attributes").Inc()
		}
		resJSON := truncatedJSON(resAttrs, maxResourceAttrsBytes)
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				if idx >= maxSpansPerExport {
					metrics.SpansRejected.WithLabelValues("export_size").Inc()
					rejects = append(rejects, IngestReject{Index: idx, Reason: "export_size"})
					idx++
					continue
				}
				row, reason := convertSpan(resJSON, sp, b)
				if reason != "" {
					rejects = append(rejects, IngestReject{Index: idx, Reason: reason})
				} else {
					rows = append(rows, *row)
				}
				idx++
			}
		}
	}
	return rows, rejects
}

// convertSpan validates and maps one span. Event time is the span END
// time (§5.1); the scrub pass runs before anything downstream sees the
// free text. The reason return value is non-empty exactly when the span
// is dropped.
func convertSpan(resJSON []byte, sp *tracepb.Span, b *Binding) (*store.SpanRow, string) {
	attrs := kvMap(sp.GetAttributes())
	if scrubJSONMap(attrs) {
		metrics.RedactionHits.WithLabelValues("span_attributes").Inc()
	}
	name := sp.GetName()
	if c, did := redact.String(name); did {
		name = c
		metrics.RedactionHits.WithLabelValues("span_name").Inc()
	}
	if st := sp.GetStatus(); st != nil && st.GetMessage() != "" {
		if c, did := redact.String(st.GetMessage()); did {
			st.Message = c
			metrics.RedactionHits.WithLabelValues("span_status_message").Inc()
		}
	}

	reject := func(reason string) (*store.SpanRow, string) {
		metrics.SpansRejected.WithLabelValues(reason).Inc()
		return nil, reason
	}

	if len(sp.GetTraceId()) == 0 || len(sp.GetSpanId()) == 0 {
		return reject("invalid_span_ids")
	}
	version, ok := attrInt(attrs, "weftplane.ingest.schema_version")
	if !ok {
		return reject("missing_required:weftplane.ingest.schema_version")
	}
	if version != ingestSchemaVersion {
		v := fmt.Sprintf("%d", version)
		metrics.SchemaRejected.WithLabelValues(v).Inc()
		return nil, "unsupported_schema_version:" + v
	}
	digest, ok := attrString(attrs, "weftplane.release.digest")
	if !ok {
		return reject("missing_required:weftplane.release.digest")
	}
	if !digestPattern.MatchString(digest) {
		return reject("invalid_release_digest")
	}
	start, end := sp.GetStartTimeUnixNano(), sp.GetEndTimeUnixNano()
	if start == 0 || end == 0 || end < start {
		return reject("invalid_timing")
	}

	// Server-side stamping (§7.1): the binding's cluster wins over any
	// client claim, and the workspace comes from the binding, never the
	// wire. OTLP-only — the usage-v1 path carries release.cluster verbatim.
	attrs["weftplane.cluster"], _ = json.Marshal(b.Cluster)

	row := &store.SpanRow{
		Ts:                 time.Unix(0, int64(end)).UTC(),
		TraceID:            hex.EncodeToString(sp.GetTraceId()),
		SpanID:             hex.EncodeToString(sp.GetSpanId()),
		ParentSpanID:       hex.EncodeToString(sp.GetParentSpanId()),
		Name:               name,
		SpanKind:           int32(sp.GetKind()),
		StatusCode:         int32(sp.GetStatus().GetCode()),
		DurationNs:         int64(end - start),
		WorkspaceID:        b.WorkspaceID,
		ReleaseDigest:      digest,
		Cluster:            b.Cluster,
		Attributes:         mustJSON(attrs),
		ResourceAttributes: resJSON,
		SchemaVersion:      ingestSchemaVersion,
	}
	if st := sp.GetStatus(); st != nil {
		row.StatusMessage = st.GetMessage()
	}
	if pid, ok := attrString(attrs, "weftplane.project_id"); ok && uuidPattern.MatchString(pid) {
		p := pid
		row.ProjectID = &p
	}
	if ref, ok := attrString(attrs, "weftplane.release"); ok {
		row.ReleaseRef = ref
	}
	if et, ok := attrString(attrs, "error.type"); ok {
		row.ErrorType = et
	}

	// The token/cost subset is required only on metering spans (§5.1);
	// other kinds carry identity + timing only.
	if name == "llm.call" {
		provider, ok := attrString(attrs, "gen_ai.system")
		if !ok {
			return reject("missing_required:gen_ai.system")
		}
		model, ok := attrString(attrs, "gen_ai.request.model")
		if !ok {
			return reject("missing_required:gen_ai.request.model")
		}
		tin, ok := attrInt(attrs, "gen_ai.usage.input_tokens")
		if !ok || tin < 0 {
			return reject("invalid_gen_ai_usage")
		}
		tout, ok := attrInt(attrs, "gen_ai.usage.output_tokens")
		if !ok || tout < 0 {
			return reject("invalid_gen_ai_usage")
		}
		row.Provider, row.Model = provider, model
	}
	return row, ""
}

func kvMap(kvs []*commonpb.KeyValue) map[string]json.RawMessage {
	m := make(map[string]json.RawMessage, len(kvs))
	for _, kv := range kvs {
		if v, ok := anyToJSON(kv.GetValue()); ok {
			m[redactKey(kv.GetKey())] = v
		}
	}
	return m
}

// redactKey scrubs a credential-shaped attribute KEY (§7.2: keys are
// caller-influenced text too); collisions between scrubbed keys keep the
// last value, which is acceptable for garbage input.
func redactKey(k string) string {
	if c, did := redact.String(k); did {
		metrics.RedactionHits.WithLabelValues("span_attribute_key").Inc()
		return c
	}
	return k
}

// truncatedJSON marshals m; if the result exceeds budget the largest
// least-significant keys are dropped (deterministically, sorted order)
// until it fits and a marker attribute records the truncation. The
// marshal never HTML-escapes: escaping inflates <,>,& keys 6x over the
// byte estimate and the cap must hold under adversarial input. The
// final guard covers the residual estimate gap (control-character
// escapes) so output never exceeds budget for any input.
func truncatedJSON(m map[string]json.RawMessage, budget int) []byte {
	if b := mustJSON(m); len(b) <= budget {
		return b
	}
	metrics.SpansResourceTruncated.Inc()
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	kept := make(map[string]json.RawMessage, len(m))
	const markerOverhead = len(`,"weftplane.truncated":true`) + 1
	used := 2 // enclosing braces
	for _, k := range keys {
		size := len(k) + len(m[k]) + 4 // quotes, colon, comma
		if used+size > budget-markerOverhead {
			continue
		}
		kept[k] = m[k]
		used += size
	}
	kept["weftplane.truncated"], _ = json.Marshal(true)
	if b := mustJSON(kept); len(b) <= budget {
		return b
	}
	return []byte(`{"weftplane.truncated":true}`)
}

// anyToJSON converts an OTLP AnyValue, retaining unknown shapes by
// falling back to the JSON encoding of what we know (additive
// attributes survive under the JSON map).
func anyToJSON(v *commonpb.AnyValue) (json.RawMessage, bool) {
	marshal := func(a any) (json.RawMessage, bool) {
		b, err := json.Marshal(a)
		return b, err == nil
	}
	switch val := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return marshal(val.StringValue)
	case *commonpb.AnyValue_BoolValue:
		return marshal(val.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return marshal(val.IntValue)
	case *commonpb.AnyValue_DoubleValue:
		return marshal(val.DoubleValue)
	case *commonpb.AnyValue_BytesValue:
		return marshal(val.BytesValue) // base64, RFC 4648 via encoding/json
	case *commonpb.AnyValue_ArrayValue:
		out := make([]json.RawMessage, 0, len(val.ArrayValue.GetValues()))
		for _, el := range val.ArrayValue.GetValues() {
			e, ok := anyToJSON(el)
			if !ok {
				return nil, false
			}
			out = append(out, e)
		}
		return marshal(out)
	case *commonpb.AnyValue_KvlistValue:
		return marshal(kvMap(val.KvlistValue.GetValues()))
	default:
		return nil, false
	}
}

// scrubJSONMap redacts credential-shaped strings anywhere in the map's
// JSON tree (values, nested kvlists, arrays) and reports whether it hit.
// Keys are semantic-convention names and stay untouched.
func scrubJSONMap(m map[string]json.RawMessage) bool {
	hit := false
	for k, v := range m {
		rk := redactKey(k)
		nv, did := scrubJSON(v)
		if did {
			hit = true
		}
		if rk != k {
			delete(m, k)
			m[rk] = nv
			hit = true
			continue
		}
		m[k] = nv
	}
	return hit
}

func scrubJSON(v json.RawMessage) (json.RawMessage, bool) {
	var s string
	if json.Unmarshal(v, &s) == nil {
		if c, did := redact.String(s); did {
			b, _ := json.Marshal(c)
			return b, true
		}
		return v, false
	}
	var arr []json.RawMessage
	if json.Unmarshal(v, &arr) == nil {
		did := false
		for i, el := range arr {
			if nv, d := scrubJSON(el); d {
				arr[i] = nv
				did = true
			}
		}
		if did {
			b, _ := json.Marshal(arr)
			return b, true
		}
		return v, false
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(v, &obj) == nil {
		if d := scrubJSONMap(obj); d {
			b, _ := json.Marshal(obj)
			return b, true
		}
	}
	return v, false
}

func attrString(m map[string]json.RawMessage, key string) (string, bool) {
	v, ok := m[key]
	if !ok {
		return "", false
	}
	var s string
	if json.Unmarshal(v, &s) != nil {
		return "", false
	}
	return s, true
}

func attrInt(m map[string]json.RawMessage, key string) (int64, bool) {
	v, ok := m[key]
	if !ok {
		return 0, false
	}
	var n int64
	if json.Unmarshal(v, &n) != nil {
		return 0, false
	}
	return n, true
}

// mustJSON marshals m without HTML escaping (see truncatedJSON); the
// map holds only json.RawMessage and strings, so the error path is
// unreachable in practice.
func mustJSON(m map[string]json.RawMessage) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return []byte("{}")
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}
