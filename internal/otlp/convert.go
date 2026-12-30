package otlp

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"time"
	"unicode/utf8"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/redact"
	"github.com/weftplane/weftplane-lens/internal/settings"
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
	maxSpanBodyBytes      = 16 << 10
)

var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// IngestReject carries one dropped span's position in the export and its
// stable reason (surfaced via partial_success and metrics).
type IngestReject struct {
	Index  int
	Reason string
}

// ConvertOptions carries per-export context. Settings is nil in tests and
// when the snapshot is unavailable, which makes body storage fail closed.
type ConvertOptions struct {
	Settings *settings.Cache
}

// Converted is the full result of one OTLP export: spans, aggregate
// metering rows, opt-in bodies, and per-span rejects.
type Converted struct {
	Spans   []store.SpanRow
	Usage   []store.UsageRow
	Bodies  []store.SpanBodyRow
	Rejects []IngestReject
}

// ConvertSpans maps an export request to persistable span rows, applying
// the §7.2 redaction defense-in-depth pass, the §7.1 server-side stamping,
// and §5.1 validation. Dropped spans come back as rejects aligned to
// export order; they never reach the store. Compatibility wrapper — the
// service uses Convert so aggregate rows and bodies are retained.
func ConvertSpans(req *collectorpb.ExportTraceServiceRequest, b *Binding) ([]store.SpanRow, []IngestReject) {
	c := Convert(req, b, ConvertOptions{})
	return c.Spans, c.Rejects
}

// Convert is the full conversion pipeline shared by gRPC and HTTP.
func Convert(req *collectorpb.ExportTraceServiceRequest, b *Binding, opts ConvertOptions) Converted {
	var out Converted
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
					out.Rejects = append(out.Rejects, IngestReject{Index: idx, Reason: rejectReason("export_size")})
					idx++
					continue
				}
				row, usage, bodies, reason := convertSpan(resJSON, sp, b, opts)
				if reason != "" {
					out.Rejects = append(out.Rejects, IngestReject{Index: idx, Reason: reason})
				} else {
					if row != nil {
						out.Spans = append(out.Spans, *row)
					}
					if usage != nil {
						out.Usage = append(out.Usage, *usage)
					}
					out.Bodies = append(out.Bodies, bodies...)
				}
				idx++
			}
		}
	}
	return out
}

func rejectReason(reason string) string {
	metrics.SpansRejected.WithLabelValues(reason).Inc()
	return reason
}

type bodyInput struct {
	kind string
	text string
}

// bodyAttrOrder is deterministic: the canonical weftplane.body.* names win
// over the gen_ai.* aliases when both are present.
var bodyAttrOrder = []struct {
	key  string
	kind string
}{
	{"weftplane.body.prompt", "prompt"},
	{"weftplane.body.completion", "completion"},
	{"weftplane.body.tool_input", "tool_input"},
	{"weftplane.body.tool_output", "tool_output"},
	{"gen_ai.prompt", "prompt"},
	{"gen_ai.completion", "completion"},
}

// extractBodyInputs removes body attributes from the span attributes map
// (they are never stored as generic attributes) and returns their raw text
// for the opt-in body path.
func extractBodyInputs(attrs map[string]json.RawMessage) []bodyInput {
	var out []bodyInput
	seen := make(map[string]bool, len(bodyAttrOrder))
	for _, b := range bodyAttrOrder {
		v, ok := attrs[b.key]
		if !ok {
			continue
		}
		delete(attrs, b.key)
		if seen[b.kind] {
			continue
		}
		seen[b.kind] = true
		var s string
		if json.Unmarshal(v, &s) == nil {
			out = append(out, bodyInput{kind: b.kind, text: s})
		} else {
			out = append(out, bodyInput{kind: b.kind, text: string(v)})
		}
	}
	return out
}

// convertSpan validates and maps one span. Event time is the span END
// time (§5.1); the scrub pass runs before anything downstream sees the
// free text. Aggregate metering spans produce a UsageRow instead of a
// SpanRow. The reason return value is non-empty exactly when the record is
// dropped.
func convertSpan(resJSON []byte, sp *tracepb.Span, b *Binding, opts ConvertOptions) (*store.SpanRow, *store.UsageRow, []store.SpanBodyRow, string) {
	attrs := kvMap(sp.GetAttributes())
	bodyInputs := extractBodyInputs(attrs)
	if scrubJSONMap(attrs) {
		metrics.RedactionHits.WithLabelValues("span_attributes").Inc()
	}
	name := sp.GetName()
	if c, did := redact.String(name); did {
		name = c
		metrics.RedactionHits.WithLabelValues("span_name").Inc()
	}
	statusMsg := ""
	if st := sp.GetStatus(); st != nil && st.GetMessage() != "" {
		if c, did := redact.String(st.GetMessage()); did {
			st.Message = c
			metrics.RedactionHits.WithLabelValues("span_status_message").Inc()
		}
		statusMsg = st.GetMessage()
	}

	// Server-side stamping (§7.1): the binding's cluster wins over any
	// client claim, and the workspace comes from the binding, never the
	// wire. OTLP-only — the usage-v1 path carries release.cluster verbatim.
	attrs["weftplane.cluster"], _ = json.Marshal(b.Cluster)
	attrsJSON := mustJSON(attrs)

	if spanLeak(name, statusMsg, attrsJSON, resJSON) {
		metrics.RedactionLeakSuspected.Inc()
		return nil, nil, nil, rejectReason("redaction_leak_suspected")
	}

	if isAggregate(attrs) {
		usage, reason := convertAggregate(attrs, b)
		if reason != "" {
			return nil, nil, nil, rejectReason(reason)
		}
		return nil, usage, nil, ""
	}

	reject := func(reason string) (*store.SpanRow, *store.UsageRow, []store.SpanBodyRow, string) {
		return nil, nil, nil, rejectReason(reason)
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
		return nil, nil, nil, "unsupported_schema_version:" + v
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
		Attributes:         attrsJSON,
		ResourceAttributes: resJSON,
		SchemaVersion:      ingestSchemaVersion,
		StatusMessage:      statusMsg,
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
		if tin, ok := attrInt(attrs, "gen_ai.usage.input_tokens"); !ok || tin < 0 {
			return reject("invalid_gen_ai_usage")
		}
		if tout, ok := attrInt(attrs, "gen_ai.usage.output_tokens"); !ok || tout < 0 {
			return reject("invalid_gen_ai_usage")
		}
		row.Provider, row.Model = provider, model
	}

	var bodies []store.SpanBodyRow
	if len(bodyInputs) > 0 && opts.Settings != nil {
		storeBodies, retentionDays := opts.Settings.BodyPolicy(b.WorkspaceID)
		if storeBodies {
			for _, bi := range bodyInputs {
				if bi.text == "" {
					continue
				}
				redacted, hits := redact.Apply(bi.text)
				if len(hits) > 0 {
					metrics.RedactionHits.WithLabelValues("span_body").Inc()
				}
				if redact.ContainsCredential(redacted) {
					metrics.RedactionLeakSuspected.Inc()
					return nil, nil, nil, rejectReason("redaction_leak_suspected")
				}
				stored, truncated := truncateUTF8(redacted, maxSpanBodyBytes)
				bodies = append(bodies, store.SpanBodyRow{
					Ts:               row.Ts,
					TraceID:          row.TraceID,
					SpanID:           row.SpanID,
					WorkspaceID:      row.WorkspaceID,
					Kind:             bi.kind,
					BodyRedacted:     stored,
					RedactionRuleset: redact.RulesetVersion,
					CharCount:        utf8.RuneCountInString(stored),
					Truncated:        truncated,
					RetentionDays:    int16(retentionDays),
				})
			}
		}
	}

	return row, nil, bodies, ""
}

func isAggregate(attrs map[string]json.RawMessage) bool {
	v, ok := attrs["weftplane.ingest.aggregate"]
	if !ok {
		return false
	}
	var b bool
	if json.Unmarshal(v, &b) == nil && b {
		return true
	}
	var n int64
	if json.Unmarshal(v, &n) == nil && n == 1 {
		return true
	}
	return false
}

// convertAggregate maps a 1-minute Gateway-metered aggregate span (§5.2)
// to a usage_records row. dedup_key = {bucket_start}:{release_digest}:{model}:agg;
// canonical hash is derived from that key so redelivery is a no-op and the
// aggregate never collides with per-request dedup keys.
func convertAggregate(attrs map[string]json.RawMessage, b *Binding) (*store.UsageRow, string) {
	version, ok := attrInt(attrs, "weftplane.ingest.schema_version")
	if !ok {
		return nil, "missing_required:weftplane.ingest.schema_version"
	}
	if version != ingestSchemaVersion {
		v := fmt.Sprintf("%d", version)
		metrics.SchemaRejected.WithLabelValues(v).Inc()
		return nil, "unsupported_schema_version:" + v
	}
	digest, ok := attrString(attrs, "weftplane.release.digest")
	if !ok {
		return nil, "missing_required:weftplane.release.digest"
	}
	if !digestPattern.MatchString(digest) {
		return nil, "invalid_release_digest"
	}
	bucketStart, ok := attrTime(attrs, "weftplane.ingest.bucket_start")
	if !ok {
		return nil, "missing_required:weftplane.ingest.bucket_start"
	}
	window, ok := attrInt(attrs, "weftplane.ingest.window_seconds")
	if !ok {
		return nil, "missing_required:weftplane.ingest.window_seconds"
	}
	if window != 60 {
		return nil, "invalid_aggregate_window"
	}
	requests, ok := attrInt(attrs, "weftplane.ingest.request_count")
	if !ok {
		return nil, "missing_required:weftplane.ingest.request_count"
	}
	if requests < 0 {
		return nil, "invalid_aggregate_requests"
	}
	provider, ok := attrString(attrs, "gen_ai.system")
	if !ok || provider == "" {
		return nil, "missing_required:gen_ai.system"
	}
	model, ok := attrString(attrs, "gen_ai.request.model")
	if !ok || model == "" {
		return nil, "missing_required:gen_ai.request.model"
	}
	tin, ok := attrInt(attrs, "gen_ai.usage.input_tokens")
	if !ok || tin < 0 {
		return nil, "invalid_gen_ai_usage"
	}
	tout, ok := attrInt(attrs, "gen_ai.usage.output_tokens")
	if !ok || tout < 0 {
		return nil, "invalid_gen_ai_usage"
	}
	cacheRead, ok := attrInt(attrs, "gen_ai.usage.cache_read_tokens")
	if !ok {
		cacheRead = 0
	}
	if cacheRead < 0 {
		return nil, "invalid_gen_ai_usage"
	}
	cacheWrite, ok := attrInt(attrs, "gen_ai.usage.cache_write_tokens")
	if !ok {
		cacheWrite = 0
	}
	if cacheWrite < 0 {
		return nil, "invalid_gen_ai_usage"
	}
	usageSource := "estimated"
	if ts, ok := attrString(attrs, "weftplane.ingest.token_source"); ok {
		switch ts {
		case "", "estimated":
			usageSource = "estimated"
		case "provider-reported", "provider_reported":
			usageSource = "provider-reported"
		default:
			return nil, "invalid_usage_source"
		}
	}

	row := &store.UsageRow{
		UsageSchemaVersion: ingestSchemaVersion,
		EventTime:          bucketStart,
		Class:              "model",
		WorkspaceID:        b.WorkspaceID,
		ReleaseCluster:     b.Cluster,
		ReleaseDigest:      digest,
		Provider:           provider,
		Model:              model,
		TokensIn:           tin,
		TokensOut:          tout,
		CacheReadTokens:    cacheRead,
		CacheWriteTokens:   cacheWrite,
		UsageSource:        usageSource,
		BudgetScopes:       []byte("[]"),
		Raw:                mustJSON(attrs),
		Aggregate:          true,
		AggregateRequests:  requests,
	}
	if pid, ok := attrString(attrs, "weftplane.project_id"); ok && pid != "" {
		if !uuidPattern.MatchString(pid) {
			return nil, "invalid_project_id"
		}
		row.ProjectID = &pid
	}
	if ns, ok := attrString(attrs, "weftplane.release.namespace"); ok {
		row.ReleaseNamespace = ns
	}
	if nm, ok := attrString(attrs, "weftplane.release.name"); ok {
		row.ReleaseName = nm
	}
	if amountRaw, hasAmount := attrs["weftplane.cost.amount_micros"]; hasAmount {
		var amount int64
		if err := json.Unmarshal(amountRaw, &amount); err != nil || amount < 0 {
			return nil, "invalid_cost"
		}
		currency, ok := attrString(attrs, "weftplane.cost.currency")
		if !ok || currency == "" {
			return nil, "invalid_cost"
		}
		row.CostMicros = &amount
		row.CostCurrency = &currency
		if verRaw, hasVer := attrs["weftplane.cost.price_table_version"]; hasVer {
			var ver int64
			if err := json.Unmarshal(verRaw, &ver); err != nil || ver < 1 {
				return nil, "invalid_cost"
			}
			v := int32(ver)
			row.PriceTableVersion = &v
		}
	} else if _, hasCurrency := attrs["weftplane.cost.currency"]; hasCurrency {
		return nil, "invalid_cost"
	}

	dedupKey := bucketStart.UTC().Format(time.RFC3339) + ":" + digest + ":" + model + ":agg"
	row.AggregateKey = &dedupKey
	hash := sha256.Sum256([]byte("aggregate:" + b.WorkspaceID + ":" + dedupKey))
	row.CanonicalHash = hash[:]
	return row, ""
}

func attrTime(m map[string]json.RawMessage, key string) (time.Time, bool) {
	v, ok := m[key]
	if !ok {
		return time.Time{}, false
	}
	var s string
	if json.Unmarshal(v, &s) == nil {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return time.Time{}, false
		}
		return t.UTC(), true
	}
	var n int64
	if json.Unmarshal(v, &n) == nil {
		if n > 1e15 {
			return time.Unix(0, n).UTC(), true
		}
		return time.Unix(n, 0).UTC(), true
	}
	return time.Time{}, false
}

func spanLeak(parts ...any) bool {
	for _, p := range parts {
		switch v := p.(type) {
		case string:
			if redact.ContainsCredential(v) {
				return true
			}
		case []byte:
			if redact.ContainsCredentialJSON(v) {
				return true
			}
		}
	}
	return false
}

func truncateUTF8(s string, max int) (string, bool) {
	if len(s) <= max {
		return s, false
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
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

// scrubJSONMap redacts credential-shaped and PII-shaped strings anywhere
// in the map's JSON tree (values, nested kvlists, arrays) and reports
// whether it hit. Keys are scrubbed via redactKey in kvMap.
func scrubJSONMap(m map[string]json.RawMessage) bool {
	hit := false
	for k, v := range m {
		nv, did := scrubJSON(v)
		if did {
			hit = true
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
