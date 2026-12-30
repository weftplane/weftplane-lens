package otlp

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

const testWorkspaceID = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a1"

var testBinding = Binding{Token: "t2-secret", Cluster: "t2", WorkspaceID: testWorkspaceID}

const testDigest = "sha256:7f3a1b0c9d8e2f4a6b8c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a"

func kv(key string, v *commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: v}
}

func strV(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

func intV(n int64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: n}}
}

// testSpan is a conforming llm.call metering span (§5.1).
func testSpan() *tracepb.Span {
	return &tracepb.Span{
		TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanId:            []byte{21, 22, 23, 24, 25, 26, 27, 28},
		Name:              "llm.call",
		Kind:              tracepb.Span_SPAN_KIND_CLIENT,
		StartTimeUnixNano: uint64(time.Second),
		EndTimeUnixNano:   uint64(3 * time.Second),
		Attributes: []*commonpb.KeyValue{
			kv("weftplane.ingest.schema_version", intV(1)),
			kv("weftplane.release.digest", strV(testDigest)),
			kv("weftplane.cluster", strV("client-claimed")),
			kv("gen_ai.system", strV("anthropic")),
			kv("gen_ai.request.model", strV("claude-haiku-5-5")),
			kv("gen_ai.usage.input_tokens", intV(120)),
			kv("gen_ai.usage.output_tokens", intV(80)),
		},
	}
}

func reqWith(spans ...*tracepb.Span) *collectorpb.ExportTraceServiceRequest {
	return &collectorpb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{kv("service.name", strV("agent"))},
			},
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}},
		}},
	}
}

func dropAttr(sp *tracepb.Span, key string) {
	for i, a := range sp.Attributes {
		if a.Key == key {
			sp.Attributes = append(sp.Attributes[:i], sp.Attributes[i+1:]...)
			return
		}
	}
}

func TestConvertValidLLMCall(t *testing.T) {
	rows, rejects := ConvertSpans(reqWith(testSpan()), &testBinding)
	if len(rejects) != 0 {
		t.Fatalf("rejects: %+v", rejects)
	}
	if len(rows) != 1 {
		t.Fatalf("rows %d", len(rows))
	}
	row := rows[0]
	if row.TraceID != "0102030405060708090a0b0c0d0e0f10" || row.SpanID != "15161718191a1b1c" {
		t.Fatalf("hex ids: %s/%s", row.TraceID, row.SpanID)
	}
	// Server-side stamping wins: the client's weftplane.cluster claim is
	// overwritten (§7.1), and the workspace comes from the binding.
	if row.Cluster != "t2" || row.WorkspaceID != testWorkspaceID {
		t.Fatalf("stamp: cluster %q workspace %q", row.Cluster, row.WorkspaceID)
	}
	var attrs map[string]json.RawMessage
	if err := json.Unmarshal(row.Attributes, &attrs); err != nil {
		t.Fatalf("attributes: %v", err)
	}
	var stamped string
	if err := json.Unmarshal(attrs["weftplane.cluster"], &stamped); err != nil || stamped != "t2" {
		t.Fatalf("stamped attr %q err %v", attrs["weftplane.cluster"], err)
	}
	if row.Provider != "anthropic" || row.Model != "claude-haiku-5-5" {
		t.Fatalf("metering subset not extracted: %s/%s", row.Provider, row.Model)
	}
	if row.DurationNs != int64(2*time.Second) {
		t.Fatalf("duration %d", row.DurationNs)
	}
	if row.Ts != time.Unix(0, int64(3*time.Second)).UTC() {
		t.Fatalf("event time must be span end: %v", row.Ts)
	}
	if row.ReleaseDigest != testDigest {
		t.Fatalf("digest %q", row.ReleaseDigest)
	}
}

func TestConvertRejects(t *testing.T) {
	cases := map[string]func(*tracepb.Span){
		"missing_required:weftplane.release.digest": func(sp *tracepb.Span) {
			dropAttr(sp, "weftplane.release.digest")
		},
		"invalid_release_digest": func(sp *tracepb.Span) {
			for _, a := range sp.Attributes {
				if a.Key == "weftplane.release.digest" {
					a.Value = strV("not-a-digest")
				}
			}
		},
		"missing_required:gen_ai.system": func(sp *tracepb.Span) {
			dropAttr(sp, "gen_ai.system")
		},
		"missing_required:gen_ai.request.model": func(sp *tracepb.Span) {
			dropAttr(sp, "gen_ai.request.model")
		},
		"invalid_gen_ai_usage": func(sp *tracepb.Span) {
			dropAttr(sp, "gen_ai.usage.input_tokens")
		},
		"invalid_timing": func(sp *tracepb.Span) {
			sp.EndTimeUnixNano = 0
		},
	}
	for want, mutate := range cases {
		sp := testSpan()
		mutate(sp)
		rows, rejects := ConvertSpans(reqWith(sp), &testBinding)
		if len(rows) != 0 || len(rejects) != 1 || rejects[0].Reason != want {
			t.Fatalf("want reject %q, got rows=%d rejects=%+v", want, len(rows), rejects)
		}
	}
}

func TestConvertUnknownSchemaVersionSkips(t *testing.T) {
	sp := testSpan()
	for _, a := range sp.Attributes {
		if a.Key == "weftplane.ingest.schema_version" {
			a.Value = intV(2)
		}
	}
	_, rejects := ConvertSpans(reqWith(sp), &testBinding)
	if len(rejects) != 1 || rejects[0].Reason != "unsupported_schema_version:2" {
		t.Fatalf("rejects %+v", rejects)
	}
}

// TestConvertNonMeteringKinds: agent.run/tool.call carry identity + timing
// only; the token/cost subset is llm.call's requirement (§5.1).
func TestConvertNonMeteringKinds(t *testing.T) {
	sp := testSpan()
	sp.Name = "tool.call"
	dropAttr(sp, "gen_ai.system")
	dropAttr(sp, "gen_ai.request.model")
	dropAttr(sp, "gen_ai.usage.input_tokens")
	dropAttr(sp, "gen_ai.usage.output_tokens")
	rows, rejects := ConvertSpans(reqWith(sp), &testBinding)
	if len(rejects) != 0 || len(rows) != 1 {
		t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
	}
	if rows[0].Provider != "" || rows[0].Model != "" {
		t.Fatal("metering fields must stay empty on non-metering kinds")
	}
}

// TestConvertScrubbed is the §7.2 defense-in-depth regression: a credential
// planted in an attribute (including nested shapes) is redacted before
// persistence; benign values pass byte-identical. Covers BOTH surfaces the
// pipeline persists: span attributes AND resource attributes (values and
// nested kvlist values — resource values were the historic
// blind spot).
func TestConvertScrubbed(t *testing.T) {
	sp := testSpan()
	const secret = "sk-ant-api03-VERYSECRETKEYVALUE99"
	sp.Attributes = append(sp.Attributes,
		kv("weftplane.agent.name", strV("assistant x-api-key: "+secret)),
		kv("agent.tags", &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{
			ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{strV("bearer " + secret)}},
		}}),
		// A credential pasted as a KEY must not persist verbatim either.
		kv("x-api-key "+secret, strV("value")),
	)
	req := reqWith(sp)
	req.ResourceSpans[0].Resource.Attributes = append(
		req.ResourceSpans[0].Resource.Attributes,
		// Credential as a resource-attribute VALUE (top level).
		kv("deployment.environment.description", strV("staging bearer "+secret)),
		// And inside a nested kvlist value.
		kv("weftplane.metadata", &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{
			KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
				kv("auth", strV("Bearer "+secret)),
			}},
		}}),
	)
	rows, rejects := ConvertSpans(req, &testBinding)
	if len(rejects) != 0 || len(rows) != 1 {
		t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
	}
	attrs := string(rows[0].Attributes)
	if strings.Contains(attrs, secret) {
		t.Fatal("credential survived in attributes")
	}
	if !strings.Contains(attrs, "[REDACTED:credential_") {
		t.Fatal("scrub sentinel missing")
	}
	if !strings.Contains(attrs, `"weftplane.cluster":"t2"`) {
		t.Fatal("server-side stamp missing from attributes")
	}
	res := string(rows[0].ResourceAttributes)
	if strings.Contains(res, secret) {
		t.Fatalf("credential survived in resource attributes: %s", res)
	}
	if !strings.Contains(res, "[REDACTED:credential_") {
		t.Fatal("resource-attribute scrub sentinel missing")
	}
	if !strings.Contains(res, `"service.name":"agent"`) {
		t.Fatal("benign resource attribute must pass byte-identical")
	}
}

// TestConvertResourceAttrsCapped pins the amplification fix: an
// oversized resource payload is truncated to the per-row cap with a
// marker, deterministically, and never duplicated at full size.
func TestConvertResourceAttrsCapped(t *testing.T) {
	req := reqWith(testSpan(), testSpan())
	req.ResourceSpans[0].Resource.Attributes = append(
		req.ResourceSpans[0].Resource.Attributes,
		kv("pad", strV(strings.Repeat("x", maxResourceAttrsBytes))),
	)
	rows, rejects := ConvertSpans(req, &testBinding)
	if len(rejects) != 0 || len(rows) != 2 {
		t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
	}
	for i, row := range rows {
		if len(row.ResourceAttributes) > maxResourceAttrsBytes {
			t.Fatalf("row %d resource attrs %d > cap", i, len(row.ResourceAttributes))
		}
		if !strings.Contains(string(row.ResourceAttributes), `"weftplane.truncated":true`) {
			t.Fatalf("row %d truncation marker missing: %s", i, row.ResourceAttributes)
		}
		if !strings.Contains(string(row.ResourceAttributes), `"service.name":"agent"`) {
			t.Fatalf("row %d small keys must survive truncation", i)
		}
	}
	if string(rows[0].ResourceAttributes) != string(rows[1].ResourceAttributes) {
		t.Fatal("truncation must be deterministic across rows of one resource")
	}
}

// TestConvertExportSizeCap pins the spans-per-export cap: spans beyond
// it drop with export_size via partial_success, never a failed status.
func TestConvertExportSizeCap(t *testing.T) {
	spans := make([]*tracepb.Span, maxSpansPerExport+2)
	for i := range spans {
		spans[i] = testSpan()
	}
	rows, rejects := ConvertSpans(reqWith(spans...), &testBinding)
	if len(rows) != maxSpansPerExport {
		t.Fatalf("rows %d, want cap", len(rows))
	}
	if len(rejects) != 2 ||
		rejects[0].Reason != "export_size" || rejects[0].Index != maxSpansPerExport {
		t.Fatalf("rejects %+v", rejects)
	}
}

// TestConvertResourceAttrsCapHoldAdversarial pins the HTML-escape
// undercount fix: keys and values crafted to expand under JSON encoding
// (HTML-escapable bytes, control characters) must never push the
// persisted resource payload past the cap. The second resource drives
// the estimate gap itself — control-character keys fit the byte
// estimate but expand 6x on encode, exercising the final guaranteed
// marker-only hold.
func TestConvertResourceAttrsCapHoldAdversarial(t *testing.T) {
	sp := testSpan()
	req := &collectorpb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{
		{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kv("service.name", strV("agent")),
				kv(strings.Repeat("<>&", 20000), strV("x")),
				kv("pad", strV(strings.Repeat("y", maxResourceAttrsBytes))),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{sp}}},
		},
		{
			Resource: &resourcepb.Resource{Attributes: func() []*commonpb.KeyValue {
				attrs := []*commonpb.KeyValue{kv("service.name", strV("agent"))}
				// ~100 distinct control-character keys that fit the byte
				// estimate but expand 6x under mandatory \u00XX escaping
				// (SetEscapeHTML(false) does not cover these) — the final
				// guard's exact trigger shape.
				for i := 0; i < 100; i++ {
					attrs = append(attrs, kv(
						strings.Repeat("\x01", 294)+fmt.Sprintf("%06d", i),
						strV(strings.Repeat("\x02", 10)),
					))
				}
				return attrs
			}()},
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{testSpan()}}},
		},
	}}
	rows, rejects := ConvertSpans(req, &testBinding)
	if len(rejects) != 0 || len(rows) != 2 {
		t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
	}
	for i, row := range rows {
		if len(row.ResourceAttributes) > maxResourceAttrsBytes {
			t.Fatalf("row %d resource attrs %d > cap %d", i, len(row.ResourceAttributes), maxResourceAttrsBytes)
		}
		if !strings.Contains(string(row.ResourceAttributes), `"weftplane.truncated":true`) {
			t.Fatalf("row %d truncation marker missing: %s", i, row.ResourceAttributes)
		}
	}
}
