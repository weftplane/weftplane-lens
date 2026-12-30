package otlp

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/settings"
)

func boolV(b bool) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: b}}
}

func aggregateSpan() *tracepb.Span {
	return &tracepb.Span{
		TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanId:            []byte{21, 22, 23, 24, 25, 26, 27, 28},
		Name:              "weftplane.ingest.aggregate",
		StartTimeUnixNano: uint64(time.Second),
		EndTimeUnixNano:   uint64(61 * time.Second),
		Attributes: []*commonpb.KeyValue{
			kv("weftplane.ingest.schema_version", intV(1)),
			kv("weftplane.release.digest", strV(testDigest)),
			kv("weftplane.ingest.aggregate", boolV(true)),
			kv("weftplane.ingest.bucket_start", strV("2026-11-21T10:00:00Z")),
			kv("weftplane.ingest.window_seconds", intV(60)),
			kv("weftplane.ingest.request_count", intV(17)),
			kv("gen_ai.system", strV("anthropic")),
			kv("gen_ai.request.model", strV("claude-haiku-5-5")),
			kv("gen_ai.usage.input_tokens", intV(1200)),
			kv("gen_ai.usage.output_tokens", intV(800)),
			kv("gen_ai.usage.cache_read_tokens", intV(200)),
			kv("gen_ai.usage.cache_write_tokens", intV(100)),
			kv("weftplane.ingest.token_source", strV("provider_reported")),
			kv("weftplane.project_id", strV(testWorkspaceID)),
			kv("weftplane.release.namespace", strV("ai-agents")),
			kv("weftplane.release.name", strV("sre-assistant")),
			kv("weftplane.cost.amount_micros", intV(123456)),
			kv("weftplane.cost.currency", strV("USD")),
			kv("weftplane.cost.price_table_version", intV(3)),
		},
	}
}

func TestConvertAggregateMeteringRecord(t *testing.T) {
	c := Convert(reqWith(aggregateSpan()), &testBinding, ConvertOptions{})
	if len(c.Rejects) != 0 {
		t.Fatalf("rejects: %+v", c.Rejects)
	}
	if len(c.Spans) != 0 || len(c.Bodies) != 0 {
		t.Fatalf("aggregate must not produce spans/bodies: spans=%d bodies=%d", len(c.Spans), len(c.Bodies))
	}
	if len(c.Usage) != 1 {
		t.Fatalf("usage rows %d", len(c.Usage))
	}
	u := c.Usage[0]
	if !u.Aggregate || u.AggregateRequests != 17 {
		t.Fatalf("aggregate flags: %v requests %d", u.Aggregate, u.AggregateRequests)
	}
	if u.Class != "model" || u.WorkspaceID != testWorkspaceID || u.ReleaseCluster != "t2" {
		t.Fatalf("identity: class=%q ws=%q cluster=%q", u.Class, u.WorkspaceID, u.ReleaseCluster)
	}
	if u.ReleaseDigest != testDigest || u.Provider != "anthropic" || u.Model != "claude-haiku-5-5" {
		t.Fatalf("release/model: %q %q %q", u.ReleaseDigest, u.Provider, u.Model)
	}
	if u.TokensIn != 1200 || u.TokensOut != 800 || u.CacheReadTokens != 200 || u.CacheWriteTokens != 100 {
		t.Fatalf("tokens: %d/%d/%d/%d", u.TokensIn, u.TokensOut, u.CacheReadTokens, u.CacheWriteTokens)
	}
	if u.UsageSource != "provider-reported" {
		t.Fatalf("token source %q", u.UsageSource)
	}
	wantTime := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	if !u.EventTime.Equal(wantTime) {
		t.Fatalf("event time %v", u.EventTime)
	}
	if u.ProjectID == nil || *u.ProjectID != testWorkspaceID {
		t.Fatalf("project id %v", u.ProjectID)
	}
	if u.ReleaseNamespace != "ai-agents" || u.ReleaseName != "sre-assistant" {
		t.Fatalf("release ref: %q/%q", u.ReleaseNamespace, u.ReleaseName)
	}
	if u.CostMicros == nil || *u.CostMicros != 123456 || u.CostCurrency == nil || *u.CostCurrency != "USD" {
		t.Fatalf("cost: %v %v", u.CostMicros, u.CostCurrency)
	}
	if u.PriceTableVersion == nil || *u.PriceTableVersion != 3 {
		t.Fatalf("price table version %v", u.PriceTableVersion)
	}
	wantKey := "2026-11-21T10:00:00Z:" + testDigest + ":claude-haiku-5-5:agg"
	if u.AggregateKey == nil || *u.AggregateKey != wantKey {
		t.Fatalf("aggregate key %v", u.AggregateKey)
	}
	wantHash := sha256.Sum256([]byte("aggregate:" + testWorkspaceID + ":" + wantKey))
	if string(u.CanonicalHash) != string(wantHash[:]) {
		t.Fatalf("canonical hash %x, want %x", u.CanonicalHash, wantHash)
	}
}

func TestConvertAggregateHashIsWorkspaceScoped(t *testing.T) {
	other := testBinding
	other.WorkspaceID = "02936d0e-8f2f-7cc0-9d55-4b6fc2a7e401"
	first := Convert(reqWith(aggregateSpan()), &testBinding, ConvertOptions{})
	second := Convert(reqWith(aggregateSpan()), &other, ConvertOptions{})
	if len(first.Usage) != 1 || len(second.Usage) != 1 {
		t.Fatalf("aggregate usage rows: %d/%d", len(first.Usage), len(second.Usage))
	}
	a, b := first.Usage[0], second.Usage[0]
	if a.AggregateKey == nil || b.AggregateKey == nil || *a.AggregateKey != *b.AggregateKey {
		t.Fatalf("same bucket/model must share aggregate key: %v vs %v", a.AggregateKey, b.AggregateKey)
	}
	if string(a.CanonicalHash) == string(b.CanonicalHash) {
		t.Fatalf("cross-workspace aggregate canonical hash collided: %x", a.CanonicalHash)
	}
	want := sha256.Sum256([]byte("aggregate:" + other.WorkspaceID + ":" + *b.AggregateKey))
	if string(b.CanonicalHash) != string(want[:]) {
		t.Fatalf("workspace-scoped hash %x, want %x", b.CanonicalHash, want)
	}
}

func TestConvertAggregateIntFlagAndUnixBucket(t *testing.T) {
	sp := aggregateSpan()
	dropAttr(sp, "weftplane.ingest.aggregate")
	dropAttr(sp, "weftplane.ingest.bucket_start")
	dropAttr(sp, "weftplane.ingest.token_source")
	sp.Attributes = append(sp.Attributes,
		kv("weftplane.ingest.aggregate", intV(1)),
		kv("weftplane.ingest.bucket_start", intV(1795255200)),
	)
	c := Convert(reqWith(sp), &testBinding, ConvertOptions{})
	if len(c.Rejects) != 0 || len(c.Usage) != 1 {
		t.Fatalf("rows=%d rejects=%+v", len(c.Usage), c.Rejects)
	}
	if !c.Usage[0].EventTime.Equal(time.Unix(1795255200, 0).UTC()) {
		t.Fatalf("unix bucket start %v", c.Usage[0].EventTime)
	}
	if c.Usage[0].UsageSource != "estimated" {
		t.Fatalf("default usage source %q", c.Usage[0].UsageSource)
	}
}

func TestConvertAggregateRejects(t *testing.T) {
	cases := map[string]func(*tracepb.Span){
		"missing_required:weftplane.ingest.bucket_start": func(sp *tracepb.Span) {
			dropAttr(sp, "weftplane.ingest.bucket_start")
		},
		"missing_required:weftplane.ingest.window_seconds": func(sp *tracepb.Span) {
			dropAttr(sp, "weftplane.ingest.window_seconds")
		},
		"missing_required:weftplane.ingest.request_count": func(sp *tracepb.Span) {
			dropAttr(sp, "weftplane.ingest.request_count")
		},
		"invalid_aggregate_window": func(sp *tracepb.Span) {
			setIntAttr(sp, "weftplane.ingest.window_seconds", 120)
		},
		"invalid_aggregate_requests": func(sp *tracepb.Span) {
			setIntAttr(sp, "weftplane.ingest.request_count", -1)
		},
		"invalid_usage_source": func(sp *tracepb.Span) {
			setStrAttr(sp, "weftplane.ingest.token_source", "guessed")
		},
		"invalid_gen_ai_usage": func(sp *tracepb.Span) {
			setIntAttr(sp, "gen_ai.usage.input_tokens", -1)
		},
		"invalid_project_id": func(sp *tracepb.Span) {
			setStrAttr(sp, "weftplane.project_id", "not-a-uuid")
		},
		"invalid_release_digest": func(sp *tracepb.Span) {
			setStrAttr(sp, "weftplane.release.digest", "nope")
		},
		"invalid_cost": func(sp *tracepb.Span) {
			dropAttr(sp, "weftplane.cost.currency")
		},
	}
	for want, mutate := range cases {
		sp := aggregateSpan()
		mutate(sp)
		c := Convert(reqWith(sp), &testBinding, ConvertOptions{})
		if len(c.Usage) != 0 || len(c.Rejects) != 1 || c.Rejects[0].Reason != want {
			t.Fatalf("want reject %q, got usage=%d rejects=%+v", want, len(c.Usage), c.Rejects)
		}
	}
}

func setIntAttr(sp *tracepb.Span, key string, n int64) {
	for _, a := range sp.Attributes {
		if a.Key == key {
			a.Value = intV(n)
			return
		}
	}
	sp.Attributes = append(sp.Attributes, kv(key, intV(n)))
}

func setStrAttr(sp *tracepb.Span, key, s string) {
	for _, a := range sp.Attributes {
		if a.Key == key {
			a.Value = strV(s)
			return
		}
	}
	sp.Attributes = append(sp.Attributes, kv(key, strV(s)))
}

func bodyTestSettings(t *testing.T, ws string, s settings.Settings, now time.Time) *settings.Cache {
	t.Helper()
	cache := settings.NewCache(60 * time.Second).WithClock(func() time.Time { return now })
	cache.Put(ws, s, now)
	return cache
}

func TestConvertBodyOptInRedactsAndPrefersCanonical(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache := bodyTestSettings(t, testWorkspaceID, settings.Settings{StoreBodies: true, RetentionDays: 14}, now)
	sp := testSpan()
	const secret = "sk-ant-api03-VERYSECRETKEYVALUE99"
	sp.Attributes = append(sp.Attributes,
		kv("weftplane.body.prompt", strV("call provider with "+secret+" please")),
		kv("gen_ai.prompt", strV("alias prompt must lose")),
		kv("weftplane.body.completion", strV("plain completion")),
	)
	c := Convert(reqWith(sp), &testBinding, ConvertOptions{Settings: cache})
	if len(c.Rejects) != 0 || len(c.Spans) != 1 {
		t.Fatalf("rows=%d rejects=%+v", len(c.Spans), c.Rejects)
	}
	if len(c.Bodies) != 2 {
		t.Fatalf("bodies %d: %+v", len(c.Bodies), c.Bodies)
	}
	var prompt, completion bool
	for _, b := range c.Bodies {
		if strings.Contains(b.BodyRedacted, secret) || strings.Contains(b.BodyRedacted, "alias prompt") {
			t.Fatalf("body leaked: %q", b.BodyRedacted)
		}
		if b.RedactionRuleset != 2 || b.WorkspaceID != testWorkspaceID || b.RetentionDays != 14 || b.Truncated {
			t.Fatalf("body metadata: %+v", b)
		}
		if b.CharCount != len([]rune(b.BodyRedacted)) {
			t.Fatalf("char count %d for %q", b.CharCount, b.BodyRedacted)
		}
		switch b.Kind {
		case "prompt":
			prompt = true
			if !strings.Contains(b.BodyRedacted, "[REDACTED:credential_provider_key]") {
				t.Fatalf("prompt not redacted: %q", b.BodyRedacted)
			}
		case "completion":
			completion = true
			if b.BodyRedacted != "plain completion" {
				t.Fatalf("completion %q", b.BodyRedacted)
			}
		}
	}
	if !prompt || !completion {
		t.Fatalf("expected prompt+completion bodies, got %+v", c.Bodies)
	}
	var attrs map[string]json.RawMessage
	if err := json.Unmarshal(c.Spans[0].Attributes, &attrs); err != nil {
		t.Fatalf("attributes: %v", err)
	}
	for _, k := range []string{"weftplane.body.prompt", "gen_ai.prompt", "weftplane.body.completion"} {
		if _, ok := attrs[k]; ok {
			t.Fatalf("body attr %q must not be stored generically", k)
		}
	}
}

func TestConvertBodyDisabledAndStaleFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	sp := testSpan()
	sp.Attributes = append(sp.Attributes, kv("weftplane.body.prompt", strV("secret prompt")))

	disabled := bodyTestSettings(t, testWorkspaceID, settings.Settings{StoreBodies: false, RetentionDays: 30}, now)
	c := Convert(reqWith(sp), &testBinding, ConvertOptions{Settings: disabled})
	if len(c.Bodies) != 0 || len(c.Spans) != 1 {
		t.Fatalf("disabled opt-in: bodies=%d spans=%d", len(c.Bodies), len(c.Spans))
	}

	cur := now
	staleCache := settings.NewCache(60 * time.Second).WithClock(func() time.Time { return cur })
	staleCache.Put(testWorkspaceID, settings.Settings{StoreBodies: true, RetentionDays: 30}, now)
	cur = now.Add(61 * time.Second)
	before := testutil.ToFloat64(metrics.SettingsStale)
	c = Convert(reqWith(sp), &testBinding, ConvertOptions{Settings: staleCache})
	if len(c.Bodies) != 0 || len(c.Spans) != 1 {
		t.Fatalf("stale settings must fail closed: bodies=%d spans=%d", len(c.Bodies), len(c.Spans))
	}
	if got := testutil.ToFloat64(metrics.SettingsStale) - before; got != 1 {
		t.Fatalf("stale metric delta %v, want 1", got)
	}
}

func TestConvertBodyTruncatesUTF8(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache := bodyTestSettings(t, testWorkspaceID, settings.Settings{StoreBodies: true}, now)
	sp := testSpan()
	long := strings.Repeat("é", maxSpanBodyBytes)
	sp.Attributes = append(sp.Attributes, kv("weftplane.body.prompt", strV(long)))
	c := Convert(reqWith(sp), &testBinding, ConvertOptions{Settings: cache})
	if len(c.Rejects) != 0 || len(c.Bodies) != 1 {
		t.Fatalf("bodies=%d rejects=%+v", len(c.Bodies), c.Rejects)
	}
	b := c.Bodies[0]
	if !b.Truncated {
		t.Fatal("expected truncation")
	}
	if len(b.BodyRedacted) > maxSpanBodyBytes {
		t.Fatalf("truncated body %d bytes > cap %d", len(b.BodyRedacted), maxSpanBodyBytes)
	}
	if b.RetentionDays != 7 {
		t.Fatalf("default retention %d", b.RetentionDays)
	}
	if b.CharCount != maxSpanBodyBytes/2 {
		t.Fatalf("char count %d, want %d", b.CharCount, maxSpanBodyBytes/2)
	}
}
