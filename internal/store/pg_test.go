package store

// DB-backed integration tests (real SQL, real constraints). One postgres
// testcontainer per package run; tests use distinct records so they stay
// order-independent. Skipped (not failed) when no docker daemon is
// reachable, so the unit suite still runs anywhere; migrations failing on
// a started container is a hard error.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var pgState struct {
	sync.Mutex
	st       *Store
	startErr error // docker/container unavailable → skip
	fatalErr error // container up but migrate failed → fail
	failed   bool
}

func testStore(t *testing.T) *Store {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test: skipped with -short")
	}
	pgState.Lock()
	defer pgState.Unlock()
	if !pgState.failed {
		pgState.failed = true
		pgState.st, pgState.startErr, pgState.fatalErr = startPG()
	}
	switch {
	case pgState.fatalErr != nil:
		t.Fatalf("postgres integration: %v", pgState.fatalErr)
	case pgState.startErr != nil:
		t.Skipf("postgres testcontainer unavailable: %v", pgState.startErr)
	}
	return pgState.st
}

func startPG() (st *Store, startErr, fatalErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	pgc, err := postgres.Run(ctx, "postgres:17-alpine",
		postgres.WithDatabase("weftplane_test"),
		postgres.WithUsername("weft"),
		postgres.WithPassword("weft"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("container start: %w", err), nil
	}
	dsn, err := pgc.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return nil, nil, fmt.Errorf("container dsn: %w", err)
	}
	st, err = New(ctx, dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("connect: %w", err)
	}
	if err := st.Migrate(ctx); err != nil {
		return nil, nil, fmt.Errorf("migrate: %w", err)
	}
	return st, nil, nil
}

func fixtureRow(hash string) UsageRow {
	project := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a2"
	cost := int64(2400)
	currency := "USD"
	ptv := int32(3)
	mode := "gateway"
	return UsageRow{
		CanonicalHash:      []byte(hash),
		UsageSchemaVersion: 1,
		EventTime:          time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC),
		RequestID:          "req-" + hash,
		TraceID:            "5b8efff798038103d269b6d846380b6a",
		Class:              "model",
		WorkspaceID:        "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a1",
		ProjectID:          &project,
		ReleaseCluster:     "dev",
		ReleaseNamespace:   "ai-agents",
		ReleaseName:        "sre-assistant",
		ReleaseDigest:      "sha256:7f3a1b0c9d8e2f4a6b8c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a",
		Provider:           "anthropic",
		Model:              "claude-haiku-5-5",
		TokensIn:           120,
		TokensOut:          80,
		UsageSource:        "provider-reported",
		CostMicros:         &cost,
		CostCurrency:       &currency,
		PriceTableVersion:  &ptv,
		EnforcementMode:    &mode,
		BudgetScopes:       []byte(`["ws:default"]`),
		Raw:                []byte(`{"usage_schema_version":1}`),
	}
}

func countUsage(t *testing.T, st *Store) int {
	t.Helper()
	var n int
	if err := st.Pool.QueryRow(context.Background(),
		`select count(*) from lens.usage_records`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func TestPGMigrateAppliesCleanAndIdempotent(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("re-migrate: %v", err)
	}
	var tables int
	if err := st.Pool.QueryRow(ctx,
		`select count(*) from information_schema.tables
		 where table_schema = 'lens'
		   and table_name in ('usage_records','spans','price_book','deploy_events',
		       'span_bodies','ingest_credentials','purge_ledger','event_cursors')`,
	).Scan(&tables); err != nil {
		t.Fatalf("table check: %v", err)
	}
	if tables != 8 {
		t.Fatalf("want 8 lens tables, got %d", tables)
	}
	var views int
	if err := st.Pool.QueryRow(ctx,
		`select count(*) from information_schema.views
		 where table_schema = 'lens' and table_name = 'token_usage'`,
	).Scan(&views); err != nil {
		t.Fatalf("view check: %v", err)
	}
	if views != 1 {
		t.Fatalf("want lens.token_usage view, got %d", views)
	}
	var roles int
	if err := st.Pool.QueryRow(ctx,
		`select count(*) from pg_roles
		 where rolname in ('lens_writer','lens_reader') and not rolcanlogin`,
	).Scan(&roles); err != nil {
		t.Fatalf("role check: %v", err)
	}
	if roles != 2 {
		t.Fatalf("want NOLOGIN lens_writer/lens_reader roles, got %d", roles)
	}
}

func TestPGInsertUsageRecordsWriteThroughAndDedup(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	before := countUsage(t, st)

	// Write-through: the rows are query-visible the moment Insert returns.
	rows := []UsageRow{fixtureRow("aa"), fixtureRow("bb")}
	inserted, err := st.InsertUsageRecords(ctx, rows)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if inserted != 2 {
		t.Fatalf("inserted %d, want 2", inserted)
	}
	if got := countUsage(t, st) - before; got != 2 {
		t.Fatalf("write-through visibility: %d new rows", got)
	}

	// Crash-window redelivery: same canonical hashes → no-op, count stable.
	inserted, err = st.InsertUsageRecords(ctx, rows)
	if err != nil {
		t.Fatalf("reinsert: %v", err)
	}
	if inserted != 0 {
		t.Fatalf("redelivery inserted %d, want 0", inserted)
	}
	if got := countUsage(t, st) - before; got != 2 {
		t.Fatalf("redelivery changed row count: %d", got)
	}

	// Mixed batch: one fresh + one duplicate → only the fresh one lands.
	mixed := []UsageRow{fixtureRow("aa"), fixtureRow("cc")}
	inserted, err = st.InsertUsageRecords(ctx, mixed)
	if err != nil {
		t.Fatalf("mixed insert: %v", err)
	}
	if inserted != 1 {
		t.Fatalf("mixed inserted %d, want 1", inserted)
	}
}

func TestPGInsertUsageRecordsFieldRoundTrip(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	row := fixtureRow("dd")
	row.Attempts = []byte(`[{"provider":"anthropic","status":"ok","tokens_in":120,"tokens_out":80}]`)
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{row}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var (
		class, provider, model, usageSource, digest, requestID string
		tokensIn, tokensOut                                    int64
		costMicros                                             *int64
		attempts                                               []byte
	)
	err := st.Pool.QueryRow(ctx, `select class, provider, model, usage_source,
			release_digest, request_id, tokens_in, tokens_out, cost_micros, attempts
		from lens.usage_records where canonical_hash = $1`, row.CanonicalHash,
	).Scan(&class, &provider, &model, &usageSource, &digest, &requestID,
		&tokensIn, &tokensOut, &costMicros, &attempts)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	if class != "model" || provider != "anthropic" || usageSource != "provider-reported" {
		t.Fatalf("field drift: %s/%s/%s", class, provider, usageSource)
	}
	if digest != row.ReleaseDigest || requestID != row.RequestID {
		t.Fatal("attribution keys not persisted")
	}
	if tokensIn != 120 || tokensOut != 80 || costMicros == nil || *costMicros != 2400 {
		t.Fatal("token/cost fields not persisted")
	}
	if len(attempts) == 0 {
		t.Fatal("attempts not persisted")
	}
}

func fixtureSpan(traceID, spanID string, ts time.Time, attrs string) SpanRow {
	ws := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a1"
	return SpanRow{
		Ts:            ts,
		TraceID:       traceID,
		SpanID:        spanID,
		Name:          "llm.call",
		WorkspaceID:   ws,
		ReleaseDigest: "sha256:7f3a1b0c9d8e2f4a6b8c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a",
		Cluster:       "t2",
		Attributes:    []byte(attrs),
	}
}

func TestPGInsertSpansWriteThroughAndDedup(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	span := fixtureSpan("aaa1", "bbb1",
		time.Date(2026, 11, 22, 9, 0, 0, 0, time.UTC),
		`{"weftplane.cluster":"t2","gen_ai.system":"anthropic","gen_ai.request.model":"claude-haiku-5-5","gen_ai.usage.input_tokens":120,"gen_ai.usage.output_tokens":80}`)

	inserted, err := st.InsertSpans(ctx, []SpanRow{span})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if inserted != 1 {
		t.Fatalf("inserted %d, want 1", inserted)
	}

	// OTLP retry redelivery: same (trace_id, span_id) → no-op.
	inserted, err = st.InsertSpans(ctx, []SpanRow{span})
	if err != nil {
		t.Fatalf("reinsert: %v", err)
	}
	if inserted != 0 {
		t.Fatalf("redelivery inserted %d, want 0", inserted)
	}
}

// TestPGTokenUsageView is the §5.3 precedence regression: when a gateway
// usage record and an llm.call span share the request_id, the
// provider-reported row wins and the estimated loser stays excluded —
// but present in the underlying tables.
func TestPGTokenUsageView(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	// Gateway record: provider-reported, request_id "req-view-dup".
	gw := fixtureRow("ve")
	gw.RequestID = "req-view-dup"
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{gw}); err != nil {
		t.Fatalf("usage insert: %v", err)
	}

	// Span for the same provider call, estimated, same request_id.
	span := fixtureSpan("aaa2", "bbb2",
		time.Date(2026, 11, 22, 9, 5, 0, 0, time.UTC),
		`{"weftplane.request_id":"req-view-dup","weftplane.cluster":"t2","gen_ai.system":"anthropic","gen_ai.request.model":"claude-haiku-5-5","gen_ai.usage.input_tokens":999,"gen_ai.usage.output_tokens":999}`)
	if _, err := st.InsertSpans(ctx, []SpanRow{span}); err != nil {
		t.Fatalf("span insert: %v", err)
	}

	// Unrelated span: no request_id → dedup key falls back to trace:span.
	solo := fixtureSpan("aaa3", "bbb3",
		time.Date(2026, 11, 22, 9, 6, 0, 0, time.UTC),
		`{"gen_ai.system":"openai","gen_ai.request.model":"gpt-5","gen_ai.usage.input_tokens":10,"gen_ai.usage.output_tokens":5}`)
	if _, err := st.InsertSpans(ctx, []SpanRow{solo}); err != nil {
		t.Fatalf("solo span insert: %v", err)
	}

	var tokensIn int64
	var tokenSource, sourceKind string
	err := st.Pool.QueryRow(ctx, `select tokens_in, token_source, source_kind
		from lens.token_usage where dedup_key = 'req-view-dup'`,
	).Scan(&tokensIn, &tokenSource, &sourceKind)
	if err != nil {
		t.Fatalf("view query: %v", err)
	}
	if tokensIn != 120 || tokenSource != "provider_reported" || sourceKind != "usage_record" {
		t.Fatalf("precedence winner wrong: %d %s %s", tokensIn, tokenSource, sourceKind)
	}

	// The loser span is excluded from the view but stays stored (§5.3).
	var spanRows int
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.spans
		where trace_id = 'aaa2' and attributes->>'weftplane.request_id' = 'req-view-dup'`,
	).Scan(&spanRows); err != nil {
		t.Fatalf("loser check: %v", err)
	}
	if spanRows != 1 {
		t.Fatal("loser span must stay stored")
	}
	var viewDupes int
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.token_usage
		where dedup_key = 'aaa3:bbb3'`,
	).Scan(&viewDupes); err != nil {
		t.Fatalf("fallback key: %v", err)
	}
	if viewDupes != 1 {
		t.Fatalf("trace:span fallback row missing: %d", viewDupes)
	}
}

// TestPGTokenUsageViewEmptyRequestIDs pins the HIGH regression: rows with
// an empty request_id must NOT share one dedup partition (3 stored →
// exactly 3 visible) — each gets its own fallback key.
func TestPGTokenUsageViewEmptyRequestIDs(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	for _, h := range []string{"e1", "e2", "e3"} {
		row := fixtureRow(h)
		row.RequestID = ""
		if _, err := st.InsertUsageRecords(ctx, []UsageRow{row}); err != nil {
			t.Fatalf("insert %s: %v", h, err)
		}
	}
	span := fixtureSpan("aaa4", "bbb4",
		time.Date(2026, 11, 22, 9, 7, 0, 0, time.UTC),
		`{"weftplane.request_id":"","gen_ai.system":"anthropic","gen_ai.request.model":"claude-haiku-5-5","gen_ai.usage.input_tokens":1,"gen_ai.usage.output_tokens":2}`)
	if _, err := st.InsertSpans(ctx, []SpanRow{span}); err != nil {
		t.Fatalf("span insert: %v", err)
	}

	var usageEmpty int
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.token_usage
		where dedup_key like 'usage:%' and source_kind = 'usage_record'`).Scan(&usageEmpty); err != nil {
		t.Fatalf("usage fallback query: %v", err)
	}
	if usageEmpty < 3 {
		t.Fatalf("empty-request_id records collapsed: %d visible, want >= 3", usageEmpty)
	}
	var spanEmpty int
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.token_usage
		where dedup_key = 'aaa4:bbb4'`).Scan(&spanEmpty); err != nil {
		t.Fatalf("span fallback query: %v", err)
	}
	if spanEmpty != 1 {
		t.Fatalf("empty span request_id must fall back to trace:span, got %d", spanEmpty)
	}
}
