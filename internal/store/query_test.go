package store

// Integration tests for the C9 query surface (§5.4): filters, keyset
// pagination, the §5.3 precedence view read-through, and the DB-side
// guards (statement_timeout, 8MiB result cap). Uses the shared
// testcontainer harness (pg_test.go); counting tests get dedicated
// workspaces so they stay order-independent.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	qws    = "03936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a3"
	qwsER  = "04936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a4"
	qwsCap = "05936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a5"
	qwsGK  = "06936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a6"
	qproj  = "13936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a3"
	qproj2 = "14936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a3"
)

// qDigest mints a schema-valid release digest (usage_records carries a
// ^sha256:[0-9a-f]{64}$ check); n keeps tests' digests distinct.
func qDigest(n int) string {
	return fmt.Sprintf("sha256:%064x", n)
}

func TestPGQueryTracesFiltersKeysetAndNarrowing(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	proj, proj2 := qproj, qproj2
	mk := func(spanID string, ts time.Time, project *string) SpanRow {
		return SpanRow{Ts: ts, TraceID: "tr-k", SpanID: spanID, Name: "llm.call",
			WorkspaceID: qws, ProjectID: project, ReleaseDigest: "sha256:q1",
			Attributes: []byte(`{}`)}
	}
	rows := []SpanRow{
		mk("s1", base, &proj),
		mk("s2", base.Add(time.Second), nil),
		mk("s3", base.Add(2*time.Second), &proj2),
	}
	if _, err := st.InsertSpans(ctx, rows); err != nil {
		t.Fatalf("insert: %v", err)
	}

	page1, err := st.QueryTraces(ctx, TraceQuery{Workspace: qws, Limit: 2})
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	if len(page1) != 2 || page1[0].SpanID != "s1" || page1[1].SpanID != "s2" {
		t.Fatalf("page1 not (ts,id)-ordered: %+v", page1)
	}
	page2, err := st.QueryTraces(ctx, TraceQuery{Workspace: qws, Limit: 2,
		After: &Keyset{TS: page1[1].Ts, ID: page1[1].ID}})
	if err != nil {
		t.Fatalf("page2: %v", err)
	}
	if len(page2) != 1 || page2[0].SpanID != "s3" {
		t.Fatalf("keyset continuation wrong: %+v", page2)
	}

	if none, err := st.QueryTraces(ctx, TraceQuery{Workspace: qws, Name: "no-such", Limit: 10}); err != nil || len(none) != 0 {
		t.Fatalf("name filter: %v %d", err, len(none))
	}

	// Scope narrowing (§7.3): the injected project set must exclude the
	// out-of-scope span even though the workspace grant covers it.
	narrowed, err := st.QueryTraces(ctx, TraceQuery{Workspace: qws, Projects: []string{qproj}, Limit: 10})
	if err != nil {
		t.Fatalf("narrowed: %v", err)
	}
	if len(narrowed) != 1 || narrowed[0].SpanID != "s1" {
		t.Fatalf("narrowing leaked rows: %+v", narrowed)
	}

	// Explicit filter outside the injected set: a SQL contradiction, zero rows.
	both, err := st.QueryTraces(ctx, TraceQuery{Workspace: qws, ProjectID: &proj2,
		Projects: []string{qproj}, Limit: 10})
	if err != nil {
		t.Fatalf("contradiction: %v", err)
	}
	if len(both) != 0 {
		t.Fatalf("out-of-scope filter returned rows: %+v", both)
	}
}

func TestPGGetTraceOrderedByTsSpanID(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 22, 12, 30, 0, 0, time.UTC)
	spans := []SpanRow{
		{Ts: base.Add(2 * time.Second), TraceID: "tr-g", SpanID: "b", Name: "llm.call", WorkspaceID: qws},
		{Ts: base.Add(1 * time.Second), TraceID: "tr-g", SpanID: "a", Name: "llm.call", WorkspaceID: qws},
	}
	if _, err := st.InsertSpans(ctx, spans); err != nil {
		t.Fatalf("insert: %v", err)
	}
	got, err := st.GetTrace(ctx, qws, "tr-g", nil, 10000)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got) != 2 || got[0].SpanID != "a" || got[1].SpanID != "b" {
		t.Fatalf("ordering wrong: %+v", got)
	}
	if missing, err := st.GetTrace(ctx, qws, "tr-gone", nil, 10000); err != nil || len(missing) != 0 {
		t.Fatalf("missing trace: %v %d", err, len(missing))
	}
}

func TestPGQueryTokenUsageRecordAndGroups(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	rec := fixtureRow("q1")
	rec.WorkspaceID = qws
	rec.EventTime = time.Date(2026, 11, 22, 14, 0, 0, 0, time.UTC)
	rec.ReleaseDigest = qDigest(1)
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{rec}); err != nil {
		t.Fatalf("usage insert: %v", err)
	}
	span := SpanRow{Ts: time.Date(2026, 11, 22, 14, 5, 0, 0, time.UTC),
		TraceID: "tr-u", SpanID: "sp-u", Name: "llm.call", WorkspaceID: qws,
		ReleaseDigest: qDigest(1),
		Attributes:    []byte(`{"gen_ai.system":"openai","gen_ai.request.model":"gpt-5","gen_ai.usage.input_tokens":10,"gen_ai.usage.output_tokens":5}`)}
	if _, err := st.InsertSpans(ctx, []SpanRow{span}); err != nil {
		t.Fatalf("span insert: %v", err)
	}

	hits, err := st.QueryTokenUsage(ctx, UsageQuery{Workspace: qws, ReleaseDigest: qDigest(1), Limit: 10})
	if err != nil {
		t.Fatalf("record mode: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("want provider-reported + estimated winners, got %d", len(hits))
	}
	var bySource int
	for _, h := range hits {
		switch h.TokenSource {
		case "provider_reported":
			bySource++
			if h.TokensIn != 120 || h.SourceKind != "usage_record" || h.DedupKey != rec.RequestID {
				t.Fatalf("provider winner wrong: %+v", h)
			}
		case "estimated":
			if h.SourceKind != "span" || h.DedupKey != "tr-u:sp-u" {
				t.Fatalf("estimated winner wrong: %+v", h)
			}
		default:
			t.Fatalf("unknown token_source %q", h.TokenSource)
		}
	}
	if bySource != 1 {
		t.Fatalf("want exactly one provider row")
	}

	groups, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qws,
		ReleaseDigest: qDigest(1), GroupBy: []string{"model"}, Limit: 10})
	if err != nil {
		t.Fatalf("group mode: %v", err)
	}
	if len(groups) != 2 {
		t.Fatalf("want 2 model groups, got %d", len(groups))
	}
	byModel := map[string]UsageGroupHit{}
	for _, g := range groups {
		byModel[g.Model] = g
	}
	if g := byModel["claude-haiku-5-5"]; g.TokensIn != 120 || g.TokensOut != 80 || g.Records != 1 {
		t.Fatalf("claude group: %+v", g)
	}
	if g := byModel["gpt-5"]; g.TokensIn != 10 || g.TokensOut != 5 {
		t.Fatalf("gpt group: %+v", g)
	}

	days, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qws,
		ReleaseDigest: qDigest(1), GroupBy: []string{"day"}, Limit: 10})
	if err != nil {
		t.Fatalf("day group: %v", err)
	}
	if len(days) != 1 || days[0].Day != "2026-11-22" || days[0].Records != 2 {
		t.Fatalf("day rollup wrong: %+v", days)
	}
}

func TestPGQueryCostRollupExcludesUnpriced(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	priced := fixtureRow("q3")
	priced.WorkspaceID = qws
	priced.EventTime = time.Date(2026, 11, 22, 15, 0, 0, 0, time.UTC)
	priced.ReleaseDigest = qDigest(2)
	unpriced := fixtureRow("q4")
	unpriced.WorkspaceID = qws
	unpriced.EventTime = priced.EventTime
	unpriced.ReleaseDigest = qDigest(2)
	unpriced.CostMicros = nil
	unpriced.CostCurrency = nil
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{priced, unpriced}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	costs, err := st.QueryCostRollup(ctx, UsageQuery{Workspace: qws, ReleaseDigest: qDigest(2), Limit: 10})
	if err != nil {
		t.Fatalf("rollup: %v", err)
	}
	if len(costs) != 1 {
		t.Fatalf("want 1 group (unpriced excluded, not zeroed), got %d", len(costs))
	}
	if costs[0].CostMicros != 2400 || costs[0].Currency != "USD" || costs[0].Records != 1 {
		t.Fatalf("rollup wrong: %+v", costs[0])
	}
}

// TestPGReconciliationCountsOnce is the count-once pin: a call carrying both
// signals (gateway record + span, same request_id) counts ONCE through
// the precedence view — the estimated loser never joins the sums.
func TestPGReconciliationCountsOnce(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	rec := fixtureRow("q5")
	rec.WorkspaceID = qws
	rec.RequestID = "req-recon-q"
	rec.EventTime = time.Date(2026, 11, 22, 16, 0, 0, 0, time.UTC)
	rec.ReleaseDigest = qDigest(3)
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{rec}); err != nil {
		t.Fatalf("usage insert: %v", err)
	}
	dup := SpanRow{Ts: rec.EventTime, TraceID: "tr-r", SpanID: "sp-r", Name: "llm.call",
		WorkspaceID: qws, ReleaseDigest: qDigest(3),
		Attributes: []byte(`{"weftplane.request_id":"req-recon-q","gen_ai.system":"anthropic","gen_ai.request.model":"claude-haiku-5-5","gen_ai.usage.input_tokens":999,"gen_ai.usage.output_tokens":999}`)}
	solo := SpanRow{Ts: rec.EventTime, TraceID: "tr-s", SpanID: "sp-s", Name: "llm.call",
		WorkspaceID: qws, ReleaseDigest: qDigest(3),
		Attributes: []byte(`{"gen_ai.system":"openai","gen_ai.request.model":"gpt-5","gen_ai.usage.input_tokens":10,"gen_ai.usage.output_tokens":5}`)}
	if _, err := st.InsertSpans(ctx, []SpanRow{dup, solo}); err != nil {
		t.Fatalf("span insert: %v", err)
	}

	rows, err := st.QueryReconciliation(ctx, UsageQuery{Workspace: qws, ReleaseDigest: qDigest(3), Limit: 10})
	if err != nil {
		t.Fatalf("recon: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("want 1 release row, got %d", len(rows))
	}
	h := rows[0]
	// Winner set: the provider-reported record (120/80) and the solo
	// estimated span (10/5). The dup span's 999s must be absent.
	if h.ProvIn != 120 || h.ProvOut != 80 || h.ProvCalls != 1 {
		t.Fatalf("provider side wrong: %+v", h)
	}
	if h.EstIn != 10 || h.EstOut != 5 || h.EstCalls != 1 {
		t.Fatalf("estimated side double-counted: %+v", h)
	}
}

// TestPGGroupModeDimsKeyset pins group-mode keyset pagination: the
// AfterDims row-value tuple continues exactly after the previous page's
// last row across all three group queries, including the coalesce-” NULL
// project ordering.
func TestPGGroupModeDimsKeyset(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	mk := func(hash, digest string, day int, project *string) UsageRow {
		r := fixtureRow(hash)
		r.WorkspaceID = qwsGK
		r.ProjectID = project
		r.EventTime = time.Date(2026, 11, day, 10, 0, 0, 0, time.UTC)
		r.ReleaseDigest = digest
		return r
	}
	d10, d11 := qDigest(10), qDigest(11)
	proj := qproj
	rows := []UsageRow{
		mk("gk-a", d10, 20, nil), // project NULL → coalesces to '' (sorts first)
		mk("gk-b", d11, 21, &proj),
		mk("gk-c", d10, 22, &proj),
	}
	if _, err := st.InsertUsageRecords(ctx, rows); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Release groups: d10 (2 records) then d11 (1) — one row per page.
	page1, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"release"}, Limit: 1})
	if err != nil || len(page1) != 1 || page1[0].ReleaseDigest != d10 {
		t.Fatalf("release page1: %v %+v", err, page1)
	}
	page2, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"release"}, Limit: 1, AfterDims: []string{page1[0].ReleaseDigest}})
	if err != nil || len(page2) != 1 || page2[0].ReleaseDigest != d11 || page2[0].Records != 1 {
		t.Fatalf("release page2: %v %+v", err, page2)
	}

	// (project, release) tuple: '' < qproj, so the nil-project group is
	// page 1 and the tuple comparison carries both positions.
	tuple1, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"project", "release"}, Limit: 1})
	if err != nil || len(tuple1) != 1 || tuple1[0].ProjectID != nil {
		t.Fatalf("tuple page1: %v %+v", err, tuple1)
	}
	tuple2, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"project", "release"}, Limit: 1, AfterDims: []string{"", tuple1[0].ReleaseDigest}})
	if err != nil || len(tuple2) != 1 || tuple2[0].ProjectID == nil || *tuple2[0].ProjectID != proj {
		t.Fatalf("tuple page2: %v %+v", err, tuple2)
	}

	// Cost rollup pages the same way (all rows priced here).
	cost2, err := st.QueryCostRollup(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"release"}, Limit: 1, AfterDims: []string{d10}})
	if err != nil || len(cost2) != 1 || cost2[0].ReleaseDigest != d11 {
		t.Fatalf("cost continuation: %v %+v", err, cost2)
	}

	// Reconciliation: per-release deltas continue on the same tuple.
	recon2, err := st.QueryReconciliation(ctx, UsageQuery{Workspace: qwsGK, Limit: 1, AfterDims: []string{d10}})
	if err != nil || len(recon2) != 1 || recon2[0].ReleaseDigest != d11 {
		t.Fatalf("recon continuation: %v %+v", err, recon2)
	}

	// Day dim chains chronologically: three day groups, one per page.
	days := [][]string{}
	after := []string(nil)
	for {
		page, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"day"}, Limit: 1, AfterDims: after})
		if err != nil {
			t.Fatalf("day page: %v", err)
		}
		if len(page) == 0 {
			break
		}
		days = append(days, []string{page[0].Day})
		after = []string{page[0].Day}
		if len(days) > 3 {
			t.Fatal("day keyset did not terminate")
		}
	}
	if len(days) != 3 || days[0][0] != "2026-11-20" || days[2][0] != "2026-11-22" {
		t.Fatalf("day chain wrong: %v", days)
	}

	// Arity mismatch: a 1-dim cursor against a 2-dim query is an error,
	// never a silent full re-scan.
	if _, err := st.QueryTokenUsageGroups(ctx, UsageQuery{Workspace: qwsGK, GroupBy: []string{"project", "release"}, Limit: 1, AfterDims: []string{d10}}); err == nil {
		t.Fatal("arity mismatch must error")
	}
}

func TestPGQueryErrorRateBuckets(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 22, 16, 30, 0, 0, time.UTC)
	spans := []SpanRow{
		{Ts: base, TraceID: "tr-e1", SpanID: "a", Name: "llm.call", WorkspaceID: qwsER, StatusCode: 2},
		{Ts: base.Add(time.Second), TraceID: "tr-e2", SpanID: "b", Name: "llm.call", WorkspaceID: qwsER, ErrorType: "timeout"},
		{Ts: base.Add(2 * time.Second), TraceID: "tr-e3", SpanID: "c", Name: "llm.call", WorkspaceID: qwsER, StatusCode: 1},
	}
	if _, err := st.InsertSpans(ctx, spans); err != nil {
		t.Fatalf("insert: %v", err)
	}
	end := base.Add(time.Hour)
	hits, err := st.QueryErrorRate(ctx, ErrorRateQuery{Workspace: qwsER,
		Start: &base, End: &end, BucketSeconds: 3600, Limit: 10})
	if err != nil {
		t.Fatalf("error rate: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("want 1 bucket, got %d", len(hits))
	}
	if hits[0].Total != 3 || hits[0].Errored != 2 {
		t.Fatalf("bucket wrong: %+v", hits[0])
	}
}

// TestPGStatementTimeoutGuard pins the §5.4 DB-side guard: with the spans
// table lock-held, a scan is killed by statement_timeout (57014), not by
// client patience.
func TestPGStatementTimeoutGuard(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	old := QueryTimeout
	QueryTimeout = 300 * time.Millisecond
	defer func() { QueryTimeout = old }()

	tx, err := st.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "lock table lens.spans in access exclusive mode"); err != nil {
		t.Fatalf("lock: %v", err)
	}
	start := time.Now()
	_, err = st.QueryTraces(ctx, TraceQuery{Workspace: qws, Limit: 5})
	if err == nil {
		t.Fatal("locked scan must fail")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "57014" {
		t.Fatalf("want statement-timeout cancel, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("guard fired late: %v", elapsed)
	}
}

// TestPGResultCapEnforced: one oversized attributes row trips the 8MiB
// accumulated-result cap on the spans scan.
func TestPGResultCapEnforced(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	big := SpanRow{Ts: time.Date(2026, 11, 22, 17, 0, 0, 0, time.UTC),
		TraceID: "tr-big", SpanID: "sp-big", Name: "big",
		WorkspaceID: "05936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a5",
		Attributes:  []byte(`{"big":"` + strings.Repeat("a", 9<<20) + `"}`)}
	if _, err := st.InsertSpans(ctx, []SpanRow{big}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := st.QueryTraces(ctx, TraceQuery{Workspace: qwsCap, Limit: 10}); !errors.Is(err, ErrResultTooLarge) {
		t.Fatalf("want ErrResultTooLarge, got %v", err)
	}
}

func TestPGInsertDeployEventIdempotent(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	proj := qproj
	row := DeployEventRow{
		EventID:          "21936d0e-0000-7000-8000-000000000001",
		EventTime:        time.Date(2026, 11, 22, 18, 0, 0, 0, time.UTC),
		Type:             "deploy.finished",
		Wefteventversion: 1,
		WorkspaceID:      qws,
		ProjectID:        &proj,
		ReleaseNamespace: "ai-agents",
		ReleaseName:      "sre-assistant",
		ReleaseDigest:    "sha256:qd",
		Cluster:          "t2",
		Data:             []byte(`{"k":"v"}`),
	}
	n, err := st.InsertDeployEvent(ctx, row)
	if err != nil || n != 1 {
		t.Fatalf("first insert: %d %v", n, err)
	}
	n, err = st.InsertDeployEvent(ctx, row)
	if err != nil || n != 0 {
		t.Fatalf("redelivery: %d %v", n, err)
	}
}
