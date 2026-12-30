package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

const (
	aggWS     = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e401"
	priceWS   = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e402"
	bodyWS    = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e403"
	eventWS   = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e404"
	purgeWS   = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e405"
	retention = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e406"
	projA     = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e411"
	projB     = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e412"
)

func TestPGAggregateMeteringDedupAndView(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	key := "2026-12-20T10:00:00Z:sha256:aggrelease:agg-model:agg"
	row := fixtureRow("agg-op-1")
	row.WorkspaceID = aggWS
	row.RequestID = ""
	row.TraceID = ""
	row.Provider = "agg-provider"
	row.Model = "agg-model"
	row.TokensIn = 1000
	row.TokensOut = 500
	row.Aggregate = true
	row.AggregateKey = &key
	row.AggregateRequests = 42

	inserted, err := st.InsertUsageRecords(ctx, []UsageRow{row})
	if err != nil {
		t.Fatalf("aggregate insert: %v", err)
	}
	if inserted != 1 {
		t.Fatalf("aggregate inserted %d, want 1", inserted)
	}
	inserted, err = st.InsertUsageRecords(ctx, []UsageRow{row})
	if err != nil || inserted != 0 {
		t.Fatalf("aggregate redelivery: inserted=%d err=%v", inserted, err)
	}

	var aggregate bool
	var requests, tokensIn int64
	var dedup string
	err = st.Pool.QueryRow(ctx, `select aggregate, requests, tokens_in, dedup_key
		from lens.token_usage where workspace_id = $1::uuid and dedup_key = $2`,
		aggWS, key,
	).Scan(&aggregate, &requests, &tokensIn, &dedup)
	if err != nil {
		t.Fatalf("view lookup: %v", err)
	}
	if !aggregate || requests != 42 || tokensIn != 1000 || dedup != key {
		t.Fatalf("aggregate view row wrong: aggregate=%v requests=%d tokens_in=%d dedup=%q",
			aggregate, requests, tokensIn, dedup)
	}

	groups, err := st.QueryTokenUsageGroups(ctx, UsageQuery{
		Workspace: aggWS, GroupBy: []string{"model"}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("group query: %v", err)
	}
	var found bool
	for _, g := range groups {
		if g.Model == "agg-model" {
			found = true
			if g.Requests != 42 || g.Records != 1 || g.TokensIn != 1000 {
				t.Fatalf("group aggregates wrong: %+v", g)
			}
		}
	}
	if !found {
		t.Fatal("aggregate group missing")
	}

	dup := row
	dup.CanonicalHash = []byte("agg-op-2")
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{dup}); err == nil {
		t.Fatal("duplicate workspace+aggregate_key must violate the aggregate unique index")
	}
}

func TestPGAggregateCrossWorkspaceCollisionAndViewPartition(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	firstWS := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e408"
	otherWS := "02936d0e-8f2f-7cc0-9d55-4b6fc2a7e409"
	key := "2026-12-21T11:00:00Z:sha256:crossrelease:cross-model:agg"
	base := fixtureRow("agg-cross-ws-a")
	base.WorkspaceID = firstWS
	base.RequestID = ""
	base.TraceID = ""
	base.Provider = "agg-provider-cross"
	base.Model = "agg-model-cross"
	base.TokensIn = 100
	base.TokensOut = 50
	base.CostMicros = nil
	base.CostCurrency = nil
	base.PriceTableVersion = nil
	base.Aggregate = true
	base.AggregateKey = &key
	base.AggregateRequests = 4

	other := base
	other.CanonicalHash = []byte("agg-cross-ws-b")
	other.WorkspaceID = otherWS
	other.TokensIn = 200
	other.AggregateRequests = 7
	inserted, err := st.InsertUsageRecords(ctx, []UsageRow{base, other})
	if err != nil {
		t.Fatalf("cross-workspace aggregate insert: %v", err)
	}
	if inserted != 2 {
		t.Fatalf("cross-workspace aggregate inserted %d, want 2", inserted)
	}

	viewRows, err := st.Pool.Query(ctx, `select workspace_id::text, requests, tokens_in
		from lens.token_usage where dedup_key = $1 order by workspace_id`, key)
	if err != nil {
		t.Fatalf("view query: %v", err)
	}
	defer viewRows.Close()
	got := map[string][2]int64{}
	for viewRows.Next() {
		var ws string
		var requests, tokensIn int64
		if err := viewRows.Scan(&ws, &requests, &tokensIn); err != nil {
			t.Fatalf("view scan: %v", err)
		}
		got[ws] = [2]int64{requests, tokensIn}
	}
	if err := viewRows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[firstWS] != [2]int64{4, 100} || got[otherWS] != [2]int64{7, 200} {
		t.Fatalf("view must partition by workspace_id,dedup_key: %v", got)
	}

	for ws, wantTokens := range map[string]int64{firstWS: 100, otherWS: 200} {
		hits, err := st.QueryTokenUsage(ctx, UsageQuery{Workspace: ws, Limit: 10})
		if err != nil {
			t.Fatalf("query token usage %s: %v", ws, err)
		}
		if len(hits) != 1 || hits[0].TokensIn != wantTokens {
			t.Fatalf("workspace %s usage hits wrong: %+v", ws, hits)
		}
	}

	dup := base
	dup.CanonicalHash = []byte("agg-cross-ws-c")
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{dup}); err == nil {
		t.Fatal("duplicate workspace+aggregate_key must still violate the per-workspace index")
	}
}

func TestPGPriceAggregateRequestUnits(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	provider, model := "pb-agg-provider", "pb-agg-model"
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: 250, ValidFrom: t0,
	}); err != nil {
		t.Fatalf("put aggregate request price: %v", err)
	}
	mk := func(hash string, aggregate bool, requests int64, at time.Time) UsageRow {
		r := fixtureRow(hash)
		r.WorkspaceID = priceWS
		r.Provider = provider
		r.Model = model
		r.EventTime = at
		r.TokensIn = 10
		r.TokensOut = 5
		r.CostMicros = nil
		r.CostCurrency = nil
		r.PriceTableVersion = nil
		r.Aggregate = aggregate
		r.AggregateRequests = requests
		if aggregate {
			key := "agg-price-" + hash
			r.AggregateKey = &key
			r.RequestID = ""
			r.TraceID = ""
		}
		return r
	}
	rows := []UsageRow{
		mk("pb-agg-req-3", true, 3, t0.Add(time.Hour)),
		mk("pb-agg-req-0", true, 0, t0.Add(2*time.Hour)),
		mk("pb-agg-req-plain", false, 7, t0.Add(3*time.Hour)),
	}
	if n, err := st.InsertUsageRecords(ctx, rows); err != nil || n != 3 {
		t.Fatalf("aggregate price insert: n=%d err=%v", n, err)
	}
	wantCosts := map[string]int64{
		"pb-agg-req-3":     750,
		"pb-agg-req-0":     250,
		"pb-agg-req-plain": 250,
	}
	for hash, want := range wantCosts {
		var cost int64
		if err := st.Pool.QueryRow(ctx, `select cost_micros from lens.usage_records where canonical_hash = $1`,
			[]byte(hash)).Scan(&cost); err != nil {
			t.Fatalf("read cost %s: %v", hash, err)
		}
		if cost != want {
			t.Fatalf("%s cost = %d, want %d (request unit x max(1, aggregate_requests))", hash, cost, want)
		}
	}
}

func TestPGPriceBookEffectiveDatingAndResolution(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	provider, model := "pb-provider-test", "pb-model-a"
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(24 * time.Hour)
	t3 := t1.Add(48 * time.Hour)

	eIn1, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "input_token", MicrosPerUnit: 100, ValidFrom: t0,
	})
	if err != nil {
		t.Fatalf("put input1: %v", err)
	}
	if eIn1.Currency != "USD" || eIn1.ValidTo != nil {
		t.Fatalf("default currency/valid_to wrong: %+v", eIn1)
	}
	eOut, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "output_token", MicrosPerUnit: 200, ValidFrom: t0,
	})
	if err != nil {
		t.Fatalf("put output: %v", err)
	}
	eReq, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: 5000, ValidFrom: t0,
	})
	if err != nil {
		t.Fatalf("put request: %v", err)
	}

	eIn2, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "input_token", MicrosPerUnit: 150,
		Currency: "usd", ValidFrom: t1,
	})
	if err != nil {
		t.Fatalf("put input2: %v", err)
	}
	if eIn2.ValidTo != nil || eIn2.Currency != "USD" {
		t.Fatalf("new entry wrong: %+v", eIn2)
	}

	asOf0 := t0.Add(12 * time.Hour)
	list, err := st.ListPriceEntries(ctx, PriceQuery{
		Provider: provider, Model: model, Unit: "input_token", AsOf: &asOf0,
	})
	if err != nil {
		t.Fatalf("list as-of t0: %v", err)
	}
	if len(list) != 1 || list[0].MicrosPerUnit != 100 || list[0].ValidTo == nil || !list[0].ValidTo.Equal(t1) {
		t.Fatalf("as-of t0 entry wrong: %+v", list)
	}
	asOf1 := t1.Add(12 * time.Hour)
	list, err = st.ListPriceEntries(ctx, PriceQuery{
		Provider: provider, Model: model, Unit: "input_token", AsOf: &asOf1,
	})
	if err != nil {
		t.Fatalf("list as-of t1: %v", err)
	}
	if len(list) != 1 || list[0].MicrosPerUnit != 150 || list[0].ValidTo != nil {
		t.Fatalf("as-of t1 entry wrong: %+v", list)
	}

	page1, err := st.ListPriceEntries(ctx, PriceQuery{
		Provider: provider, Model: model, Unit: "input_token", Limit: 1,
	})
	if err != nil {
		t.Fatalf("list page1: %v", err)
	}
	if len(page1) != 1 || page1[0].ID != eIn1.ID {
		t.Fatalf("page1 wrong: %+v", page1)
	}
	page2, err := st.ListPriceEntries(ctx, PriceQuery{
		Provider: provider, Model: model, Unit: "input_token", Limit: 1,
		After: &Keyset{TS: page1[0].ValidFrom, ID: page1[0].ID},
	})
	if err != nil {
		t.Fatalf("list page2: %v", err)
	}
	if len(page2) != 1 || page2[0].ID != eIn2.ID {
		t.Fatalf("page2 wrong: %+v", page2)
	}

	oldRow := fixtureRow("pb-old")
	oldRow.WorkspaceID = priceWS
	oldRow.RequestID = "pb-req-old"
	oldRow.Provider = provider
	oldRow.Model = model
	oldRow.EventTime = t0.Add(12 * time.Hour)
	oldRow.TokensIn = 10
	oldRow.TokensOut = 20
	oldRow.CostMicros = nil
	oldRow.CostCurrency = nil
	oldRow.PriceTableVersion = nil
	newRow := fixtureRow("pb-new")
	newRow.WorkspaceID = priceWS
	newRow.RequestID = "pb-req-new"
	newRow.Provider = provider
	newRow.Model = model
	newRow.EventTime = t1.Add(12 * time.Hour)
	newRow.TokensIn = 10
	newRow.TokensOut = 20
	newRow.CostMicros = nil
	newRow.CostCurrency = nil
	newRow.PriceTableVersion = nil
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{oldRow, newRow}); err != nil {
		t.Fatalf("priced usage insert: %v", err)
	}

	readCost := func(hash string) (int64, string, int32) {
		t.Helper()
		var cost int64
		var cur string
		var ver int32
		if err := st.Pool.QueryRow(ctx, `select cost_micros, cost_currency, price_table_version
			from lens.usage_records where canonical_hash = $1`, []byte(hash),
		).Scan(&cost, &cur, &ver); err != nil {
			t.Fatalf("read cost %s: %v", hash, err)
		}
		return cost, cur, ver
	}
	oldCost, oldCur, oldVer := readCost("pb-old")
	if oldCost != 10000 || oldCur != "USD" || oldVer != int32(max(eIn1.ID, eOut.ID, eReq.ID)) {
		t.Fatalf("old resolution wrong: cost=%d cur=%s ver=%d want version %d",
			oldCost, oldCur, oldVer, max(eIn1.ID, eOut.ID, eReq.ID))
	}
	newCost, newCur, newVer := readCost("pb-new")
	if newCost != 10500 || newCur != "USD" || newVer != int32(max(eIn2.ID, eOut.ID, eReq.ID)) {
		t.Fatalf("new resolution wrong: cost=%d cur=%s ver=%d want version %d",
			newCost, newCur, newVer, max(eIn2.ID, eOut.ID, eReq.ID))
	}

	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: 1,
		Currency: "EUR", ValidFrom: t1.Add(time.Hour),
	}); !errors.Is(err, ErrPriceConflict) {
		t.Fatalf("currency conflict: %v", err)
	}
	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "bogus", MicrosPerUnit: 1, ValidFrom: t1,
	}); !errors.Is(err, ErrPriceValidation) {
		t.Fatalf("unit validation: %v", err)
	}
	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: -1, ValidFrom: t1,
	}); !errors.Is(err, ErrPriceValidation) {
		t.Fatalf("negative price validation: %v", err)
	}
	badTo := t1.Add(-time.Hour)
	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: 1,
		ValidFrom: t1, ValidTo: &badTo,
	}); !errors.Is(err, ErrPriceValidation) {
		t.Fatalf("valid_to validation: %v", err)
	}

	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: 6000,
		ValidFrom: t1, ValidTo: &t3,
	}); err != nil {
		t.Fatalf("bounded request entry: %v", err)
	}
	if _, err := st.PutPriceEntry(ctx, PriceInput{
		Provider: provider, Model: model, Unit: "request", MicrosPerUnit: 7000, ValidFrom: t2,
	}); !errors.Is(err, ErrPriceConflict) {
		t.Fatalf("overlap with bounded entry: %v", err)
	}
}

func TestPGSpanBodiesIdempotentAndProjectFiltered(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	traceID, spanID := "btrace1", "bsp1"
	ts := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	span := fixtureSpan(traceID, spanID, ts, `{"gen_ai.system":"anthropic","gen_ai.request.model":"claude-haiku-5-5","gen_ai.usage.input_tokens":5,"gen_ai.usage.output_tokens":5}`)
	span.WorkspaceID = bodyWS
	p := projA
	span.ProjectID = &p
	if _, err := st.InsertSpans(ctx, []SpanRow{span}); err != nil {
		t.Fatalf("span insert: %v", err)
	}

	rows := []SpanBodyRow{
		{Ts: ts, TraceID: traceID, SpanID: spanID, WorkspaceID: bodyWS, Kind: "prompt",
			BodyRedacted: "hello", RedactionRuleset: 2, CharCount: 5, RetentionDays: 7},
		{Ts: ts, TraceID: traceID, SpanID: spanID, WorkspaceID: bodyWS, Kind: "completion",
			BodyRedacted: "world", RedactionRuleset: 2, CharCount: 5, Truncated: true, RetentionDays: 14},
	}
	n, err := st.InsertSpanBodies(ctx, rows)
	if err != nil || n != 2 {
		t.Fatalf("body insert: n=%d err=%v", n, err)
	}
	n, err = st.InsertSpanBodies(ctx, rows)
	if err != nil || n != 0 {
		t.Fatalf("body redelivery: n=%d err=%v", n, err)
	}
	got, err := st.QueryTraceBodies(ctx, bodyWS, traceID, nil)
	if err != nil {
		t.Fatalf("query bodies: %v", err)
	}
	if len(got) != 2 || got[0].Kind != "completion" || got[1].Kind != "prompt" {
		t.Fatalf("trace bodies wrong: %+v", got)
	}
	if !got[0].Truncated || got[0].RetentionDays != 14 || got[1].BodyRedacted != "hello" {
		t.Fatalf("body fields wrong: %+v", got)
	}
	got, err = st.QueryTraceBodies(ctx, bodyWS, traceID, []string{projA})
	if err != nil || len(got) != 2 {
		t.Fatalf("project A bodies: len=%d err=%v", len(got), err)
	}
	got, err = st.QueryTraceBodies(ctx, bodyWS, traceID, []string{projB})
	if err != nil || len(got) != 0 {
		t.Fatalf("project B bodies leaked: len=%d err=%v", len(got), err)
	}
	if _, err := st.InsertSpanBodies(ctx, []SpanBodyRow{{
		Ts: ts, TraceID: traceID, SpanID: spanID, WorkspaceID: bodyWS, Kind: "other",
		BodyRedacted: "x", RedactionRuleset: 2, CharCount: 1, RetentionDays: 7,
	}}); err == nil {
		t.Fatal("invalid body kind must be rejected")
	}
}

func TestPGDeployEventsAndCursors(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	event1 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e501"
	event2 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e502"
	digest := fixtureRow("event-base").ReleaseDigest
	ev1 := DeployEventRow{
		EventID: event1, EventTime: base, Type: "deploy.succeeded", Wefteventversion: 1,
		WorkspaceID: eventWS, ReleaseNamespace: "ai-agents", ReleaseName: "svc",
		ReleaseDigest: digest, Cluster: "dev", Data: []byte(`{"revision":"abc"}`),
	}
	ev2 := ev1
	ev2.EventID = event2
	ev2.EventTime = base.Add(time.Minute)
	ev2.Data = []byte(`{"revision":"def"}`)

	n, err := st.InsertDeployEvent(ctx, ev1)
	if err != nil || n != 1 {
		t.Fatalf("event1 insert: n=%d err=%v", n, err)
	}
	n, err = st.InsertDeployEvent(ctx, ev1)
	if err != nil || n != 0 {
		t.Fatalf("event1 redelivery: n=%d err=%v", n, err)
	}
	n, err = st.InsertDeployEvent(ctx, ev2)
	if err != nil || n != 1 {
		t.Fatalf("event2 insert: n=%d err=%v", n, err)
	}

	page1, err := st.QueryDeployEvents(ctx, DeployEventQuery{
		Workspace: eventWS, ReleaseNamespace: "ai-agents", ReleaseName: "svc", Limit: 1,
	})
	if err != nil || len(page1) != 1 {
		t.Fatalf("event page1: len=%d err=%v", len(page1), err)
	}
	if page1[0].EventID != event1 || page1[0].Type != "deploy.succeeded" || page1[0].Wefteventversion != 1 {
		t.Fatalf("event1 row wrong: %+v", page1[0])
	}
	page2, err := st.QueryDeployEvents(ctx, DeployEventQuery{
		Workspace: eventWS, ReleaseNamespace: "ai-agents", ReleaseName: "svc", Limit: 10,
		After: &Keyset{TS: page1[0].EventTime, ID: page1[0].ID},
	})
	if err != nil || len(page2) != 1 || page2[0].EventID != event2 {
		t.Fatalf("event page2: %+v err=%v", page2, err)
	}
	var data map[string]string
	if err := json.Unmarshal(page2[0].Data, &data); err != nil || data["revision"] != "def" {
		t.Fatalf("event data wrong: %s err=%v", page2[0].Data, err)
	}
	start := base.Add(30 * time.Second)
	byStart, err := st.QueryDeployEvents(ctx, DeployEventQuery{
		Workspace: eventWS, Start: &start, Limit: 10,
	})
	if err != nil || len(byStart) != 1 || byStart[0].EventID != event2 {
		t.Fatalf("event start filter: %+v err=%v", byStart, err)
	}

	cursorName := "core-events-test"
	cur, err := st.GetEventCursor(ctx, cursorName)
	if err != nil || cur != "" {
		t.Fatalf("initial cursor: %q err=%v", cur, err)
	}
	if err := st.SetEventCursor(ctx, cursorName, event1); err != nil {
		t.Fatalf("set cursor1: %v", err)
	}
	cur, err = st.GetEventCursor(ctx, cursorName)
	if err != nil || cur != event1 {
		t.Fatalf("cursor1: %q err=%v", cur, err)
	}
	if err := st.SetEventCursor(ctx, cursorName, event2); err != nil {
		t.Fatalf("set cursor2: %v", err)
	}
	if err := st.SetEventCursor(ctx, cursorName, ""); err != nil {
		t.Fatalf("empty cursor noop: %v", err)
	}
	cur, err = st.GetEventCursor(ctx, cursorName)
	if err != nil || cur != event2 {
		t.Fatalf("cursor2: %q err=%v", cur, err)
	}
	if err := st.SetEventCursor(ctx, cursorName, "rejected-non-uuid-id"); err != nil {
		t.Fatalf("non-uuid rejected cursor: %v", err)
	}
	cur, err = st.GetEventCursor(ctx, cursorName)
	if err != nil || cur != "rejected-non-uuid-id" {
		t.Fatalf("non-uuid cursor: %q err=%v", cur, err)
	}
}

func purgeCounts(t *testing.T, raw []byte) map[string]int64 {
	t.Helper()
	var m map[string]int64
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("purge rows_deleted decode: %v (%s)", err, raw)
	}
	return m
}

func TestPGPurgeExecutionScopesAndLedger(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	digest := fixtureRow("purge-base").ReleaseDigest
	trace1, trace2 := "purge-trace-1", "purge-trace-2"
	attrs := `{"gen_ai.system":"anthropic","gen_ai.request.model":"claude-haiku-5-5","gen_ai.usage.input_tokens":10,"gen_ai.usage.output_tokens":5}`
	sp1 := fixtureSpan(trace1, "ps1", base, attrs)
	sp1.WorkspaceID = purgeWS
	pA, pB := projA, projB
	sp1.ProjectID = &pA
	sp2 := fixtureSpan(trace2, "ps2", base.Add(time.Minute), attrs)
	sp2.WorkspaceID = purgeWS
	sp2.ProjectID = &pB
	if _, err := st.InsertSpans(ctx, []SpanRow{sp1, sp2}); err != nil {
		t.Fatalf("spans insert: %v", err)
	}
	if _, err := st.InsertSpanBodies(ctx, []SpanBodyRow{
		{Ts: base, TraceID: trace1, SpanID: "ps1", WorkspaceID: purgeWS, Kind: "prompt",
			BodyRedacted: "a", RedactionRuleset: 2, CharCount: 1, RetentionDays: 7},
		{Ts: base, TraceID: trace2, SpanID: "ps2", WorkspaceID: purgeWS, Kind: "prompt",
			BodyRedacted: "b", RedactionRuleset: 2, CharCount: 1, RetentionDays: 7},
	}); err != nil {
		t.Fatalf("bodies insert: %v", err)
	}
	u1 := fixtureRow("purge-u1")
	u1.WorkspaceID = purgeWS
	u1.ProjectID = &pA
	u1.ReleaseDigest = digest
	u1.EventTime = base
	u1.TraceID = trace1
	u1.RequestID = "purge-req-1"
	u2 := fixtureRow("purge-u2")
	u2.WorkspaceID = purgeWS
	u2.ProjectID = &pB
	u2.ReleaseDigest = digest
	u2.EventTime = base
	u2.TraceID = trace2
	u2.RequestID = "purge-req-2"
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{u1, u2}); err != nil {
		t.Fatalf("usage insert: %v", err)
	}
	for i, p := range []*string{&pA, &pB} {
		ev := DeployEventRow{
			EventID:          []string{"01936d0e-8f2f-7cc0-9d55-4b6fc2a7e511", "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e512"}[i],
			EventTime:        base,
			Type:             "deploy.succeeded",
			Wefteventversion: 1,
			WorkspaceID:      purgeWS,
			ProjectID:        p,
			ReleaseNamespace: "ai-agents",
			ReleaseName:      "svc",
			ReleaseDigest:    digest,
			Cluster:          "dev",
			Data:             []byte(`{}`),
		}
		if _, err := st.InsertDeployEvent(ctx, ev); err != nil {
			t.Fatalf("event insert %d: %v", i, err)
		}
	}

	purgeID1 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e521"
	scope1, _ := json.Marshal(PurgeScope{TraceIDs: []string{trace1}})
	if err := st.CreatePurge(ctx, PurgeLedgerRow{
		PurgeID: purgeID1, WorkspaceID: purgeWS, Scope: scope1,
	}); err != nil {
		t.Fatalf("create purge1: %v", err)
	}
	got, err := st.GetPurge(ctx, purgeWS, purgeID1)
	if err != nil || got.Status != "pending" || got.Attempts != 0 {
		t.Fatalf("pending purge1: %+v err=%v", got, err)
	}
	if err := st.ExecutePurge(ctx, purgeID1); err != nil {
		t.Fatalf("execute purge1: %v", err)
	}
	got, err = st.GetPurge(ctx, purgeWS, purgeID1)
	if err != nil || got.Status != "completed" || got.Attempts != 1 || got.CompletedAt == nil {
		t.Fatalf("completed purge1: %+v err=%v", got, err)
	}
	counts := purgeCounts(t, got.RowsDeleted)
	if counts["span_bodies"] != 1 || counts["spans"] != 1 ||
		counts["usage_records"] != 1 || counts["deploy_events"] != 0 {
		t.Fatalf("trace purge counts wrong: %v", counts)
	}
	var events int
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.deploy_events where workspace_id = $1::uuid`, purgeWS).Scan(&events); err != nil || events != 2 {
		t.Fatalf("trace purge must skip deploy_events: %d err=%v", events, err)
	}

	purgeID2 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e522"
	scope2, _ := json.Marshal(PurgeScope{ProjectID: &pB})
	if err := st.CreatePurge(ctx, PurgeLedgerRow{
		PurgeID: purgeID2, WorkspaceID: purgeWS, Scope: scope2,
	}); err != nil {
		t.Fatalf("create purge2: %v", err)
	}
	if err := st.ExecutePurge(ctx, purgeID2); err != nil {
		t.Fatalf("execute purge2: %v", err)
	}
	got, err = st.GetPurge(ctx, purgeWS, purgeID2)
	if err != nil {
		t.Fatalf("get purge2: %v", err)
	}
	counts = purgeCounts(t, got.RowsDeleted)
	if counts["span_bodies"] != 1 || counts["spans"] != 1 ||
		counts["usage_records"] != 1 || counts["deploy_events"] != 1 {
		t.Fatalf("project purge counts wrong: %v", counts)
	}
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.deploy_events where workspace_id = $1::uuid`, purgeWS).Scan(&events); err != nil || events != 1 {
		t.Fatalf("project purge left %d events, want 1 (err=%v)", events, err)
	}

	purgeID3 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e523"
	if err := st.CreatePurge(ctx, PurgeLedgerRow{
		PurgeID: purgeID3, WorkspaceID: purgeWS, Scope: []byte(`{}`),
	}); err != nil {
		t.Fatalf("create purge3: %v", err)
	}
	if err := st.ExecutePurge(ctx, purgeID3); err != nil {
		t.Fatalf("execute purge3: %v", err)
	}
	got, err = st.GetPurge(ctx, purgeWS, purgeID3)
	if err != nil {
		t.Fatalf("get purge3: %v", err)
	}
	counts = purgeCounts(t, got.RowsDeleted)
	if counts["deploy_events"] != 1 || counts["spans"] != 0 || counts["usage_records"] != 0 || counts["span_bodies"] != 0 {
		t.Fatalf("workspace purge counts wrong: %v", counts)
	}
	if err := st.Pool.QueryRow(ctx, `select count(*) from lens.deploy_events where workspace_id = $1::uuid`, purgeWS).Scan(&events); err != nil || events != 0 {
		t.Fatalf("workspace purge left %d events (err=%v)", events, err)
	}
	if _, err := st.GetPurge(ctx, bodyWS, purgeID3); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-workspace purge read: %v", err)
	}
	if err := st.ExecutePurge(ctx, "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e599"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown purge execute: %v", err)
	}
}

func TestPGPurgeInterruptedAttemptLeavesPending(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	oldBackoff := PurgeRetryBackoff
	PurgeRetryBackoff = time.Hour
	defer func() { PurgeRetryBackoff = oldBackoff }()

	purgeID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e531"
	if err := st.CreatePurge(ctx, PurgeLedgerRow{
		PurgeID: purgeID, WorkspaceID: purgeWS, Scope: []byte(`{"trace_ids":"bad"}`),
	}); err != nil {
		t.Fatalf("create interrupted purge: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- st.ExecutePurge(runCtx, purgeID) }()

	deadline := time.Now().Add(3 * time.Second)
	for {
		row, err := st.GetPurge(ctx, purgeWS, purgeID)
		if err != nil {
			t.Fatalf("poll purge: %v", err)
		}
		if row.Attempts == 1 && row.LastError != nil && row.Status == "pending" {
			if row.CompletedAt != nil {
				t.Fatalf("non-terminal failure must not set completed_at: %+v", row)
			}
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("purge did not reach pending retry state: %+v", row)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted purge error = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("interrupted purge did not stop")
	}
	row, err := st.GetPurge(ctx, purgeWS, purgeID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != "pending" || row.Attempts != 1 || row.CompletedAt != nil || row.LastError == nil {
		t.Fatalf("interrupted purge must remain resumable pending: %+v", row)
	}
}

func TestPGPurgeTerminalFailureAndResume(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	oldBackoff := PurgeRetryBackoff
	PurgeRetryBackoff = time.Millisecond
	defer func() { PurgeRetryBackoff = oldBackoff }()

	badID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e532"
	if err := st.CreatePurge(ctx, PurgeLedgerRow{
		PurgeID: badID, WorkspaceID: purgeWS, Scope: []byte(`{"trace_ids":"bad"}`),
	}); err != nil {
		t.Fatalf("create bad purge: %v", err)
	}
	if err := st.ExecutePurge(ctx, badID); err == nil {
		t.Fatal("malformed scope must fail after retries")
	}
	bad, err := st.GetPurge(ctx, purgeWS, badID)
	if err != nil {
		t.Fatal(err)
	}
	if bad.Status != "failed" || bad.Attempts != 3 || bad.CompletedAt == nil || bad.LastError == nil {
		t.Fatalf("terminal failure ledger wrong: %+v", bad)
	}

	pendingID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e533"
	runningID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e534"
	for _, id := range []string{pendingID, runningID} {
		if err := st.CreatePurge(ctx, PurgeLedgerRow{
			PurgeID: id, WorkspaceID: purgeWS, Scope: []byte(`{}`),
		}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	if _, err := st.Pool.Exec(ctx, `update lens.purge_ledger
		set status = 'running', attempts = 1, last_error = 'worker crashed'
		where purge_id = $1::uuid`, runningID); err != nil {
		t.Fatalf("seed crashed running row: %v", err)
	}

	findResumable := func() map[string]bool {
		t.Helper()
		ids, err := st.ListResumablePurges(ctx)
		if err != nil {
			t.Fatalf("list resumable: %v", err)
		}
		out := map[string]bool{}
		for _, id := range ids {
			out[id] = true
		}
		return out
	}
	resumable := findResumable()
	if resumable[badID] || !resumable[pendingID] || !resumable[runningID] {
		t.Fatalf("resumable set wrong: %v", resumable)
	}

	if err := st.ExecutePurge(ctx, pendingID); err != nil {
		t.Fatalf("execute pending purge: %v", err)
	}
	got, err := st.GetPurge(ctx, purgeWS, pendingID)
	if err != nil || got.Status != "completed" || got.Attempts != 1 || got.CompletedAt == nil {
		t.Fatalf("pending resume wrong: %+v err=%v", got, err)
	}
	if err := st.ExecutePurge(ctx, pendingID); err != nil {
		t.Fatalf("completed purge rerun must be a no-op: %v", err)
	}
	if got, _ = st.GetPurge(ctx, purgeWS, pendingID); got.Attempts != 1 {
		t.Fatalf("completed purge rerun changed attempts: %+v", got)
	}

	if err := st.ExecutePurge(ctx, runningID); err != nil {
		t.Fatalf("execute crashed running purge: %v", err)
	}
	got, err = st.GetPurge(ctx, purgeWS, runningID)
	if err != nil || got.Status != "completed" || got.Attempts != 2 || got.CompletedAt == nil || got.LastError != nil {
		t.Fatalf("running resume wrong: %+v err=%v", got, err)
	}
	resumable = findResumable()
	if resumable[pendingID] || resumable[runningID] {
		t.Fatalf("completed purges still resumable: %v", resumable)
	}
}

func TestPGPurgeAdvisoryLock(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	purgeID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e535"
	if err := st.CreatePurge(ctx, PurgeLedgerRow{
		PurgeID: purgeID, WorkspaceID: purgeWS, Scope: []byte(`{}`),
	}); err != nil {
		t.Fatalf("create lock purge: %v", err)
	}
	conn, err := st.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	key := "lens:purge:" + purgeID
	if _, err := conn.Exec(ctx, `select pg_advisory_lock(hashtextextended($1, 0))`, key); err != nil {
		t.Fatalf("seed advisory lock: %v", err)
	}
	if err := st.ExecutePurge(ctx, purgeID); !errors.Is(err, ErrPurgeInProgress) {
		t.Fatalf("concurrent purge = %v, want ErrPurgeInProgress", err)
	}
	if got, err := st.GetPurge(ctx, purgeWS, purgeID); err != nil || got.Status != "pending" || got.Attempts != 0 {
		t.Fatalf("lock contention must not mutate ledger: %+v err=%v", got, err)
	}
	if _, err := conn.Exec(ctx, `select pg_advisory_unlock(hashtextextended($1, 0))`, key); err != nil {
		t.Fatalf("release advisory lock: %v", err)
	}
	if err := st.ExecutePurge(ctx, purgeID); err != nil {
		t.Fatalf("purge after unlock: %v", err)
	}
	if got, err := st.GetPurge(ctx, purgeWS, purgeID); err != nil || got.Status != "completed" || got.Attempts != 1 {
		t.Fatalf("completed purge wrong: %+v err=%v", got, err)
	}
}

func TestPGRunRetentionTiers(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	oldTime := time.Date(1990, 1, 1, 0, 0, 0, 0, time.UTC)
	newTime := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)

	spOld := fixtureSpan("ret-trace-old", "ret-span-old", oldTime, `{}`)
	spOld.WorkspaceID = retention
	spNew := fixtureSpan("ret-trace-new", "ret-span-new", newTime, `{}`)
	spNew.WorkspaceID = retention
	if _, err := st.InsertSpans(ctx, []SpanRow{spOld, spNew}); err != nil {
		t.Fatalf("spans insert: %v", err)
	}
	uOld := fixtureRow("ret-u-old")
	uOld.WorkspaceID = retention
	uOld.RequestID = "ret-req-old"
	uOld.EventTime = oldTime
	uNew := fixtureRow("ret-u-new")
	uNew.WorkspaceID = retention
	uNew.RequestID = "ret-req-new"
	uNew.EventTime = newTime
	if _, err := st.InsertUsageRecords(ctx, []UsageRow{uOld, uNew}); err != nil {
		t.Fatalf("usage insert: %v", err)
	}
	oldEventID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e531"
	newEventID := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e532"
	for i, pair := range []struct {
		id string
		ts time.Time
	}{{oldEventID, oldTime}, {newEventID, newTime}} {
		ev := DeployEventRow{
			EventID: pair.id, EventTime: pair.ts, Type: "deploy.succeeded",
			Wefteventversion: 1, WorkspaceID: retention,
			ReleaseNamespace: "ai-agents", ReleaseName: "svc",
			ReleaseDigest: fixtureRow("ret-event-base").ReleaseDigest,
			Cluster:       "dev", Data: []byte(`{}`),
		}
		if _, err := st.InsertDeployEvent(ctx, ev); err != nil {
			t.Fatalf("event insert %d: %v", i, err)
		}
	}
	if _, err := st.InsertSpanBodies(ctx, []SpanBodyRow{
		{Ts: oldTime, TraceID: "ret-trace-old", SpanID: "ret-span-old", WorkspaceID: retention,
			Kind: "prompt", BodyRedacted: "old", RedactionRuleset: 2, CharCount: 3, RetentionDays: 7},
		{Ts: newTime, TraceID: "ret-trace-new", SpanID: "ret-span-new", WorkspaceID: retention,
			Kind: "prompt", BodyRedacted: "new", RedactionRuleset: 2, CharCount: 3, RetentionDays: 30},
	}); err != nil {
		t.Fatalf("bodies insert: %v", err)
	}

	cfg := RetentionConfig{SpansDays: 10000, UsageMonths: 400, DeployEventsDays: 10000, PurgeLedgerMonths: 400}
	res, err := st.RunRetention(ctx, now, cfg)
	if err != nil {
		t.Fatalf("run retention: %v", err)
	}
	for _, table := range []string{"spans", "usage_records", "deploy_events", "span_bodies"} {
		if res[table] < 1 {
			t.Fatalf("retention %s deleted %d, want >= 1 (all=%v)", table, res[table], res)
		}
	}

	count := func(q string, args ...any) int {
		t.Helper()
		var n int
		if err := st.Pool.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}
	if n := count(`select count(*) from lens.spans where workspace_id = $1::uuid and trace_id = 'ret-trace-old'`, retention); n != 0 {
		t.Fatalf("old span survived: %d", n)
	}
	if n := count(`select count(*) from lens.spans where workspace_id = $1::uuid and trace_id = 'ret-trace-new'`, retention); n != 1 {
		t.Fatalf("new span deleted: %d", n)
	}
	if n := count(`select count(*) from lens.usage_records where canonical_hash = $1`, []byte("ret-u-old")); n != 0 {
		t.Fatalf("old usage survived: %d", n)
	}
	if n := count(`select count(*) from lens.usage_records where canonical_hash = $1`, []byte("ret-u-new")); n != 1 {
		t.Fatalf("new usage deleted: %d", n)
	}
	if n := count(`select count(*) from lens.deploy_events where event_id = $1::uuid`, oldEventID); n != 0 {
		t.Fatalf("old event survived: %d", n)
	}
	if n := count(`select count(*) from lens.deploy_events where event_id = $1::uuid`, newEventID); n != 1 {
		t.Fatalf("new event deleted: %d", n)
	}
	if n := count(`select count(*) from lens.span_bodies where workspace_id = $1::uuid and trace_id = 'ret-trace-old'`, retention); n != 0 {
		t.Fatalf("old body survived: %d", n)
	}
	if n := count(`select count(*) from lens.span_bodies where workspace_id = $1::uuid and trace_id = 'ret-trace-new'`, retention); n != 1 {
		t.Fatalf("new body deleted: %d", n)
	}
}

func TestRetentionConfigFromEnv(t *testing.T) {
	cfg, err := RetentionConfigFromEnv(func(k string) string {
		switch k {
		case "LENS_RETENTION_SPANS_DAYS":
			return "45"
		case "LENS_RETENTION_USAGE_MONTHS":
			return "14"
		case "LENS_RETENTION_DEPLOY_EVENTS_DAYS":
			return "60"
		case "LENS_RETENTION_PURGE_LEDGER_MONTHS":
			return "12"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("env parse: %v", err)
	}
	if cfg.SpansDays != 45 || cfg.UsageMonths != 14 || cfg.DeployEventsDays != 60 || cfg.PurgeLedgerMonths != 12 {
		t.Fatalf("env override wrong: %+v", cfg)
	}
	cfg, err = RetentionConfigFromEnv(func(string) string { return "0" })
	if err != nil || cfg.SpansDays != 0 || cfg.UsageMonths != 0 || cfg.DeployEventsDays != 0 || cfg.PurgeLedgerMonths != 0 {
		t.Fatalf("zero override wrong: %+v err=%v", cfg, err)
	}
	if _, err := RetentionConfigFromEnv(func(k string) string {
		if k == "LENS_RETENTION_SPANS_DAYS" {
			return "-1"
		}
		return ""
	}); err == nil {
		t.Fatal("negative retention days must be rejected")
	}
	if _, err := RetentionConfigFromEnv(func(k string) string {
		if k == "LENS_RETENTION_USAGE_MONTHS" {
			return "abc"
		}
		return ""
	}); err == nil {
		t.Fatal("non-numeric retention months must be rejected")
	}
}

func TestPGRoleSplitPrivileges(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()

	var canLogin bool
	if err := st.Pool.QueryRow(ctx, `select rolcanlogin from pg_roles where rolname = 'lens_reader'`).Scan(&canLogin); err != nil {
		t.Fatalf("role lookup: %v", err)
	}
	if canLogin {
		t.Fatal("lens_reader must be NOLOGIN by default")
	}

	readerChecks := []struct {
		name   string
		sql    string
		wantOK bool
	}{
		{"token_usage", `select count(*) from lens.token_usage`, true},
		{"spans", `select count(*) from lens.spans`, true},
		{"price_book", `select count(*) from lens.price_book`, true},
		{"deploy_events", `select count(*) from lens.deploy_events`, true},
		{"purge_ledger", `select count(*) from lens.purge_ledger`, true},
		{"event_cursors", `select count(*) from lens.event_cursors`, true},
		{"span_bodies", `select count(*) from lens.span_bodies`, false},
		{"ingest_credentials", `select count(*) from lens.ingest_credentials`, false},
		{"schema_migrations", `select count(*) from lens.schema_migrations`, false},
		{"insert_price", `insert into lens.price_book (provider, model, unit, micros_per_unit, currency, valid_from) values ('rb','m','request',1,'USD', now())`, false},
	}
	for _, tc := range readerChecks {
		tx, err := st.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("%s tx: %v", tc.name, err)
		}
		if _, err := tx.Exec(ctx, `set local role lens_reader`); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("%s set role: %v", tc.name, err)
		}
		_, err = tx.Exec(ctx, tc.sql)
		if tc.wantOK && err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("lens_reader %s denied: %v", tc.name, err)
		}
		if !tc.wantOK && err == nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("lens_reader %s unexpectedly allowed", tc.name)
		}
		_ = tx.Rollback(ctx)
	}

	tx, err := st.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("writer tx: %v", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `set local role lens_writer`); err != nil {
		t.Fatalf("writer set role: %v", err)
	}
	var id int64
	if err := tx.QueryRow(ctx, `insert into lens.price_book
		(provider, model, unit, micros_per_unit, currency, valid_from)
		values ('role-writer','m','request',1,'USD', now()) returning id`).Scan(&id); err != nil {
		t.Fatalf("lens_writer insert denied: %v", err)
	}
	if _, err := tx.Exec(ctx, `delete from lens.price_book where id = $1`, id); err != nil {
		t.Fatalf("lens_writer delete denied: %v", err)
	}
	var n int
	if err := tx.QueryRow(ctx, `select count(*) from lens.span_bodies`).Scan(&n); err != nil {
		t.Fatalf("lens_writer select denied: %v", err)
	}
	if err := tx.QueryRow(ctx, `select count(*) from lens.token_usage`).Scan(&n); err != nil {
		t.Fatalf("lens_writer token_usage select denied: %v", err)
	}
	var viewDML bool
	if err := tx.QueryRow(ctx, `select
		has_table_privilege('lens_writer', 'lens.token_usage', 'INSERT')
		or has_table_privilege('lens_writer', 'lens.token_usage', 'UPDATE')
		or has_table_privilege('lens_writer', 'lens.token_usage', 'DELETE')`).Scan(&viewDML); err != nil {
		t.Fatalf("token_usage privilege check: %v", err)
	}
	if viewDML {
		t.Fatal("lens_writer must not hold DML privileges on lens.token_usage view")
	}
}
