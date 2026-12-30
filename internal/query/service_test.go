package query

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	lensv1connect "github.com/weftplane/weftplane-lens/internal/query/lensv1/lensv1connect"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// fakeStore records the last query and returns canned rows.
type fakeStore struct {
	mu             sync.Mutex
	spans          []store.SpanRow
	bodies         []store.SpanBodyRow
	usage          []store.UsageHit
	groups         []store.UsageGroupHit
	costs          []store.CostHit
	recon          []store.ReconHit
	rates          []store.ErrorRateHit
	events         []store.DeployEventRow
	insertedEvents []store.DeployEventRow
	eventCursor    string
	priceEntries   []store.PriceEntry
	priceEntry     store.PriceEntry
	priceErr       error
	lastPriceIn    *store.PriceInput
	lastPriceQ     *store.PriceQuery
	purges         map[string]*store.PurgeLedgerRow
	lastPurgeRow   *store.PurgeLedgerRow
	purgeExecErr   error
	purgeExecuted  chan string
	purgeStarted   chan string
	purgeRelease   chan struct{}
	resumable      []string
	err            error
	lastQ          *store.TraceQuery
	lastUQ         *store.UsageQuery
	lastEventQ     *store.DeployEventQuery
	lastProj       []string
}

func (f *fakeStore) QueryTraces(_ context.Context, q store.TraceQuery) ([]store.SpanRow, error) {
	f.lastQ = &q
	f.lastProj = q.Projects
	if f.err != nil {
		return nil, f.err
	}
	return f.spans, nil
}

func (f *fakeStore) GetTrace(_ context.Context, _ string, _ string, projects []string, _ int) ([]store.SpanRow, error) {
	f.lastProj = projects
	return f.spans, nil
}

func (f *fakeStore) QueryTraceBodies(_ context.Context, _ string, _ string, projects []string) ([]store.SpanBodyRow, error) {
	f.lastProj = projects
	return f.bodies, f.err
}

func (f *fakeStore) QueryDeployEvents(_ context.Context, q store.DeployEventQuery) ([]store.DeployEventRow, error) {
	f.lastEventQ = &q
	f.lastProj = q.Projects
	return f.events, f.err
}

func (f *fakeStore) InsertDeployEvent(_ context.Context, row store.DeployEventRow) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, f.err
	}
	for _, e := range f.insertedEvents {
		if e.EventID == row.EventID {
			return 0, nil
		}
	}
	f.insertedEvents = append(f.insertedEvents, row)
	return 1, nil
}

func (f *fakeStore) GetEventCursor(_ context.Context, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.eventCursor, f.err
}

func (f *fakeStore) SetEventCursor(_ context.Context, _ string, eventID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.eventCursor = eventID
	return nil
}

func (f *fakeStore) PutPriceEntry(_ context.Context, in store.PriceInput) (store.PriceEntry, error) {
	f.lastPriceIn = &in
	if f.priceErr != nil {
		return store.PriceEntry{}, f.priceErr
	}
	if f.priceEntry.Provider != "" {
		return f.priceEntry, nil
	}
	return store.PriceEntry{
		ID: 1, Provider: in.Provider, Model: in.Model, Unit: in.Unit,
		MicrosPerUnit: in.MicrosPerUnit, Currency: in.Currency,
		ValidFrom: in.ValidFrom, ValidTo: in.ValidTo, CreatedAt: time.Unix(1700000000, 0),
	}, nil
}

func (f *fakeStore) ListPriceEntries(_ context.Context, q store.PriceQuery) ([]store.PriceEntry, error) {
	f.lastPriceQ = &q
	if f.priceErr != nil {
		return nil, f.priceErr
	}
	return f.priceEntries, nil
}

func (f *fakeStore) CreatePurge(_ context.Context, row store.PurgeLedgerRow) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if f.purges == nil {
		f.purges = map[string]*store.PurgeLedgerRow{}
	}
	cp := row
	if cp.Status == "" {
		cp.Status = "pending"
	}
	if len(cp.RowsDeleted) == 0 {
		cp.RowsDeleted = []byte("{}")
	}
	f.purges[row.PurgeID] = &cp
	f.lastPurgeRow = &cp
	return nil
}

func (f *fakeStore) GetPurge(_ context.Context, workspace, purgeID string) (*store.PurgeLedgerRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	row, ok := f.purges[purgeID]
	if !ok || row.WorkspaceID != workspace {
		return nil, store.ErrNotFound
	}
	cp := *row
	return &cp, nil
}

func (f *fakeStore) ExecutePurge(ctx context.Context, purgeID string) error {
	if f.purgeStarted != nil {
		select {
		case f.purgeStarted <- purgeID:
		default:
		}
	}
	if f.purgeRelease != nil {
		select {
		case <-f.purgeRelease:
		case <-ctx.Done():
			f.mu.Lock()
			if row, ok := f.purges[purgeID]; ok {
				row.Status = "pending"
				row.Attempts++
				msg := ctx.Err().Error()
				row.LastError = &msg
				row.CompletedAt = nil
			}
			f.mu.Unlock()
			return ctx.Err()
		}
	}
	f.mu.Lock()
	if f.purgeExecErr != nil {
		err := f.purgeExecErr
		f.mu.Unlock()
		return err
	}
	if row, ok := f.purges[purgeID]; ok {
		row.Status = "completed"
		row.Attempts++
		now := time.Now().UTC()
		row.CompletedAt = &now
	}
	f.mu.Unlock()
	if f.purgeExecuted != nil {
		select {
		case f.purgeExecuted <- purgeID:
		default:
		}
	}
	return nil
}

func (f *fakeStore) ListResumablePurges(_ context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return append([]string(nil), f.resumable...), nil
}

func (f *fakeStore) QueryTokenUsage(_ context.Context, q store.UsageQuery) ([]store.UsageHit, error) {
	f.lastProj = q.Projects
	f.lastUQ = &q
	return f.usage, nil
}

func (f *fakeStore) QueryTokenUsageGroups(_ context.Context, q store.UsageQuery) ([]store.UsageGroupHit, error) {
	f.lastProj = q.Projects
	f.lastUQ = &q
	return f.groups, nil
}

func (f *fakeStore) QueryCostRollup(_ context.Context, q store.UsageQuery) ([]store.CostHit, error) {
	f.lastProj = q.Projects
	f.lastUQ = &q
	return f.costs, nil
}

func (f *fakeStore) QueryReconciliation(_ context.Context, q store.UsageQuery) ([]store.ReconHit, error) {
	f.lastProj = q.Projects
	f.lastUQ = &q
	return f.recon, nil
}

func (f *fakeStore) QueryErrorRate(_ context.Context, q store.ErrorRateQuery) ([]store.ErrorRateHit, error) {
	return f.rates, nil
}

const testTokenPayload = `[{"token":"human-tok","class":"human","scopes":["workspace:` + ws1 + `"]},
	{"token":"narrow-tok","class":"human","scopes":["workspace:` + ws1 + `","project:` + p1 + `"]},
	{"token":"platform-tok","class":"human","scopes":["platform"]}]`

func testServer(t *testing.T, fs *fakeStore) *httptest.Server {
	t.Helper()
	tokens, err := ParseQueryTokens(testTokenPayload)
	if err != nil {
		t.Fatal(err)
	}
	svc := New(fs, NewCursorCodec("test-key"))
	srv := httptest.NewServer(Mount(svc, tokens))
	t.Cleanup(srv.Close)
	return srv
}

func client(t *testing.T, srv *httptest.Server, token string) lensv1connect.LensQueryClient {
	t.Helper()
	httpClient := &http.Client{}
	opts := []connect.ClientOption{}
	if token != "" {
		opts = append(opts, connect.WithInterceptors(authClientInterceptor(token)))
	}
	return lensv1connect.NewLensQueryClient(httpClient, srv.URL, opts...)
}

// authClientInterceptor mimics Core's forward: a Bearer header on every call.
type authClientInterceptor string

func (a authClientInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		req.Header().Set("Authorization", "Bearer "+string(a))
		return next(ctx, req)
	}
}

func (a authClientInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		conn.RequestHeader().Set("Authorization", "Bearer "+string(a))
		return conn
	}
}

func (a authClientInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

func sampleSpan() store.SpanRow {
	return store.SpanRow{
		ID: 1, Ts: time.Unix(1700000000, 0), TraceID: "aaa", SpanID: "bbb",
		Name: "llm.call", WorkspaceID: ws1, Attributes: []byte(`{"k":"v"}`),
		ResourceAttributes: []byte(`{"service.name":"agent"}`),
	}
}

// TestAuthMatrix: no token, unknown token, and a well-formed but
// unconfigured credential all deny with the same value-free message.
func TestAuthMatrix(t *testing.T) {
	fs := &fakeStore{spans: []store.SpanRow{sampleSpan()}}
	srv := testServer(t, fs)
	for name, tok := range map[string]string{"": "", "unknown": "wrong-token"} {
		_, err := client(t, srv, tok).QueryTraces(context.Background(), connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1}))
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("%s: want unauthenticated, got %v", name, err)
		}
		if err.Error() != "unauthenticated: "+errUnauthorized {
			t.Fatalf("%s: message not value-free: %v", name, err)
		}
	}
}

// TestScopeDeniedMatrix is the 403 matrix: out-of-scope workspaces and
// projects deny with the §5.4 problem type, byte-identical whether the
// target exists or has telemetry (the oracle-free rule).
func TestScopeDeniedMatrix(t *testing.T) {
	fs := &fakeStore{spans: []store.SpanRow{sampleSpan()}}
	srv := testServer(t, fs)
	c := client(t, srv, "human-tok")
	denials := []func() error{
		func() error {
			_, err := c.QueryTraces(context.Background(), connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws2}))
			return err
		},
		func() error {
			_, err := c.QueryTraces(context.Background(), connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: "99999999-9999-9999-9999-999999999999"}))
			return err
		},
		func() error {
			_, err := c.GetTrace(context.Background(), connect.NewRequest(&lensv1.GetTraceRequest{Workspace: ws2, TraceId: "aaa"}))
			return err
		},
		func() error {
			_, err := client(t, srv, "narrow-tok").QueryTraces(context.Background(), connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1, ProjectId: strptr(p2)}))
			return err
		},
		func() error {
			_, err := c.QueryReconciliation(context.Background(), connect.NewRequest(&lensv1.QueryReconciliationRequest{Workspace: ws2}))
			return err
		},
		func() error {
			_, err := c.QueryTokenUsage(context.Background(), connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws2}))
			return err
		},
		func() error {
			_, err := c.QueryCostRollup(context.Background(), connect.NewRequest(&lensv1.QueryCostRollupRequest{Workspace: ws2}))
			return err
		},
	}
	var want string
	for i, deny := range denials {
		err := deny()
		if connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("case %d: want permission denied, got %v", i, err)
		}
		if msg := err.Error(); msg != want {
			if want == "" {
				want = msg
			} else {
				t.Fatalf("case %d: denial body not byte-identical:\n%s\nvs\n%s", i, msg, want)
			}
		}
		if !strings.Contains(want, "telemetry-scope-denied") {
			t.Fatalf("case %d: unexpected denial body %q", i, want)
		}
	}
}

// TestProjectInjection: a narrowed principal's project constraint reaches
// the store query even when the request carries no project filter.
func TestProjectInjection(t *testing.T) {
	fs := &fakeStore{spans: []store.SpanRow{sampleSpan()}}
	srv := testServer(t, fs)
	if _, err := client(t, srv, "narrow-tok").QueryTraces(context.Background(),
		connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1})); err != nil {
		t.Fatal(err)
	}
	if len(fs.lastProj) != 1 || fs.lastProj[0] != p1 {
		t.Fatalf("project constraint not injected: %v", fs.lastProj)
	}
	if _, err := client(t, srv, "human-tok").QueryTraces(context.Background(),
		connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1})); err != nil {
		t.Fatal(err)
	}
	if fs.lastProj != nil {
		t.Fatalf("unscoped principal must not constrain: %v", fs.lastProj)
	}
}

// TestQueryErrorRateClassCheck: human-class callers deny (internal-only
// allowlist), synthetic internal-class contexts pass.
func TestQueryErrorRateClassCheck(t *testing.T) {
	fs := &fakeStore{rates: []store.ErrorRateHit{{BucketStart: time.Unix(1700000000, 0), Total: 10, Errored: 1}}}
	srv := testServer(t, fs)
	_, err := client(t, srv, "human-tok").QueryErrorRate(context.Background(),
		connect.NewRequest(&lensv1.QueryErrorRateRequest{Workspace: ws1}))
	if connect.CodeOf(err) != connect.CodePermissionDenied || !strings.Contains(err.Error(), errInternalOnly) {
		t.Fatalf("human-class must deny with the internal-only message, got %v", err)
	}
	// An internal-class token CAN exist in config (the mTLS shape); wire it
	// through a second server to prove the allowlist semantics end-to-end.
	tokens, err := ParseQueryTokens(`[{"token":"sa-fleet-tok","class":"internal","scopes":["workspace:` + ws1 + `"]}]`)
	if err != nil {
		t.Fatal(err)
	}
	svc := New(fs, NewCursorCodec("test-key"))
	srv2 := httptest.NewServer(Mount(svc, tokens))
	defer srv2.Close()
	resp, err := lensv1connect.NewLensQueryClient(&http.Client{}, srv2.URL,
		connect.WithInterceptors(authClientInterceptor("sa-fleet-tok"))).QueryErrorRate(context.Background(),
		connect.NewRequest(&lensv1.QueryErrorRateRequest{Workspace: ws1}))
	if err != nil {
		t.Fatalf("internal class must pass: %v", err)
	}
	if len(resp.Msg.Buckets) != 1 || resp.Msg.Buckets[0].Total != 10 {
		t.Fatalf("buckets: %+v", resp.Msg.Buckets)
	}
}

// TestEchoHeaders: X-Request-Id echoes sanitized inbound (or mints) and
// traceparent is always present.
func TestEchoHeaders(t *testing.T) {
	fs := &fakeStore{spans: []store.SpanRow{sampleSpan()}}
	srv := testServer(t, fs)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/weftplane.lens.v1.LensQuery/QueryTraces",
		strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer human-tok")
	// Go's client refuses CRLF header values outright, so the CR/LF strip
	// itself is covered by TestSanitizeHeader; over the wire we pin echo
	// and the length cap (the server must not reflect >128 verbatim).
	req.Header.Set("X-Request-Id", strings.Repeat("r", 200))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("X-Request-Id"); len(got) != 128 {
		t.Fatalf("X-Request-Id not capped: %d", len(got))
	}
	if resp.Header.Get("traceparent") == "" {
		t.Fatal("traceparent missing")
	}
}

// TestPaginationRoundtrip: a full page returns a next_page_token that
// decodes to the last row's keyset.
func TestPaginationRoundtrip(t *testing.T) {
	fs := &fakeStore{spans: make([]store.SpanRow, 3)}
	for i := range fs.spans {
		fs.spans[i] = sampleSpan()
		fs.spans[i].ID = int64(i + 1)
	}
	srv := testServer(t, fs)
	resp, err := client(t, srv, "platform-tok").QueryTraces(context.Background(),
		connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1, PageSize: 2}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Msg.Spans) != 2 || resp.Msg.NextPageToken == "" {
		t.Fatalf("page: %d spans, token %q", len(resp.Msg.Spans), resp.Msg.NextPageToken)
	}
	if _, err := client(t, srv, "platform-tok").QueryTraces(context.Background(),
		connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1, PageSize: 2, PageToken: "forged.token"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("forged token must be an invalid argument, got %v", err)
	}
}

// TestStoreDownMapping: store failures surface as the fixed unavailable
// message (no SQL text), and the result cap maps to the budget 429.
func TestStoreDownMapping(t *testing.T) {
	fs := &fakeStore{err: context.DeadlineExceeded}
	srv := testServer(t, fs)
	_, err := client(t, srv, "platform-tok").QueryTraces(context.Background(),
		connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1}))
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), errStoreDown) {
		t.Fatalf("want fixed unavailable message, got %v", err)
	}
	fs2 := &fakeStore{err: store.ErrResultTooLarge}
	srv2 := httptest.NewServer(Mount(New(fs2, NewCursorCodec("k")), mustTokens(t)))
	defer srv2.Close()
	_, err = lensv1connect.NewLensQueryClient(&http.Client{}, srv2.URL,
		connect.WithInterceptors(authClientInterceptor("platform-tok"))).QueryTraces(context.Background(),
		connect.NewRequest(&lensv1.QueryTracesRequest{Workspace: ws1}))
	if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "result_bytes") {
		t.Fatalf("want budget 429 with truthful dimension, got %v", err)
	}
}

// TestGroupModePagination: group modes mint dims cursors carrying the
// last row's canonical dim tuple; the next page feeds them back as
// AfterDims; kinds and arities do not cross.
func TestGroupModePagination(t *testing.T) {
	d1, d2, d3 := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64), "sha256:"+strings.Repeat("c", 64)

	fs := &fakeStore{groups: []store.UsageGroupHit{
		{ReleaseDigest: d1, TokensIn: 1},
		{ReleaseDigest: d2, TokensIn: 2},
		{ReleaseDigest: d3, TokensIn: 3},
	}}
	srv := testServer(t, fs)
	resp, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageSize: 2,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE}}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Msg.Groups) != 2 || resp.Msg.NextPageToken == "" {
		t.Fatalf("group page: %d groups, token %q", len(resp.Msg.Groups), resp.Msg.NextPageToken)
	}
	// Same-arity cross-dims replay: swapping release for project (both
	// arity-1) passes the kind and arity checks but changes the bound
	// request digest, so the token must reject.
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageSize: 2,
			GroupBy:   []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_PROJECT},
			PageToken: resp.Msg.NextPageToken})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("same-arity cross-dims replay must reject, got %v", err)
	}
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageSize: 2,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE}, PageToken: resp.Msg.NextPageToken})); err != nil {
		t.Fatal(err)
	}
	if len(fs.lastUQ.AfterDims) != 1 || fs.lastUQ.AfterDims[0] != d2 {
		t.Fatalf("AfterDims not fed back: %v", fs.lastUQ.AfterDims)
	}

	// Cross-mode replay: a group token is not a record token, and a
	// record token is not a group token.
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageToken: resp.Msg.NextPageToken})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("group token into record mode must reject, got %v", err)
	}
	recTok := NewCursorCodec("test-key").Encode("usage", "bind", time.Now(), 0, "dedup")
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageSize: 2,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE}, PageToken: recTok})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("record token into group mode must reject, got %v", err)
	}
	// Arity: a 1-dim cursor against a 2-dim query rejects.
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageSize: 2,
			GroupBy:   []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE, lensv1.GroupBy_GROUP_BY_DAY},
			PageToken: resp.Msg.NextPageToken})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("arity mismatch must reject, got %v", err)
	}
	// Cross-filter: same dims, a different time window shifts the bound
	// digest — the token must reject rather than silently restart the
	// keyset inside another filter's scope.
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1, PageSize: 2,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE}, PageToken: resp.Msg.NextPageToken,
			TimeRange: &lensv1.TimeRange{
				Start: timestamppb.New(time.Unix(1700000000, 0)),
				End:   timestamppb.New(time.Unix(1700003600, 0)),
			}})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("cross-filter replay must reject, got %v", err)
	}

	// Cost rollup: nil-project groups coalesce to "" in the tuple.
	fs2 := &fakeStore{costs: []store.CostHit{
		{ReleaseDigest: d1, CostMicros: 100, Currency: "USD"},
		{ReleaseDigest: d2, CostMicros: 200, Currency: "USD"},
	}}
	srv2 := testServer(t, fs2)
	cresp, err := client(t, srv2, "platform-tok").QueryCostRollup(context.Background(),
		connect.NewRequest(&lensv1.QueryCostRollupRequest{Workspace: ws1, PageSize: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cresp.Msg.Groups) != 1 || cresp.Msg.NextPageToken == "" {
		t.Fatalf("cost page: %d groups, token %q", len(cresp.Msg.Groups), cresp.Msg.NextPageToken)
	}
	if _, err := client(t, srv2, "platform-tok").QueryCostRollup(context.Background(),
		connect.NewRequest(&lensv1.QueryCostRollupRequest{Workspace: ws1, PageSize: 1, PageToken: cresp.Msg.NextPageToken})); err != nil {
		t.Fatal(err)
	}
	if len(fs2.lastUQ.AfterDims) != 1 || fs2.lastUQ.AfterDims[0] != d1 {
		t.Fatalf("cost AfterDims (default release dim) wrong: %v", fs2.lastUQ.AfterDims)
	}

	// Reconciliation: per-release rows chain on the single release dim.
	fs3 := &fakeStore{recon: []store.ReconHit{
		{ReleaseDigest: d1, ProvIn: 1},
		{ReleaseDigest: d2, ProvIn: 2},
	}}
	srv3 := testServer(t, fs3)
	rresp, err := client(t, srv3, "platform-tok").QueryReconciliation(context.Background(),
		connect.NewRequest(&lensv1.QueryReconciliationRequest{Workspace: ws1, PageSize: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if len(rresp.Msg.Rows) != 1 || rresp.Msg.NextPageToken == "" {
		t.Fatalf("recon page: %d rows, token %q", len(rresp.Msg.Rows), rresp.Msg.NextPageToken)
	}
	if _, err := client(t, srv3, "platform-tok").QueryReconciliation(context.Background(),
		connect.NewRequest(&lensv1.QueryReconciliationRequest{Workspace: ws1, PageSize: 1, PageToken: rresp.Msg.NextPageToken})); err != nil {
		t.Fatal(err)
	}
	if len(fs3.lastUQ.AfterDims) != 1 || fs3.lastUQ.AfterDims[0] != d1 {
		t.Fatalf("recon AfterDims wrong: %v", fs3.lastUQ.AfterDims)
	}
}

// TestUnknownGroupByInvalidArgument: a groupBy that canonicalizes to no
// effective dims — all-unknown enums, or model-only on cost (model is
// not a cost dim) — is an invalid argument, never a store-side Unavailable.
func TestUnknownGroupByInvalidArgument(t *testing.T) {
	fs := &fakeStore{}
	srv := testServer(t, fs)
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy(99)}})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("all-unknown groupBy must reject invalid, got %v", err)
	}
	if _, err := client(t, srv, "platform-tok").QueryCostRollup(context.Background(),
		connect.NewRequest(&lensv1.QueryCostRollupRequest{Workspace: ws1,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_MODEL}})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("model-only cost groupBy must reject invalid, got %v", err)
	}
	if fs.lastUQ != nil {
		t.Fatal("store must not be reached for invalid groupBy")
	}
	// Mixed known+unknown proceeds: unknown enums are ignored forward.
	if _, err := client(t, srv, "platform-tok").QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE, lensv1.GroupBy(99)}})); err != nil {
		t.Fatalf("mixed known+unknown groupBy must proceed, got %v", err)
	}
}

// TestTracesCursorBindingSymmetry: the record-mode traces mint/decode
// share the same filter-set binding — page 2 replays only under the
// identical set, and any changed filter invalidates the token.
func TestTracesCursorBindingSymmetry(t *testing.T) {
	fs := &fakeStore{spans: []store.SpanRow{{ID: 1}, {ID: 2}}}
	srv := testServer(t, fs)
	base := func(model string) *lensv1.QueryTracesRequest {
		return &lensv1.QueryTracesRequest{Workspace: ws1, Model: model, PageSize: 1,
			TimeRange: &lensv1.TimeRange{
				Start: timestamppb.New(time.Unix(1700000000, 0)),
				End:   timestamppb.New(time.Unix(1700003600, 0)),
			}}
	}
	p1, err := client(t, srv, "platform-tok").QueryTraces(context.Background(),
		connect.NewRequest(base("m1")))
	if err != nil {
		t.Fatal(err)
	}
	if p1.Msg.NextPageToken == "" {
		t.Fatal("page 1 minted no token")
	}
	p2, err := client(t, srv, "platform-tok").QueryTraces(context.Background(),
		connect.NewRequest(func() *lensv1.QueryTracesRequest { r := base("m1"); r.PageToken = p1.Msg.NextPageToken; return r }()))
	if err != nil {
		t.Fatalf("same-filter page 2 must decode, got %v", err)
	}
	if len(p2.Msg.Spans) != 1 {
		t.Fatalf("page 2 spans: %d", len(p2.Msg.Spans))
	}
	if fs.lastQ == nil || fs.lastQ.After == nil {
		t.Fatal("keyset position not fed back on page 2")
	}
	if _, err := client(t, srv, "platform-tok").QueryTraces(context.Background(),
		connect.NewRequest(func() *lensv1.QueryTracesRequest { r := base("m2"); r.PageToken = p1.Msg.NextPageToken; return r }())); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("changed-filter replay must reject, got %v", err)
	}
}

// TestInt64AsStringWirePin pins proto3-JSON int64 emission over the
// connect-JSON surface: token counts and cost_micros cross the wire as
// decimal STRINGS (2^53 precision hazard for JS consumers).
func TestInt64AsStringWirePin(t *testing.T) {
	big := int64(1) << 53 // first integer past JS Number.isSafeInteger
	fs := &fakeStore{
		costs:  []store.CostHit{{ReleaseDigest: "sha256:ab", CostMicros: big, Currency: "USD", Records: 1}},
		groups: []store.UsageGroupHit{{ReleaseDigest: "sha256:ab", TokensIn: big, TokensOut: big, Records: 1}},
	}
	srv := testServer(t, fs)
	for name, proc := range map[string]string{
		"QueryCostRollup":    "/weftplane.lens.v1.LensQuery/QueryCostRollup",
		"QueryTokenUsageGrp": "/weftplane.lens.v1.LensQuery/QueryTokenUsage",
	} {
		body := `{"workspace": "` + ws1 + `", "groupBy": ["GROUP_BY_RELEASE"], "pageSize": 1}`
		req, err := http.NewRequest(http.MethodPost, srv.URL+proc, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer platform-tok")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d body %s", name, resp.StatusCode, raw)
		}
		if name == "QueryCostRollup" && !strings.Contains(string(raw), `"costMicros":"9007199254740992"`) {
			t.Fatalf("cost_micros not emitted as a decimal string: %s", raw)
		}
		if name == "QueryTokenUsageGrp" && !strings.Contains(string(raw), `"tokensIn":"9007199254740992"`) {
			t.Fatalf("tokens_in not emitted as a decimal string: %s", raw)
		}
	}
}

func mustTokens(t *testing.T) []Token {
	t.Helper()
	tokens, err := ParseQueryTokens(testTokenPayload)
	if err != nil {
		t.Fatal(err)
	}
	return tokens
}
