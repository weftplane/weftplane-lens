package query

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/weftplane/weftplane-lens/internal/events"
	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/settings"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// Store is the persistence surface the service needs; *store.Store
// satisfies it and tests substitute a fake.
type Store interface {
	QueryTraces(context.Context, store.TraceQuery) ([]store.SpanRow, error)
	GetTrace(context.Context, string, string, []string, int) ([]store.SpanRow, error)
	QueryTraceBodies(context.Context, string, string, []string) ([]store.SpanBodyRow, error)
	QueryTokenUsage(context.Context, store.UsageQuery) ([]store.UsageHit, error)
	QueryTokenUsageGroups(context.Context, store.UsageQuery) ([]store.UsageGroupHit, error)
	QueryCostRollup(context.Context, store.UsageQuery) ([]store.CostHit, error)
	QueryReconciliation(context.Context, store.UsageQuery) ([]store.ReconHit, error)
	QueryErrorRate(context.Context, store.ErrorRateQuery) ([]store.ErrorRateHit, error)
	QueryDeployEvents(context.Context, store.DeployEventQuery) ([]store.DeployEventRow, error)
	InsertDeployEvent(context.Context, store.DeployEventRow) (int, error)
	GetEventCursor(context.Context, string) (string, error)
	SetEventCursor(context.Context, string, string) error
	PutPriceEntry(context.Context, store.PriceInput) (store.PriceEntry, error)
	ListPriceEntries(context.Context, store.PriceQuery) ([]store.PriceEntry, error)
	CreatePurge(context.Context, store.PurgeLedgerRow) error
	GetPurge(context.Context, string, string) (*store.PurgeLedgerRow, error)
	ExecutePurge(context.Context, string) error
	ListResumablePurges(context.Context) ([]string, error)
}

// Fixed refusal strings (§5.4 problem types + the value-free auth
// messages). The scope-denied string is byte-identical for every denial
// reason and every target state.
const (
	errUnauthorized   = "lens: unauthorized"
	errInternalOnly   = "lens: internal class required for QueryErrorRate"
	errInternalEvents = "lens: internal class required for event ingest"
	errInternalSettng = "lens: internal class required for telemetry settings"
	errNotFound       = "lens: trace not found"
	errPurgeNotFound  = "lens: purge not found"
	errStoreDown      = "lens: store unavailable"
	errWorkspaceUUID  = "lens: workspace must be a uuid"
	errTraceID        = "lens: trace_id must be 32-hex or a uuid"
	errProjectUUID    = "lens: project_id must be a uuid"
	errPurgeUUID      = "lens: purge_id must be a uuid"
	errNoGroupDims    = "lens: groupBy has no known dimensions"
	errPriceInvalid   = "lens: invalid price entry"
	errPriceConflict  = "lens: price entry conflicts with an existing effective range"
	errPurgeDigest    = "lens: release_digest must be a sha256 digest"
	errPurgeTrace     = "lens: trace_ids must be 32-hex trace ids (max 1000)"
	errPurgeWindow    = "lens: purge time range must have end after start"
	errPurgeScope     = "lens: purge scope is not permitted for this principal"
	errSettingsDown   = "lens: workspace settings cache unavailable"
	errSettingsTier   = "lens: retention_days must be 0, 7, 14, or 30"
	errScopeDeniedStr = "https://weftplane.io/problems/telemetry-scope-denied"
)

// timeNow is a test hook (cursor expiry, UUIDv7 minting).
var timeNow = time.Now

// Service implements the LensQuery handler set.
type Service struct {
	store     Store
	codec     *CursorCodec
	limiter   *ConcurrencyLimiter
	events    *events.Processor
	settings  *settings.Cache
	logger    *slog.Logger
	jobCtx    context.Context
	jobCancel context.CancelFunc
	jobMu     sync.Mutex
	jobs      sync.WaitGroup
	jobClosed bool
}

func New(st Store, codec *CursorCodec) *Service {
	jobCtx, jobCancel := context.WithCancel(context.Background())
	return &Service{
		store:     st,
		codec:     codec,
		limiter:   NewConcurrencyLimiter(MaxConcurrent),
		events:    events.NewProcessor(st),
		jobCtx:    jobCtx,
		jobCancel: jobCancel,
	}
}

// ResumePurges re-enqueues pending and crash-interrupted purge ledger rows.
func (s *Service) ResumePurges(ctx context.Context) error {
	ids, err := s.store.ListResumablePurges(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		s.startPurge(id)
	}
	return nil
}

// Shutdown waits for in-flight purge jobs, cancelling them if ctx expires.
func (s *Service) Shutdown(ctx context.Context) error {
	s.jobMu.Lock()
	s.jobClosed = true
	s.jobMu.Unlock()
	done := make(chan struct{})
	go func() {
		s.jobs.Wait()
		close(done)
	}()
	select {
	case <-done:
		s.jobCancel()
		return nil
	case <-ctx.Done():
		s.jobCancel()
		<-done
		return ctx.Err()
	}
}

func (s *Service) startPurge(purgeID string) {
	s.jobMu.Lock()
	if s.jobClosed {
		s.jobMu.Unlock()
		return
	}
	s.jobs.Add(1)
	s.jobMu.Unlock()
	go func() {
		defer s.jobs.Done()
		jobCtx, cancel := context.WithTimeout(s.jobCtx, purgeTimeout)
		defer cancel()
		if err := s.store.ExecutePurge(jobCtx, purgeID); err != nil &&
			!errors.Is(err, store.ErrPurgeInProgress) &&
			!errors.Is(err, context.Canceled) && s.logger != nil {
			s.logger.Error("purge failed", "purge_id", purgeID, "error", err)
		}
	}()
}

// SetSettingsCache wires the 60s-fresh workspace settings snapshot used by
// body opt-in and the internal settings push RPC.
func (s *Service) SetSettingsCache(c *settings.Cache) { s.settings = c }

// SetLogger wires a logger for async job failures.
func (s *Service) SetLogger(l *slog.Logger) { s.logger = l }

type principalKey struct{}

// principal extracts the interceptor-injected principal; nil when
// unauthenticated (every handler denies).
func principal(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p
}

// authorize is the shared front half: authenticate, validate the
// workspace shape, check §7.3 containment, and return the project
// constraint injection. It takes NO slot in the concurrency limiter —
// the handlers guard their DB windows explicitly.
func (s *Service) authorize(p *Principal, workspace string, projectID *string) ([]string, *connect.Error) {
	if p == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New(errUnauthorized))
	}
	if !uuidShape(workspace) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errWorkspaceUUID))
	}
	if projectID != nil && !uuidShape(*projectID) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errProjectUUID))
	}
	projects, err := p.Authorize(workspace, projectID)
	if err != nil {
		return nil, scopeDenied()
	}
	return projects, nil
}

// guarded acquires the workspace's per-pod concurrency slot around fn
// (the whole DB window, not just validation). projectID is the request's
// explicit filter — it MUST pass containment before any store call.
func (s *Service) guarded(ctx context.Context, workspace string, projectID *string, fn func(context.Context, []string) *connect.Error) *connect.Error {
	p := principal(ctx)
	projects, cerr := s.authorize(p, workspace, projectID)
	if cerr != nil {
		return cerr
	}
	release, ok := s.limiter.Acquire(workspace)
	if !ok {
		return budgetError("concurrent_queries_per_workspace")
	}
	defer release()
	return fn(ctx, projects)
}

func scopeDenied() *connect.Error {
	return connect.NewError(connect.CodePermissionDenied, errors.New(errScopeDeniedStr))
}

// budgetError states its quota dimension truthfully
// under the stable §5.4 problem type.
func budgetError(dimension string) *connect.Error {
	return connect.NewError(connect.CodeResourceExhausted,
		errors.New(ErrBudget+"; dimension="+dimension))
}

func storeError(err error) *connect.Error {
	if errors.Is(err, store.ErrResultTooLarge) {
		return budgetError("result_bytes")
	}
	return connect.NewError(connect.CodeUnavailable, errors.New(errStoreDown))
}

func clampPageSize(size int32) int {
	switch {
	case size <= 0:
		return DefaultPageSize
	case size > MaxPageSize:
		return MaxPageSize
	default:
		return int(size)
	}
}

func timeRange(tr *lensv1.TimeRange) (*time.Time, *time.Time) {
	var start, end *time.Time
	if tr != nil {
		if tr.GetStart() != nil {
			t := tr.GetStart().AsTime()
			start = &t
		}
		if tr.GetEnd() != nil {
			t := tr.GetEnd().AsTime()
			end = &t
		}
	}
	return start, end
}

func (s *Service) QueryTraces(ctx context.Context, req *connect.Request[lensv1.QueryTracesRequest]) (*connect.Response[lensv1.QueryTracesResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.QueryTracesResponse]
	if cerr := s.guarded(ctx, r.GetWorkspace(), ptrOrNil(r.ProjectId), func(ctx context.Context, projects []string) *connect.Error {
		q := store.TraceQuery{
			Workspace:     r.GetWorkspace(),
			ReleaseDigest: r.GetReleaseDigest(),
			ReleaseRef:    r.GetReleaseRef(),
			Name:          r.GetName(),
			Model:         r.GetModel(),
			StatusCode:    r.StatusCode,
			ProjectID:     ptrOrNil(r.ProjectId),
			Projects:      projects,
			Limit:         clampPageSize(r.GetPageSize()) + 1,
		}
		q.Start, q.End = timeRange(r.GetTimeRange())
		sc := ""
		if r.StatusCode != nil {
			sc = strconv.FormatInt(int64(*r.StatusCode), 10)
		}
		bind := cursorBinding(
			r.GetWorkspace(),
			strings.Join(sortedCopy(projects), ","),
			deref(ptrOrNil(r.ProjectId)),
			timeBound(q.Start), timeBound(q.End),
			r.GetReleaseDigest(), r.GetReleaseRef(), r.GetName(), r.GetModel(), sc,
		)
		if r.GetPageToken() != "" {
			ks, err := s.codec.Decode("traces", r.GetPageToken(), bind, timeNow())
			if err != nil {
				return connect.NewError(connect.CodeInvalidArgument, err)
			}
			q.After = &ks
		}
		rows, err := s.store.QueryTraces(ctx, q)
		if err != nil {
			return storeError(err)
		}
		out := &lensv1.QueryTracesResponse{}
		if n := clampPageSize(r.GetPageSize()); len(rows) > n {
			rows = rows[:n]
			last := rows[n-1]
			out.NextPageToken = s.codec.Encode("traces", bind, last.Ts, last.ID, "")
		}
		spans := make([]*lensv1.Span, 0, len(rows))
		for i := range rows {
			sp, err := spanToProto(&rows[i])
			if err != nil {
				return storeError(err)
			}
			spans = append(spans, sp)
		}
		out.Spans = spans
		resp = connect.NewResponse(out)
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

func (s *Service) GetTrace(ctx context.Context, req *connect.Request[lensv1.GetTraceRequest]) (*connect.Response[lensv1.GetTraceResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.GetTraceResponse]
	if cerr := s.guarded(ctx, r.GetWorkspace(), nil, func(ctx context.Context, projects []string) *connect.Error {
		if !traceIDShape(r.GetTraceId()) {
			return connect.NewError(connect.CodeInvalidArgument, errors.New(errTraceID))
		}
		rows, err := s.store.GetTrace(ctx, r.GetWorkspace(), r.GetTraceId(), projects, MaxRowsPerQuery)
		if err != nil {
			return storeError(err)
		}
		if len(rows) == 0 {
			return connect.NewError(connect.CodeNotFound, errors.New(errNotFound))
		}
		bodyRows, err := s.store.QueryTraceBodies(ctx, r.GetWorkspace(), r.GetTraceId(), projects)
		if err != nil {
			return storeError(err)
		}
		spans := make([]*lensv1.Span, 0, len(rows))
		for i := range rows {
			sp, err := spanToProto(&rows[i])
			if err != nil {
				return storeError(err)
			}
			spans = append(spans, sp)
		}
		bodies := make([]*lensv1.SpanBody, 0, len(bodyRows))
		for i := range bodyRows {
			b := &bodyRows[i]
			bodies = append(bodies, &lensv1.SpanBody{
				TraceId:          b.TraceID,
				SpanId:           b.SpanID,
				Kind:             b.Kind,
				Body:             b.BodyRedacted,
				RedactionRuleset: b.RedactionRuleset,
				CharCount:        int64(b.CharCount),
				Truncated:        b.Truncated,
				Ts:               timestamppb.New(b.Ts),
			})
		}
		resp = connect.NewResponse(&lensv1.GetTraceResponse{Spans: spans, Bodies: bodies})
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

func (s *Service) QueryTokenUsage(ctx context.Context, req *connect.Request[lensv1.QueryTokenUsageRequest]) (*connect.Response[lensv1.QueryTokenUsageResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.QueryTokenUsageResponse]
	kind, group := "usage", false
	if len(r.GetGroupBy()) > 0 {
		kind, group = "usage-groups", true
	}
	if cerr := s.guarded(ctx, r.GetWorkspace(), ptrOrNil(r.ProjectId), func(ctx context.Context, projects []string) *connect.Error {
		uq, bind, cerr := s.usageQuery(kind, group, r.GetWorkspace(), r.GetTimeRange(), r.GetReleaseDigest(), r.GetGroupBy(), r.GetPageSize(), r.GetPageToken(), projects, ptrOrNil(r.ProjectId))
		if cerr != nil {
			return cerr
		}
		out := &lensv1.QueryTokenUsageResponse{}
		if !group {
			hits, err := s.store.QueryTokenUsage(ctx, *uq)
			if err != nil {
				return storeError(err)
			}
			if n := clampPageSize(r.GetPageSize()); len(hits) > n {
				last := hits[n-1]
				hits = hits[:n]
				out.NextPageToken = s.codec.Encode("usage", bind, last.EventTime, 0, last.DedupKey)
			}
			records := make([]*lensv1.TokenUsageRecord, 0, len(hits))
			for i := range hits {
				records = append(records, usageToProto(&hits[i]))
			}
			out.Records = records
		} else {
			groups, err := s.store.QueryTokenUsageGroups(ctx, *uq)
			if err != nil {
				return storeError(err)
			}
			if n := clampPageSize(r.GetPageSize()); len(groups) > n {
				groups = groups[:n]
				out.NextPageToken = s.codec.EncodeDims(kind, bind, usageDims(uq.GroupBy, &groups[n-1]))
			}
			out.Groups = make([]*lensv1.TokenUsageGroup, 0, len(groups))
			for i := range groups {
				g := &groups[i]
				out.Groups = append(out.Groups, &lensv1.TokenUsageGroup{
					ProjectId:     g.ProjectID,
					ReleaseDigest: g.ReleaseDigest,
					Day:           g.Day,
					Model:         g.Model,
					TokensIn:      g.TokensIn,
					TokensOut:     g.TokensOut,
					Records:       g.Records,
					Requests:      g.Requests,
				})
			}
		}
		resp = connect.NewResponse(out)
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

func (s *Service) QueryCostRollup(ctx context.Context, req *connect.Request[lensv1.QueryCostRollupRequest]) (*connect.Response[lensv1.QueryCostRollupResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.QueryCostRollupResponse]
	if cerr := s.guarded(ctx, r.GetWorkspace(), ptrOrNil(r.ProjectId), func(ctx context.Context, projects []string) *connect.Error {
		uq, bind, cerr := s.usageQuery("cost-groups", true, r.GetWorkspace(), r.GetTimeRange(), "", r.GetGroupBy(), r.GetPageSize(), r.GetPageToken(), projects, ptrOrNil(r.ProjectId))
		if cerr != nil {
			return cerr
		}
		costNames := costDimNames(uq.GroupBy)
		if len(costNames) == 0 {
			costNames = []string{"release"}
		}
		hits, err := s.store.QueryCostRollup(ctx, *uq)
		if err != nil {
			return storeError(err)
		}
		out := &lensv1.QueryCostRollupResponse{Groups: make([]*lensv1.CostGroup, 0, len(hits))}
		if n := clampPageSize(r.GetPageSize()); len(hits) > n {
			hits = hits[:n]
			out.NextPageToken = s.codec.EncodeDims("cost-groups", bind, costDims(costNames, &hits[n-1]))
		}
		for i := range hits {
			h := &hits[i]
			out.Groups = append(out.Groups, &lensv1.CostGroup{
				ProjectId:     h.ProjectID,
				ReleaseDigest: h.ReleaseDigest,
				Day:           h.Day,
				CostMicros:    h.CostMicros,
				Currency:      h.Currency,
				Records:       h.Records,
			})
		}
		resp = connect.NewResponse(out)
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

func (s *Service) QueryReconciliation(ctx context.Context, req *connect.Request[lensv1.QueryReconciliationRequest]) (*connect.Response[lensv1.QueryReconciliationResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.QueryReconciliationResponse]
	if cerr := s.guarded(ctx, r.GetWorkspace(), nil, func(ctx context.Context, projects []string) *connect.Error {
		uq, bind, cerr := s.usageQuery("recon", true, r.GetWorkspace(), r.GetTimeRange(), deref(r.ReleaseDigest), nil, r.GetPageSize(), r.GetPageToken(), projects, nil)
		if cerr != nil {
			return cerr
		}
		hits, err := s.store.QueryReconciliation(ctx, *uq)
		if err != nil {
			return storeError(err)
		}
		out := &lensv1.QueryReconciliationResponse{Rows: make([]*lensv1.ReconciliationRow, 0, len(hits))}
		if n := clampPageSize(r.GetPageSize()); len(hits) > n {
			hits = hits[:n]
			out.NextPageToken = s.codec.EncodeDims("recon", bind, []string{hits[n-1].ReleaseDigest})
		}
		for i := range hits {
			h := &hits[i]
			out.Rows = append(out.Rows, &lensv1.ReconciliationRow{
				ReleaseDigest:             h.ReleaseDigest,
				ProviderReportedTokensIn:  h.ProvIn,
				ProviderReportedTokensOut: h.ProvOut,
				EstimatedTokensIn:         h.EstIn,
				EstimatedTokensOut:        h.EstOut,
				ProviderReportedCalls:     h.ProvCalls,
				EstimatedCalls:            h.EstCalls,
			})
		}
		resp = connect.NewResponse(out)
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

func (s *Service) QueryErrorRate(ctx context.Context, req *connect.Request[lensv1.QueryErrorRateRequest]) (*connect.Response[lensv1.QueryErrorRateResponse], error) {
	p := principal(ctx)
	if p == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New(errUnauthorized))
	}
	// The sa/fleet allowlist (§5.4): only the internal class reaches this
	// method. Dev bearer tokens are human-class, so the method is
	// deny-by-default unreachable there — synthetic internal contexts
	// (tests) and future mTLS identities are the only callers.
	if p.Class != ClassInternal {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New(errInternalOnly))
	}
	r := req.Msg
	var resp *connect.Response[lensv1.QueryErrorRateResponse]
	if cerr := s.guarded(ctx, r.GetWorkspace(), nil, func(ctx context.Context, projects []string) *connect.Error {
		bucket := int(r.GetBucketSeconds())
		if bucket == 0 {
			bucket = 300
		}
		if bucket < 60 || bucket > 3600 {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("lens: bucket_seconds must be within [60, 3600]"))
		}
		q := store.ErrorRateQuery{
			Workspace:     r.GetWorkspace(),
			ReleaseDigest: r.GetReleaseDigest(),
			Cluster:       r.GetCluster(),
			Projects:      projects,
			BucketSeconds: bucket,
			Limit:         MaxBuckets,
		}
		q.Start, q.End = timeRange(r.GetTimeRange())
		hits, err := s.store.QueryErrorRate(ctx, q)
		if err != nil {
			return storeError(err)
		}
		out := &lensv1.QueryErrorRateResponse{Buckets: make([]*lensv1.ErrorRateBucket, 0, len(hits))}
		for i := range hits {
			h := &hits[i]
			out.Buckets = append(out.Buckets, &lensv1.ErrorRateBucket{
				BucketStart: timestamppb.New(h.BucketStart),
				Total:       h.Total,
				Errored:     h.Errored,
			})
		}
		resp = connect.NewResponse(out)
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

// groupNames maps the proto GroupBy enum to its store dim name; unknown
// enum values map to "" and are ignored (forward compatibility).
var groupNames = map[lensv1.GroupBy]string{
	lensv1.GroupBy_GROUP_BY_PROJECT: "project",
	lensv1.GroupBy_GROUP_BY_RELEASE: "release",
	lensv1.GroupBy_GROUP_BY_DAY:     "day",
	lensv1.GroupBy_GROUP_BY_MODEL:   "model",
}

// canonicalDimNames is the store's group-by order (project, release, day,
// model). uq.GroupBy is built in this order so the service can extract a
// hit's dim tuple positionally for the dims cursor.
var canonicalDimNames = []string{"project", "release", "day", "model"}

// usageQuery builds the shared view-backed query (filters, optional
// group dims, pagination). kind separates cursor namespaces per method;
// group selects the dims-cursor parser (group modes) over the keyset
// parser (record mode). It returns the query plus the request-binding
// digest the handler must seal into any minted cursor — mint and decode
// share this single binding definition.
func (s *Service) usageQuery(kind string, group bool, workspace string, tr *lensv1.TimeRange, releaseDigest string, groupBy []lensv1.GroupBy, pageSize int32, pageToken string, projects []string, projectID *string) (*store.UsageQuery, string, *connect.Error) {
	uq := &store.UsageQuery{
		Workspace:     workspace,
		ProjectID:     projectID,
		Projects:      projects,
		ReleaseDigest: releaseDigest,
		Limit:         clampPageSize(pageSize) + 1,
	}
	uq.Start, uq.End = timeRange(tr)
	for _, name := range canonicalDimNames {
		for _, g := range groupBy {
			if groupNames[g] == name {
				uq.GroupBy = append(uq.GroupBy, name)
				break
			}
		}
	}
	// A requested groupBy that canonicalizes to zero effective dims —
	// all-unknown enums, or model-only on cost (model is not a cost dim) —
	// would fall through to the store's dims guard and surface as
	// Unavailable; reject it as an invalid argument instead. Cost
	// groupBy=nil (default release rollup) and recon's fixed shape stay
	// valid, and mixed known+unknown proceeds (forward-compat ignore).
	if group && len(groupBy) > 0 {
		eff := uq.GroupBy
		if kind == "cost-groups" {
			eff = costDimNames(uq.GroupBy)
		}
		if len(eff) == 0 {
			return nil, "", connect.NewError(connect.CodeInvalidArgument, errors.New(errNoGroupDims))
		}
	}
	var bindDims []string
	if group {
		switch kind {
		case "usage-groups":
			bindDims = uq.GroupBy
		case "cost-groups":
			bindDims = costDimNames(uq.GroupBy)
			if len(bindDims) == 0 {
				bindDims = []string{"release"}
			}
		}
	}
	bind := usageBinding(uq, bindDims)
	if pageToken != "" {
		if group {
			dims, err := s.codec.DecodeDims(kind, pageToken, bind, timeNow())
			if err != nil {
				return nil, "", connect.NewError(connect.CodeInvalidArgument, err)
			}
			if len(dims) != expectedDims(kind, uq.GroupBy) {
				return nil, "", connect.NewError(connect.CodeInvalidArgument, errCursorFormat)
			}
			uq.AfterDims = dims
		} else {
			ks, err := s.codec.Decode(kind, pageToken, bind, timeNow())
			if err != nil {
				return nil, "", connect.NewError(connect.CodeInvalidArgument, err)
			}
			uq.After = &ks
		}
	}
	return uq, bind, nil
}

// usageBinding derives the cursor-binding digest for a usage verb from
// its effective filters (and dims for group modes). bindDims nil means
// record mode or recon's fixed shape — no dim part.
func usageBinding(uq *store.UsageQuery, bindDims []string) string {
	parts := []string{
		uq.Workspace,
		strings.Join(sortedCopy(uq.Projects), ","),
		deref(uq.ProjectID),
		timeBound(uq.Start),
		timeBound(uq.End),
		uq.ReleaseDigest,
	}
	if bindDims != nil {
		parts = append(parts, strings.Join(bindDims, ","))
	}
	return cursorBinding(parts...)
}

// timeBound renders a filter bound as UnixNano, "" when unset.
func timeBound(t *time.Time) string {
	if t == nil {
		return ""
	}
	return strconv.FormatInt(t.UnixNano(), 10)
}

// sortedCopy canonicalizes the project-constraint order so the binding
// is stable regardless of the authorization layer's slice order.
func sortedCopy(ss []string) []string {
	out := append([]string(nil), ss...)
	sort.Strings(out)
	return out
}

// expectedDims is the arity a dims cursor must carry for the kind,
// derived from the request's canonical dims; the store re-checks against
// its own dim scan as defense in depth.
func expectedDims(kind string, groupBy []string) int {
	switch kind {
	case "usage-groups":
		return len(groupBy)
	case "cost-groups":
		if n := len(costDimNames(groupBy)); n > 0 {
			return n
		}
		return 1
	default:
		return 1
	}
}

// usageDims extracts a group hit's dim values in canonical order — the
// group-mode keyset position (a nil project coalesces to "").
func usageDims(names []string, g *store.UsageGroupHit) []string {
	out := make([]string, 0, len(names))
	for _, n := range names {
		switch n {
		case "project":
			out = append(out, deref(g.ProjectID))
		case "release":
			out = append(out, g.ReleaseDigest)
		case "day":
			out = append(out, g.Day)
		case "model":
			out = append(out, g.Model)
		}
	}
	return out
}

// costDimNames drops the model dim (not a cost dimension).
func costDimNames(names []string) []string {
	out := make([]string, 0, len(names))
	for _, n := range names {
		if n != "model" {
			out = append(out, n)
		}
	}
	return out
}

// costDims extracts a cost hit's dim values in canonical order; a nil
// project coalesces to "".
func costDims(names []string, h *store.CostHit) []string {
	out := make([]string, 0, len(names))
	for _, n := range names {
		switch n {
		case "project":
			out = append(out, deref(h.ProjectID))
		case "release":
			out = append(out, h.ReleaseDigest)
		case "day":
			out = append(out, h.Day)
		}
	}
	return out
}

func spanToProto(r *store.SpanRow) (*lensv1.Span, error) {
	attrs, err := jsonToStruct(r.Attributes)
	if err != nil {
		return nil, err
	}
	res, err := jsonToStruct(r.ResourceAttributes)
	if err != nil {
		return nil, err
	}
	return &lensv1.Span{
		TraceId:            r.TraceID,
		SpanId:             r.SpanID,
		ParentSpanId:       r.ParentSpanID,
		Name:               r.Name,
		SpanKind:           r.SpanKind,
		StatusCode:         r.StatusCode,
		StatusMessage:      r.StatusMessage,
		DurationNs:         r.DurationNs,
		Ts:                 timestamppb.New(r.Ts),
		ReleaseDigest:      r.ReleaseDigest,
		ReleaseRef:         r.ReleaseRef,
		Cluster:            r.Cluster,
		Provider:           r.Provider,
		Model:              r.Model,
		ErrorType:          r.ErrorType,
		ProjectId:          r.ProjectID,
		Attributes:         attrs,
		ResourceAttributes: res,
	}, nil
}

func jsonToStruct(raw []byte) (*structpb.Struct, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return structpb.NewStruct(m)
}

func usageToProto(h *store.UsageHit) *lensv1.TokenUsageRecord {
	return &lensv1.TokenUsageRecord{
		WorkspaceId:      h.WorkspaceID,
		ProjectId:        h.ProjectID,
		ReleaseCluster:   h.ReleaseCluster,
		ReleaseNamespace: h.ReleaseNamespace,
		ReleaseName:      h.ReleaseName,
		ReleaseDigest:    h.ReleaseDigest,
		EventTime:        timestamppb.New(h.EventTime),
		Provider:         h.Provider,
		Model:            h.Model,
		TokensIn:         h.TokensIn,
		TokensOut:        h.TokensOut,
		CacheReadTokens:  h.CacheRead,
		CacheWriteTokens: h.CacheWrite,
		TokenSource:      h.TokenSource,
		CostMicros:       h.CostMicros,
		CostCurrency:     h.CostCurrency,
		SourceKind:       h.SourceKind,
		Aggregate:        h.Aggregate,
		Requests:         h.Requests,
	}
}

func ptrOrNil(s *string) *string {
	if s == nil || *s == "" {
		return nil
	}
	return s
}

// sanitizeHeader strips CR/LF and bounds the length — an echoed header
// must never become a response-splitting vector.
func sanitizeHeader(v string) string {
	if i := strings.IndexAny(v, "\r\n"); i >= 0 {
		v = v[:i]
	}
	if len(v) > 128 {
		v = v[:128]
	}
	return v
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
