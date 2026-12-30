package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// QueryTimeout is the per-query statement_timeout (§5.4 guard: 30s). A var
// so integration tests can force the guard with a fast pg_sleep.
var QueryTimeout = 30 * time.Second

// ErrResultTooLarge maps to the §5.4 8MiB result-size cap (429
// telemetry-query-budget-exceeded at the query layer). The cap is
// enforced on the spans scans — attributes jsonb is the only unbounded
// per-row payload; view-backed rows are small and bounded by their LIMIT
// and grouping.
var ErrResultTooLarge = errors.New("store: result exceeds cap")

// maxResultBytes is the per-request result cap (§5.4).
const maxResultBytes = 8 << 20

// Keyset is a cursor position: spans paginate on (TS, ID), view-backed
// queries on (TS, S) where S is the secondary sort key (dedup_key). Both
// fields are always encoded; each query type reads the pair it orders by.
type Keyset struct {
	TS time.Time
	ID int64
	S  string
}

// whereBuilder accumulates parameterized predicates; add() assigns the
// placeholder number from the growing arg slice so callers never
// hand-count ordinals.
type whereBuilder struct {
	conds []string
	args  []any
}

func (w *whereBuilder) add(format string, v any) {
	w.args = append(w.args, v)
	w.conds = append(w.conds, fmt.Sprintf(format, len(w.args)))
}

// addN binds multiple values; each %d in the format becomes the next
// consecutive ordinal starting after the current arg count.
func (w *whereBuilder) addN(format string, v ...any) {
	base := len(w.args) + 1
	w.args = append(w.args, v...)
	var b strings.Builder
	next := 0
	for i := 0; i < len(format); i++ {
		if format[i] == '%' && i+1 < len(format) && format[i+1] == 'd' {
			b.WriteString(strconv.Itoa(base + next))
			next++
			i++
			continue
		}
		b.WriteByte(format[i])
	}
	w.conds = append(w.conds, b.String())
}

func (w *whereBuilder) where() string {
	if len(w.conds) == 0 {
		return "1=1"
	}
	return strings.Join(w.conds, " and ")
}

// read runs one guarded read: a transaction scoped to the §5.4
// statement_timeout, so a runaway scan is killed in the database, not
// just in a client context. The scan callback returns each row plus its
// approximate persisted-byte size (0 when rows are fixed-shape); the
// accumulated result is capped at maxResultBytes.
func read[T any](ctx context.Context, s *Store, sql string, args []any, scan func(rows pgx.Rows) (T, int, error)) ([]T, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := tx.Exec(ctx, fmt.Sprintf("set local statement_timeout = %d", QueryTimeout.Milliseconds())); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	size := 0
	for rows.Next() {
		v, n, err := scan(rows)
		if err != nil {
			return nil, err
		}
		size += n
		if size > maxResultBytes {
			return nil, ErrResultTooLarge
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// spanSelect is the shared spans projection; it must match scanSpan.
const spanSelect = `select id, ts, trace_id, span_id, parent_span_id, name, span_kind,
	status_code, status_message, duration_ns, workspace_id, project_id,
	release_digest, release_ref, cluster, provider, model, error_type,
	attributes, resource_attributes from lens.spans where `

func scanSpan(rows pgx.Rows) (SpanRow, int, error) {
	var r SpanRow
	if err := rows.Scan(&r.ID, &r.Ts, &r.TraceID, &r.SpanID, &r.ParentSpanID,
		&r.Name, &r.SpanKind, &r.StatusCode, &r.StatusMessage, &r.DurationNs,
		&r.WorkspaceID, &r.ProjectID, &r.ReleaseDigest, &r.ReleaseRef,
		&r.Cluster, &r.Provider, &r.Model, &r.ErrorType,
		&r.Attributes, &r.ResourceAttributes); err != nil {
		return r, 0, err
	}
	return r, len(r.Attributes) + len(r.ResourceAttributes) + 256, nil
}

// TraceQuery carries the QueryTraces predicates; every value is
// parameterized.
type TraceQuery struct {
	Workspace                              string
	Start, End                             *time.Time
	ReleaseDigest, ReleaseRef, Name, Model string
	StatusCode                             *int32
	ProjectID                              *string
	// Projects is the scope-narrowing injection: a principal with project
	// scopes never sees rows outside them, even inside a granted
	// workspace (§7.3 — the response can never exceed the asserted scope).
	Projects []string
	Limit    int
	After    *Keyset
}

// QueryTraces returns up to Limit spans, keyset-ordered by (ts, id).
func (s *Store) QueryTraces(ctx context.Context, q TraceQuery) ([]SpanRow, error) {
	w := &whereBuilder{}
	w.add("workspace_id = $%d::uuid", q.Workspace)
	if q.Start != nil {
		w.add("ts >= $%d::timestamptz", *q.Start)
	}
	if q.End != nil {
		w.add("ts < $%d::timestamptz", *q.End)
	}
	if q.ReleaseDigest != "" {
		w.add("release_digest = $%d", q.ReleaseDigest)
	}
	if q.ReleaseRef != "" {
		w.add("release_ref = $%d", q.ReleaseRef)
	}
	if q.Name != "" {
		w.add("name = $%d", q.Name)
	}
	if q.Model != "" {
		w.add("model = $%d", q.Model)
	}
	if q.StatusCode != nil {
		w.add("status_code = $%d", *q.StatusCode)
	}
	if q.ProjectID != nil {
		w.add("project_id = $%d::uuid", *q.ProjectID)
	}
	if len(q.Projects) > 0 {
		w.add("project_id = any($%d::uuid[])", q.Projects)
	}
	if q.After != nil {
		w.addN("(ts, id) > ($%d::timestamptz, $%d)", q.After.TS, q.After.ID)
	}
	return read(ctx, s, spanSelect+w.where()+` order by ts, id limit `+strconv.Itoa(q.Limit),
		w.args, scanSpan)
}

// GetTrace returns one trace's spans ordered by (ts, span_id). Attribute
// payloads are scrubbed; opt-in bodies live separately in lens.span_bodies
// and are never merged into span attributes.
func (s *Store) GetTrace(ctx context.Context, workspace, traceID string, projects []string, limit int) ([]SpanRow, error) {
	w := &whereBuilder{}
	w.add("workspace_id = $%d::uuid", workspace)
	w.add("trace_id = $%d", traceID)
	if len(projects) > 0 {
		w.add("project_id = any($%d::uuid[])", projects)
	}
	return read(ctx, s, spanSelect+w.where()+` order by ts, span_id limit `+strconv.Itoa(limit),
		w.args, scanSpan)
}

// UsageQuery carries the view-backed query parameters. GroupBy values are
// "project" | "release" | "day" | "model"; empty = record mode.
type UsageQuery struct {
	Workspace     string
	ProjectID     *string
	Projects      []string
	Start, End    *time.Time
	ReleaseDigest string
	GroupBy       []string
	Limit         int
	After         *Keyset
	// AfterDims is the group-mode keyset position: the previous page's
	// last row dim values in canonical dim order, compared as a Postgres
	// row-value tuple against the same expressions the query groups and
	// orders by.
	AfterDims []string
}

// usageWhere builds the shared view predicates; the view's time column is
// event_time and scope narrowing rides project_id.
func usageWhere(q *UsageQuery) *whereBuilder {
	w := &whereBuilder{}
	w.add("workspace_id = $%d::uuid", q.Workspace)
	if q.ProjectID != nil {
		w.add("project_id = $%d::uuid", *q.ProjectID)
	}
	if len(q.Projects) > 0 {
		w.add("project_id = any($%d::uuid[])", q.Projects)
	}
	if q.Start != nil {
		w.add("event_time >= $%d::timestamptz", *q.Start)
	}
	if q.End != nil {
		w.add("event_time < $%d::timestamptz", *q.End)
	}
	if q.ReleaseDigest != "" {
		w.add("release_digest = $%d", q.ReleaseDigest)
	}
	if q.After != nil {
		w.addN("(event_time, dedup_key) > ($%d::timestamptz, $%d)", q.After.TS, q.After.S)
	}
	return w
}

// UsageHit is one winning row of lens.token_usage (§5.3).
type UsageHit struct {
	WorkspaceID      string
	ProjectID        *string
	ReleaseCluster   string
	ReleaseNamespace string
	ReleaseName      string
	ReleaseDigest    string
	EventTime        time.Time
	Provider, Model  string
	TokensIn         int64
	TokensOut        int64
	CacheRead        int64
	CacheWrite       int64
	TokenSource      string
	CostMicros       *int64
	CostCurrency     *string
	SourceKind       string
	DedupKey         string
	Aggregate        bool
	Requests         int64
}

// QueryTokenUsage reads the precedence view in record mode, keyset-
// ordered by (event_time, dedup_key). Usage and reconciliation reads
// go through this view so a call carrying both signals counts once.
func (s *Store) QueryTokenUsage(ctx context.Context, q UsageQuery) ([]UsageHit, error) {
	w := usageWhere(&q)
	sql := `select workspace_id, project_id, release_cluster, release_namespace,
		release_name, release_digest, event_time, provider, model,
		tokens_in, tokens_out, cache_read_tokens, cache_write_tokens,
		token_source, cost_micros, cost_currency, source_kind, dedup_key,
		aggregate, requests
		from lens.token_usage where ` + w.where() +
		` order by event_time, dedup_key limit ` + strconv.Itoa(q.Limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (UsageHit, int, error) {
		var h UsageHit
		err := rows.Scan(&h.WorkspaceID, &h.ProjectID, &h.ReleaseCluster,
			&h.ReleaseNamespace, &h.ReleaseName, &h.ReleaseDigest, &h.EventTime,
			&h.Provider, &h.Model, &h.TokensIn, &h.TokensOut, &h.CacheRead,
			&h.CacheWrite, &h.TokenSource, &h.CostMicros, &h.CostCurrency,
			&h.SourceKind, &h.DedupKey, &h.Aggregate, &h.Requests)
		return h, 0, err
	})
}

// groupDims maps group names to their select expression (canonical order:
// project, release, day, model). The day dim is UTC (§6.3 rollups);
// project coalesces to ” so the dynamic scan never sees SQL NULL.
var groupDims = map[string]string{
	"project": "coalesce(project_id::text, '')",
	"release": "release_digest",
	"day":     "to_char(event_time at time zone 'UTC', 'YYYY-MM-DD')",
	"model":   "model",
}

// dimScan prepares the dynamic group-by projection: select expressions,
// matching scan destinations, and the canonical dim names. Only requested
// dims are selected; positions line up between the three slices.
type dimScan struct {
	exprs []string
	dests []any
	names []string
	strs  []*string // holders for the non-project dims, in expr order
	projs []*string // holders for the project dim, in expr order
}

func newDimScan(requested []string) *dimScan {
	d := &dimScan{}
	for _, name := range []string{"project", "release", "day", "model"} {
		for _, r := range requested {
			if r != name {
				continue
			}
			d.exprs = append(d.exprs, groupDims[name])
			d.names = append(d.names, name)
			if name == "project" {
				p := new(string)
				d.projs = append(d.projs, p)
				d.dests = append(d.dests, p)
			} else {
				s := new(string)
				d.strs = append(d.strs, s)
				d.dests = append(d.dests, s)
			}
			break
		}
	}
	return d
}

// dims returns the canonical ordered requested dimension names.
func canonicalDims(requested []string) []string {
	var out []string
	for _, name := range []string{"project", "release", "day", "model"} {
		for _, r := range requested {
			if r == name {
				out = append(out, name)
				break
			}
		}
	}
	return out
}

func ordinalList(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = strconv.Itoa(i + 1)
	}
	return strings.Join(parts, ", ")
}

// addDimsTuple binds the group-mode keyset predicate: a Postgres row-value
// comparison over the group expressions against the previous page's last
// row. The comparison order matches the group-by ORDER BY, so pages chain
// without offset scans. Arity must equal the dim count.
func addDimsTuple(w *whereBuilder, exprs []string, vals []string) error {
	if len(vals) != len(exprs) {
		return errors.New("store: dims cursor arity mismatch")
	}
	anyVals := make([]any, len(vals))
	for i, v := range vals {
		anyVals[i] = v
	}
	rhs := "$%d" + strings.Repeat(", $%d", len(vals)-1)
	w.addN("("+strings.Join(exprs, ", ")+") > ("+rhs+")", anyVals...)
	return nil
}

// UsageGroupHit is one aggregated group; only requested dimensions are
// populated.
type UsageGroupHit struct {
	ProjectID     *string
	ReleaseDigest string
	Day           string
	Model         string
	TokensIn      int64
	TokensOut     int64
	Records       int64
	Requests      int64
}

// QueryTokenUsageGroups reads the precedence view in group mode.
func (s *Store) QueryTokenUsageGroups(ctx context.Context, q UsageQuery) ([]UsageGroupHit, error) {
	w := usageWhere(&q)
	dims := canonicalDims(q.GroupBy)
	ds := newDimScan(q.GroupBy)
	if len(dims) == 0 {
		return nil, errors.New("store: group mode needs at least one dimension")
	}
	if len(q.AfterDims) > 0 {
		if err := addDimsTuple(w, ds.exprs, q.AfterDims); err != nil {
			return nil, err
		}
	}
	sql := `select ` + strings.Join(ds.exprs, ", ") + `, sum(tokens_in), sum(tokens_out), count(*), sum(requests)
		from lens.token_usage where ` + w.where() + ` group by ` + ordinalList(len(dims)) +
		` order by ` + ordinalList(len(dims)) + ` limit ` + strconv.Itoa(q.Limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (UsageGroupHit, int, error) {
		var h UsageGroupHit
		tail := []any{&h.TokensIn, &h.TokensOut, &h.Records, &h.Requests}
		if err := rows.Scan(append(ds.dests, tail...)...); err != nil {
			return h, 0, err
		}
		projI, strI := 0, 0
		for _, name := range ds.names {
			switch name {
			case "project":
				if p := ds.projs[projI]; p != nil && *p != "" {
					v := *p
					h.ProjectID = &v
				}
				projI++
			case "release":
				h.ReleaseDigest = *ds.strs[strI]
				strI++
			case "day":
				h.Day = *ds.strs[strI]
				strI++
			case "model":
				h.Model = *ds.strs[strI]
				strI++
			}
		}
		return h, 0, nil
	})
}

// CostHit is one cost rollup group; unpriced rows are excluded, not
// zeroed (cost is never invented).
type CostHit struct {
	ProjectID     *string
	ReleaseDigest string
	Day           string
	CostMicros    int64
	Currency      string
	Records       int64
}

// QueryCostRollup aggregates priced view rows by the requested dims
// (§6.3: workspace → project → release digest → day; model is not a cost
// dimension).
func (s *Store) QueryCostRollup(ctx context.Context, q UsageQuery) ([]CostHit, error) {
	w := usageWhere(&q)
	var requested []string
	for _, d := range canonicalDims(q.GroupBy) {
		if d != "model" {
			requested = append(requested, d)
		}
	}
	if len(requested) == 0 {
		requested = []string{"release"}
	}
	ds := newDimScan(requested)
	if len(q.AfterDims) > 0 {
		if err := addDimsTuple(w, ds.exprs, q.AfterDims); err != nil {
			return nil, err
		}
	}
	sql := `select ` + strings.Join(ds.exprs, ", ") + `, sum(cost_micros), min(cost_currency), count(*)
		from lens.token_usage where ` + w.where() + ` and cost_micros is not null
		group by ` + ordinalList(len(ds.exprs)) + ` order by ` + ordinalList(len(ds.exprs)) +
		` limit ` + strconv.Itoa(q.Limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (CostHit, int, error) {
		var h CostHit
		tail := []any{&h.CostMicros, &h.Currency, &h.Records}
		if err := rows.Scan(append(ds.dests, tail...)...); err != nil {
			return h, 0, err
		}
		projI, strI := 0, 0
		for _, name := range ds.names {
			switch name {
			case "project":
				if p := ds.projs[projI]; p != nil && *p != "" {
					v := *p
					h.ProjectID = &v
				}
				projI++
			case "release":
				h.ReleaseDigest = *ds.strs[strI]
				strI++
			case "day":
				h.Day = *ds.strs[strI]
				strI++
			}
		}
		return h, 0, nil
	})
}

// ReconHit is one release's source deltas read through the precedence
// view: a call carrying both signals counts once (as provider_reported);
// estimated sums are the estimated-only winners.
type ReconHit struct {
	ReleaseDigest string
	ProvIn        int64
	ProvOut       int64
	EstIn         int64
	EstOut        int64
	ProvCalls     int64
	EstCalls      int64
}

// QueryReconciliation aggregates the §6.3 deltas per release. Lens serves
// deltas only — the 5% judgment is the S4 eval leg.
func (s *Store) QueryReconciliation(ctx context.Context, q UsageQuery) ([]ReconHit, error) {
	w := usageWhere(&q)
	if len(q.AfterDims) > 0 {
		if err := addDimsTuple(w, []string{"release_digest"}, q.AfterDims); err != nil {
			return nil, err
		}
	}
	sql := `select release_digest,
			coalesce(sum(tokens_in) filter (where token_source = 'provider_reported'), 0),
			coalesce(sum(tokens_out) filter (where token_source = 'provider_reported'), 0),
			coalesce(sum(tokens_in) filter (where token_source = 'estimated'), 0),
			coalesce(sum(tokens_out) filter (where token_source = 'estimated'), 0),
			count(*) filter (where token_source = 'provider_reported'),
			count(*) filter (where token_source = 'estimated')
		from lens.token_usage where ` + w.where() + `
		group by release_digest order by release_digest limit ` + strconv.Itoa(q.Limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (ReconHit, int, error) {
		var h ReconHit
		err := rows.Scan(&h.ReleaseDigest, &h.ProvIn, &h.ProvOut, &h.EstIn,
			&h.EstOut, &h.ProvCalls, &h.EstCalls)
		return h, 0, err
	})
}

// ErrorRateHit is one time bucket of the §5.4 error-rate series.
type ErrorRateHit struct {
	BucketStart time.Time
	Total       int64
	Errored     int64
}

// ErrorRateQuery filters the error-rate series; BucketSeconds is clamped
// by the caller.
type ErrorRateQuery struct {
	Workspace     string
	ReleaseDigest string
	Cluster       string
	Start, End    *time.Time
	Projects      []string
	BucketSeconds int
	Limit         int
}

// QueryErrorRate buckets spans by time; errored = status_code 2 (ERROR)
// or a non-empty error_type. Internal-only at the query layer (sa/fleet
// allowlist).
func (s *Store) QueryErrorRate(ctx context.Context, q ErrorRateQuery) ([]ErrorRateHit, error) {
	w := &whereBuilder{}
	w.add("workspace_id = $%d::uuid", q.Workspace)
	if q.ReleaseDigest != "" {
		w.add("release_digest = $%d", q.ReleaseDigest)
	}
	if q.Cluster != "" {
		w.add("cluster = $%d", q.Cluster)
	}
	if q.Start != nil {
		w.add("ts >= $%d::timestamptz", *q.Start)
	}
	if q.End != nil {
		w.add("ts < $%d::timestamptz", *q.End)
	}
	if len(q.Projects) > 0 {
		w.add("project_id = any($%d::uuid[])", q.Projects)
	}
	w.args = append(w.args, q.BucketSeconds)
	b := strconv.Itoa(len(w.args))
	sql := `select to_timestamp(floor(extract(epoch from ts) / $` + b + `) * $` + b + `),
			count(*),
			count(*) filter (where status_code = 2 or error_type <> '')
		from lens.spans where ` + w.where() + ` group by 1 order by 1 limit ` +
		strconv.Itoa(q.Limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (ErrorRateHit, int, error) {
		var h ErrorRateHit
		err := rows.Scan(&h.BucketStart, &h.Total, &h.Errored)
		return h, 0, err
	})
}

// DeployEventRow mirrors lens.deploy_events (§3.3 consumer payload).
type DeployEventRow struct {
	ID               int64
	EventID          string
	EventTime        time.Time
	Type             string
	Wefteventversion int32
	WorkspaceID      string
	ProjectID        *string
	ReleaseNamespace string
	ReleaseName      string
	ReleaseDigest    string
	Cluster          string
	Data             []byte // jsonb
}

// InsertDeployEvent is the deploy-event consumer's INSERT path: redelivery
// of an event_id is a no-op.
func (s *Store) InsertDeployEvent(ctx context.Context, r DeployEventRow) (int, error) {
	var inserted int
	err := s.Pool.QueryRow(ctx, `with ins as (
		insert into lens.deploy_events
			(event_id, event_time, type, wefteventversion, workspace_id, project_id,
			 release_namespace, release_name, release_digest, cluster, data)
		values ($1::uuid, $2, $3, $4, $5::uuid, $6::uuid, $7, $8, $9, $10, $11::jsonb)
		on conflict (event_id) do nothing
		returning 1
	) select count(*) from ins`,
		r.EventID, r.EventTime, r.Type, r.Wefteventversion, r.WorkspaceID, r.ProjectID,
		r.ReleaseNamespace, r.ReleaseName, r.ReleaseDigest, r.Cluster, r.Data,
	).Scan(&inserted)
	return inserted, err
}
