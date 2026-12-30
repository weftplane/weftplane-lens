package store

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

const maxBodiesPerTrace = 50_000

// SpanBodyRow is one opt-in, already-redacted span body (§7.2). Bodies are
// never written raw; the ingest pipeline fills body_redacted from the
// ruleset and retains the workspace tier bound.
type SpanBodyRow struct {
	Ts               time.Time
	TraceID          string
	SpanID           string
	WorkspaceID      string
	Kind             string
	BodyRedacted     string
	RedactionRuleset int32
	CharCount        int
	Truncated        bool
	RetentionDays    int16
}

// InsertSpanBodies persists bodies in one transaction; redelivery of the
// same (trace_id, span_id, kind) is a no-op.
func (s *Store) InsertSpanBodies(ctx context.Context, rows []SpanBodyRow) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	n := 0
	for _, r := range rows {
		var inserted int
		if err := tx.QueryRow(ctx, `with ins as (
			insert into lens.span_bodies
				(ts, trace_id, span_id, workspace_id, kind, body_redacted,
				 redaction_ruleset, char_count, truncated, retention_days)
			values ($1, $2, $3, $4::uuid, $5, $6, $7, $8, $9, $10)
			on conflict (trace_id, span_id, kind) do nothing
			returning 1
		) select count(*) from ins`,
			r.Ts, r.TraceID, r.SpanID, r.WorkspaceID, r.Kind, r.BodyRedacted,
			r.RedactionRuleset, r.CharCount, r.Truncated, r.RetentionDays,
		).Scan(&inserted); err != nil {
			return 0, err
		}
		n += inserted
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return n, nil
}

// QueryTraceBodies reads stored opt-in bodies for one trace. The optional
// projects narrowing mirrors GetTrace: project-scoped principals never see
// bodies outside their asserted projects.
func (s *Store) QueryTraceBodies(ctx context.Context, workspace, traceID string, projects []string) ([]SpanBodyRow, error) {
	w := &whereBuilder{}
	w.add("workspace_id = $%d::uuid", workspace)
	w.add("trace_id = $%d", traceID)
	if len(projects) > 0 {
		w.add("exists (select 1 from lens.spans s where s.workspace_id = span_bodies.workspace_id and s.trace_id = span_bodies.trace_id and s.span_id = span_bodies.span_id and s.project_id = any($%d::uuid[]))", projects)
	}
	sql := `select ts, trace_id, span_id, workspace_id, kind, body_redacted,
		redaction_ruleset, char_count, truncated, retention_days
		from lens.span_bodies where ` + w.where() +
		` order by ts, span_id, kind limit ` + strconv.Itoa(maxBodiesPerTrace)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (SpanBodyRow, int, error) {
		var b SpanBodyRow
		err := rows.Scan(&b.Ts, &b.TraceID, &b.SpanID, &b.WorkspaceID, &b.Kind,
			&b.BodyRedacted, &b.RedactionRuleset, &b.CharCount, &b.Truncated,
			&b.RetentionDays)
		return b, len(b.BodyRedacted) + 128, err
	})
}
