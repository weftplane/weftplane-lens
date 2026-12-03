package store

import (
	"context"
	"time"
)

// SpanRow is one persisted OTLP span (design-lens §4.2 adapted to
// Postgres). Cluster is stamped server-side from the ingest binding —
// never taken from client claims (§7.1). ID is the row identity; reads
// fill it (keyset pagination), inserts leave it zero.
type SpanRow struct {
	ID                 int64
	Ts                 time.Time
	TraceID            string
	SpanID             string
	ParentSpanID       string
	Name               string
	SpanKind           int32
	StatusCode         int32
	StatusMessage      string
	DurationNs         int64
	WorkspaceID        string
	ProjectID          *string
	ReleaseDigest      string
	ReleaseRef         string
	Cluster            string
	Provider           string
	Model              string
	ErrorType          string
	Attributes         []byte
	ResourceAttributes []byte
	SchemaVersion      int32
}

const insertSpanCols = `ts, trace_id, span_id, parent_span_id, name, span_kind,
	status_code, status_message, duration_ns, workspace_id, project_id,
	release_digest, release_ref, cluster, provider, model, error_type,
	attributes, resource_attributes, schema_version`

// InsertSpans writes a batch in one transaction; (trace_id, span_id)
// conflicts (OTLP retry redelivery) are no-ops. The count is rows that
// are durably present after the call, mirroring InsertUsageRecords.
func (s *Store) InsertSpans(ctx context.Context, rows []SpanRow) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	n := 0
	for i := range rows {
		r := &rows[i]
		// nil maps are empty objects, not NULLs (columns default '{}').
		if r.Attributes == nil {
			r.Attributes = []byte("{}")
		}
		if r.ResourceAttributes == nil {
			r.ResourceAttributes = []byte("{}")
		}
		var inserted int
		if err := tx.QueryRow(ctx, `with ins as (
			insert into lens.spans (`+insertSpanCols+`)
			values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
			on conflict (trace_id, span_id) do nothing
			returning 1
		) select count(*) from ins`,
			r.Ts, r.TraceID, r.SpanID, r.ParentSpanID, r.Name, r.SpanKind,
			r.StatusCode, r.StatusMessage, r.DurationNs, r.WorkspaceID, r.ProjectID,
			r.ReleaseDigest, r.ReleaseRef, r.Cluster, r.Provider, r.Model, r.ErrorType,
			r.Attributes, r.ResourceAttributes, r.SchemaVersion,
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
