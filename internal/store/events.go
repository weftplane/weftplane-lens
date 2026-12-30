package store

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

// DeployEventQuery filters the release telemetry timeline.
type DeployEventQuery struct {
	Workspace        string
	ReleaseNamespace string
	ReleaseName      string
	Start, End       *time.Time
	ProjectID        *string
	Projects         []string
	Limit            int
	After            *Keyset
}

// QueryDeployEvents reads lens.deploy_events ordered by (event_time, id)
// with keyset pagination. Lens-held cursor order matches the consumer's
// per-time ordering.
func (s *Store) QueryDeployEvents(ctx context.Context, q DeployEventQuery) ([]DeployEventRow, error) {
	w := &whereBuilder{}
	w.add("workspace_id = $%d::uuid", q.Workspace)
	if q.ReleaseNamespace != "" {
		w.add("release_namespace = $%d", q.ReleaseNamespace)
	}
	if q.ReleaseName != "" {
		w.add("release_name = $%d", q.ReleaseName)
	}
	if q.Start != nil {
		w.add("event_time >= $%d::timestamptz", *q.Start)
	}
	if q.End != nil {
		w.add("event_time < $%d::timestamptz", *q.End)
	}
	if q.ProjectID != nil {
		w.add("project_id = $%d::uuid", *q.ProjectID)
	}
	if len(q.Projects) > 0 {
		w.add("project_id = any($%d::uuid[])", q.Projects)
	}
	if q.After != nil {
		w.addN("(event_time, id) > ($%d::timestamptz, $%d)", q.After.TS, q.After.ID)
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	sql := `select id, event_id, event_time, type, wefteventversion, workspace_id,
		project_id, release_namespace, release_name, release_digest, cluster, data
		from lens.deploy_events where ` + w.where() +
		` order by event_time, id limit ` + strconv.Itoa(limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (DeployEventRow, int, error) {
		var r DeployEventRow
		err := rows.Scan(&r.ID, &r.EventID, &r.EventTime, &r.Type, &r.Wefteventversion,
			&r.WorkspaceID, &r.ProjectID, &r.ReleaseNamespace, &r.ReleaseName,
			&r.ReleaseDigest, &r.Cluster, &r.Data)
		return r, 0, err
	})
}

// GetEventCursor returns the Lens-held cursor for a named event stream
// ("" when no cursor has been recorded yet).
func (s *Store) GetEventCursor(ctx context.Context, name string) (string, error) {
	var cursor string
	err := s.Pool.QueryRow(ctx, `select coalesce(cursor_event_id, '')
		from lens.event_cursors where name = $1`, name).Scan(&cursor)
	if err != nil {
		if err == pgx.ErrNoRows {
			return "", nil
		}
		return "", err
	}
	return cursor, nil
}

// SetEventCursor advances the Lens-held cursor to eventID.
func (s *Store) SetEventCursor(ctx context.Context, name, eventID string) error {
	if eventID == "" {
		return nil
	}
	_, err := s.Pool.Exec(ctx, `insert into lens.event_cursors (name, cursor_event_id, updated_at)
		values ($1, $2, now())
		on conflict (name) do update
		set cursor_event_id = excluded.cursor_event_id, updated_at = now()`,
		name, eventID)
	return err
}
