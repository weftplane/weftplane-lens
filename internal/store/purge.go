package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/weftplane/weftplane-lens/internal/metrics"
)

// ErrPurgeInProgress means another live worker holds the purge advisory lock.
var ErrPurgeInProgress = errors.New("lens: purge already running")

// PurgeScope selects the rows a GDPR-style purge deletes (§5.7). Empty
// fields mean the whole workspace; populated fields are ANDed.
type PurgeScope struct {
	ProjectID     *string    `json:"project_id,omitempty"`
	ReleaseDigest string     `json:"release_digest,omitempty"`
	TraceIDs      []string   `json:"trace_ids,omitempty"`
	Start         *time.Time `json:"start,omitempty"`
	End           *time.Time `json:"end,omitempty"`
}

// PurgeLedgerRow mirrors lens.purge_ledger.
type PurgeLedgerRow struct {
	PurgeID     string
	WorkspaceID string
	RequestedBy *string
	RequestedAt time.Time
	Scope       []byte
	Status      string
	RowsDeleted []byte
	Attempts    int
	LastError   *string
	CompletedAt *time.Time
}

const (
	maxPurgeAttempts = 3
	purgeBatchSize   = 2000
)

// PurgeRetryBackoff is the base retry delay (tests may shorten it).
var PurgeRetryBackoff = 200 * time.Millisecond

// CreatePurge inserts a pending purge-ledger row.
func (s *Store) CreatePurge(ctx context.Context, r PurgeLedgerRow) error {
	if len(r.Scope) == 0 {
		r.Scope = []byte("{}")
	}
	if len(r.RowsDeleted) == 0 {
		r.RowsDeleted = []byte("{}")
	}
	_, err := s.Pool.Exec(ctx, `insert into lens.purge_ledger
		(purge_id, workspace_id, requested_by, scope, status, rows_deleted)
		values ($1::uuid, $2::uuid, $3::uuid, $4::jsonb, 'pending', '{}'::jsonb)`,
		r.PurgeID, r.WorkspaceID, r.RequestedBy, r.Scope)
	return err
}

// GetPurge loads a purge ledger row scoped to workspace.
func (s *Store) GetPurge(ctx context.Context, workspace, purgeID string) (*PurgeLedgerRow, error) {
	var r PurgeLedgerRow
	err := s.Pool.QueryRow(ctx, `select purge_id::text, workspace_id::text, requested_by::text,
		requested_at, scope, status, rows_deleted, attempts, last_error, completed_at
		from lens.purge_ledger where purge_id = $1::uuid and workspace_id = $2::uuid`,
		purgeID, workspace).Scan(&r.PurgeID, &r.WorkspaceID, &r.RequestedBy,
		&r.RequestedAt, &r.Scope, &r.Status, &r.RowsDeleted, &r.Attempts, &r.LastError, &r.CompletedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &r, nil
}

// ListResumablePurges returns pending and crash-interrupted purge ids in
// request order so startup recovery can re-enqueue them.
func (s *Store) ListResumablePurges(ctx context.Context) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `select purge_id::text
		from lens.purge_ledger
		where status in ('pending', 'running')
		order by requested_at, purge_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ExecutePurge runs the batched delete for purgeID with count verification
// and bounded retries. Bodies are deleted first; all table deletes and the
// completed ledger write commit in one transaction so a failure leaves the
// scope fully intact. A session advisory lock keeps replicas from running
// the same purge concurrently; non-terminal failures go back to pending.
func (s *Store) ExecutePurge(ctx context.Context, purgeID string) error {
	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	pc := conn.Conn()
	lockKey := "lens:purge:" + purgeID
	var locked bool
	if err := pc.QueryRow(ctx, `select pg_try_advisory_lock(hashtextextended($1, 0))`, lockKey).Scan(&locked); err != nil {
		conn.Release()
		return err
	}
	if !locked {
		conn.Release()
		return ErrPurgeInProgress
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var ok bool
		err := pc.QueryRow(unlockCtx, `select pg_advisory_unlock(hashtextextended($1, 0))`, lockKey).Scan(&ok)
		if err != nil || !ok {
			_ = pc.Close(unlockCtx)
		}
		conn.Release()
	}()

	var lastErr error
	interrupted := false
retryLoop:
	for attempt := 1; attempt <= maxPurgeAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			lastErr = err
			interrupted = true
			s.recordPurgeFailure(ctx, purgeID, err, false)
			break
		}
		err := s.runPurgeAttempt(ctx, pc, purgeID)
		if err == nil {
			metrics.PurgeRuns.WithLabelValues("completed").Inc()
			return nil
		}
		if errors.Is(err, ErrNotFound) {
			metrics.PurgeRuns.WithLabelValues("failed").Inc()
			return err
		}
		lastErr = err
		if ctx.Err() != nil {
			interrupted = true
			s.recordPurgeFailure(ctx, purgeID, err, false)
			break
		}
		if attempt == maxPurgeAttempts {
			s.recordPurgeFailure(ctx, purgeID, err, true)
			break
		}
		s.recordPurgeFailure(ctx, purgeID, err, false)
		timer := time.NewTimer(PurgeRetryBackoff * time.Duration(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			lastErr = ctx.Err()
			interrupted = true
			s.recordPurgeFailure(ctx, purgeID, lastErr, false)
			break retryLoop
		case <-timer.C:
		}
	}
	if interrupted {
		metrics.PurgeRuns.WithLabelValues("pending").Inc()
	} else {
		metrics.PurgeRuns.WithLabelValues("failed").Inc()
	}
	return lastErr
}

func (s *Store) recordPurgeFailure(parent context.Context, purgeID string, cause error, terminal bool) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
	defer cancel()
	msg := cause.Error()
	if len(msg) > 500 {
		msg = msg[:500]
	}
	if terminal {
		_, _ = s.Pool.Exec(ctx, `update lens.purge_ledger
			set status = 'failed', last_error = $2, completed_at = now()
			where purge_id = $1::uuid and status <> 'completed'`, purgeID, msg)
		return
	}
	_, _ = s.Pool.Exec(ctx, `update lens.purge_ledger
		set status = 'pending', last_error = $2, completed_at = null
		where purge_id = $1::uuid and status <> 'completed'`, purgeID, msg)
}

func (s *Store) runPurgeAttempt(ctx context.Context, pc *pgx.Conn, purgeID string) error {
	var (
		workspace string
		scopeRaw  []byte
	)
	err := pc.QueryRow(ctx, `update lens.purge_ledger
		set status = 'running', attempts = attempts + 1, last_error = null, completed_at = null
		where purge_id = $1::uuid and status <> 'completed'
		returning workspace_id::text, scope`, purgeID).Scan(&workspace, &scopeRaw)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var status string
		err = pc.QueryRow(ctx, `select status from lens.purge_ledger where purge_id = $1::uuid`, purgeID).Scan(&status)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if status == "completed" {
			return nil
		}
		return fmt.Errorf("purge %s: ledger status %q", purgeID, status)
	}
	var scope PurgeScope
	if err := json.Unmarshal(scopeRaw, &scope); err != nil {
		return fmt.Errorf("purge scope: %w", err)
	}

	tx, err := pc.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	deleted := map[string]int64{
		"span_bodies": 0, "spans": 0, "usage_records": 0, "deploy_events": 0,
	}

	bodyWB := &whereBuilder{}
	bodyWB.add("workspace_id = $%d::uuid", workspace)
	if len(scope.TraceIDs) > 0 {
		bodyWB.add("trace_id = any($%d::text[])", scope.TraceIDs)
	}
	if scope.ProjectID != nil || scope.ReleaseDigest != "" || scope.Start != nil || scope.End != nil {
		addTraceSubquery(bodyWB, workspace, scope)
	}
	if deleted["span_bodies"], err = purgeTable(ctx, tx, "span_bodies", bodyWB); err != nil {
		return err
	}

	spansWB := &whereBuilder{}
	addScopeFilters(spansWB, workspace, scope, "ts", true)
	if deleted["spans"], err = purgeTable(ctx, tx, "spans", spansWB); err != nil {
		return err
	}

	usageWB := &whereBuilder{}
	addScopeFilters(usageWB, workspace, scope, "event_time", true)
	if deleted["usage_records"], err = purgeTable(ctx, tx, "usage_records", usageWB); err != nil {
		return err
	}

	if len(scope.TraceIDs) == 0 {
		eventsWB := &whereBuilder{}
		addScopeFilters(eventsWB, workspace, scope, "event_time", false)
		if deleted["deploy_events"], err = purgeTable(ctx, tx, "deploy_events", eventsWB); err != nil {
			return err
		}
	}

	rowsJSON, err := json.Marshal(deleted)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `update lens.purge_ledger
		set status = 'completed', rows_deleted = $2::jsonb, completed_at = now(), last_error = null
		where purge_id = $1::uuid`, purgeID, rowsJSON); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func addScopeFilters(w *whereBuilder, workspace string, scope PurgeScope, timeCol string, withTrace bool) {
	w.add("workspace_id = $%d::uuid", workspace)
	if scope.ProjectID != nil {
		w.add("project_id = $%d::uuid", *scope.ProjectID)
	}
	if scope.ReleaseDigest != "" {
		w.add("release_digest = $%d", scope.ReleaseDigest)
	}
	if withTrace && len(scope.TraceIDs) > 0 {
		w.add("trace_id = any($%d::text[])", scope.TraceIDs)
	}
	if scope.Start != nil {
		w.add(timeCol+" >= $%d::timestamptz", *scope.Start)
	}
	if scope.End != nil {
		w.add(timeCol+" < $%d::timestamptz", *scope.End)
	}
}

// addTraceSubquery restricts span_bodies to rows whose span matches the
// project/release/time scope. Placeholders continue the outer builder's
// numbering because the subquery shares the single argument list.
func addTraceSubquery(w *whereBuilder, workspace string, scope PurgeScope) {
	var sb strings.Builder
	add := func(cond string, v any) {
		w.args = append(w.args, v)
		if sb.Len() > 0 {
			sb.WriteString(" and ")
		}
		fmt.Fprintf(&sb, cond, len(w.args))
	}
	add("workspace_id = $%d::uuid", workspace)
	if scope.ProjectID != nil {
		add("project_id = $%d::uuid", *scope.ProjectID)
	}
	if scope.ReleaseDigest != "" {
		add("release_digest = $%d", scope.ReleaseDigest)
	}
	if scope.Start != nil {
		add("ts >= $%d::timestamptz", *scope.Start)
	}
	if scope.End != nil {
		add("ts < $%d::timestamptz", *scope.End)
	}
	w.conds = append(w.conds, "trace_id in (select trace_id from lens.spans where "+sb.String()+")")
}

// purgeTable counts the expected rows, deletes them in bounded ctid
// batches, and verifies the deleted count equals the expected count.
func purgeTable(ctx context.Context, tx pgx.Tx, table string, w *whereBuilder) (int64, error) {
	var expected int64
	if err := tx.QueryRow(ctx, `select count(*) from lens.`+table+` where `+w.where(), w.args...).Scan(&expected); err != nil {
		return 0, err
	}
	if expected == 0 {
		return 0, nil
	}
	var total int64
	for {
		tag, err := tx.Exec(ctx, `delete from lens.`+table+`
			where ctid in (select ctid from lens.`+table+` where `+w.where()+` limit `+fmt.Sprint(purgeBatchSize)+`)`,
			w.args...)
		if err != nil {
			return 0, err
		}
		n := tag.RowsAffected()
		total += n
		if n == 0 {
			break
		}
	}
	if total != expected {
		return 0, fmt.Errorf("purge %s: expected %d rows, deleted %d", table, expected, total)
	}
	return total, nil
}
