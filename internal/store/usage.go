package store

import (
	"context"
	"time"
)

// UsageRow is one scrubbed, validated usage-v1 record ready for
// write-through persistence. Aggregate rows (§5.2) carry Aggregate=true,
// an AggregateKey (dedup key), and AggregateRequests; per-request rows
// leave those zero.
type UsageRow struct {
	CanonicalHash      []byte
	UsageSchemaVersion int
	EventTime          time.Time
	RequestID          string
	TraceID            string
	Class              string
	WorkspaceID        string
	ProjectID          *string
	ReleaseCluster     string
	ReleaseNamespace   string
	ReleaseName        string
	ReleaseDigest      string
	LeaseID            *string
	Provider           string
	Model              string
	Region             *string
	TokensIn           int64
	TokensOut          int64
	CacheReadTokens    int64
	CacheWriteTokens   int64
	UsageSource        string
	CostMicros         *int64
	CostCurrency       *string
	PriceTableVersion  *int32
	EnforcementMode    *string
	BudgetScopes       []byte
	Failover           bool
	RateLimited        bool
	Attempts           []byte // nullable jsonb, nil when absent
	Raw                []byte
	Aggregate          bool
	AggregateKey       *string
	AggregateRequests  int64
}

const insertUsage = `with ins as (
	insert into lens.usage_records (
		canonical_hash, usage_schema_version, event_time, request_id, trace_id,
		class, workspace_id, project_id, release_cluster, release_namespace,
		release_name, release_digest, lease_id, provider, model, region,
		tokens_in, tokens_out, cache_read_tokens, cache_write_tokens,
		usage_source, cost_micros, cost_currency, price_table_version,
		enforcement_mode, budget_scopes, failover, rate_limited, attempts, raw,
		aggregate, aggregate_key, aggregate_requests
	) values (
		$1, $2, $3, $4, $5, $6, $7::uuid, $8::uuid, $9, $10, $11, $12, $13::uuid,
		$14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26::jsonb,
		$27, $28, $29::jsonb, $30::jsonb, $31, $32, $33
	)
	on conflict (canonical_hash) do nothing
	returning 1
) select count(*) from ins`

// InsertUsageRecords persists a write-through batch in one transaction and
// returns how many rows were newly inserted. Records already present (the
// gateway's crash-window redelivery) conflict on canonical_hash and are a
// no-op — the caller still counts them as durably persisted. Cost-less
// records are priced from the effective price_book entry (§5.6) before
// insert.
func (s *Store) InsertUsageRecords(ctx context.Context, rows []UsageRow) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	inserted := 0
	for i := range rows {
		r := &rows[i]
		if err := resolveUsagePrice(ctx, tx, r); err != nil {
			return 0, err
		}
		var n int
		if err := tx.QueryRow(ctx, insertUsage,
			r.CanonicalHash, r.UsageSchemaVersion, r.EventTime, r.RequestID,
			r.TraceID, r.Class, r.WorkspaceID, r.ProjectID, r.ReleaseCluster,
			r.ReleaseNamespace, r.ReleaseName, r.ReleaseDigest, r.LeaseID,
			r.Provider, r.Model, r.Region, r.TokensIn, r.TokensOut,
			r.CacheReadTokens, r.CacheWriteTokens, r.UsageSource, r.CostMicros,
			r.CostCurrency, r.PriceTableVersion, r.EnforcementMode, r.BudgetScopes,
			r.Failover, r.RateLimited, r.Attempts, r.Raw,
			r.Aggregate, r.AggregateKey, r.AggregateRequests,
		).Scan(&n); err != nil {
			return 0, err
		}
		inserted += n
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return inserted, nil
}
