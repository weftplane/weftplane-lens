package store

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/weftplane/weftplane-lens/internal/metrics"
)

// RetentionConfig tunes the store TTL tiers (§4.3). A zero or negative
// value disables that table's retention pass.
type RetentionConfig struct {
	SpansDays         int
	UsageMonths       int
	DeployEventsDays  int
	PurgeLedgerMonths int
}

func DefaultRetentionConfig() RetentionConfig {
	return RetentionConfig{
		SpansDays:         30,
		UsageMonths:       13,
		DeployEventsDays:  90,
		PurgeLedgerMonths: 25,
	}
}

// RetentionConfigFromEnv parses optional LENS_RETENTION_* overrides.
func RetentionConfigFromEnv(getenv func(string) string) (RetentionConfig, error) {
	cfg := DefaultRetentionConfig()
	parse := func(name string, dst *int) error {
		raw := strings.TrimSpace(getenv(name))
		if raw == "" {
			return nil
		}
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			return fmt.Errorf("%s: must be a non-negative integer", name)
		}
		*dst = v
		return nil
	}
	if err := parse("LENS_RETENTION_SPANS_DAYS", &cfg.SpansDays); err != nil {
		return RetentionConfig{}, err
	}
	if err := parse("LENS_RETENTION_USAGE_MONTHS", &cfg.UsageMonths); err != nil {
		return RetentionConfig{}, err
	}
	if err := parse("LENS_RETENTION_DEPLOY_EVENTS_DAYS", &cfg.DeployEventsDays); err != nil {
		return RetentionConfig{}, err
	}
	if err := parse("LENS_RETENTION_PURGE_LEDGER_MONTHS", &cfg.PurgeLedgerMonths); err != nil {
		return RetentionConfig{}, err
	}
	return cfg, nil
}

// RunRetention deletes expired rows table by table in bounded batches.
// span_bodies use the row-level retention_days tier written at ingest.
func (s *Store) RunRetention(ctx context.Context, now time.Time, cfg RetentionConfig) (map[string]int64, error) {
	result := map[string]int64{}
	run := func(table, predicate string, args []any) error {
		if table != "span_bodies" && len(args) == 0 {
			return nil
		}
		n, err := deleteExpired(ctx, s, table, predicate, args)
		if err != nil {
			return fmt.Errorf("retention %s: %w", table, err)
		}
		result[table] = n
		if n > 0 {
			metrics.RetentionDeleted.WithLabelValues(table).Add(float64(n))
		}
		return nil
	}

	if cfg.SpansDays > 0 {
		if err := run("spans", "ts < $1::timestamptz", []any{now.AddDate(0, 0, -cfg.SpansDays)}); err != nil {
			return result, err
		}
	}
	if cfg.UsageMonths > 0 {
		if err := run("usage_records", "event_time < $1::timestamptz", []any{now.AddDate(0, -cfg.UsageMonths, 0)}); err != nil {
			return result, err
		}
	}
	if cfg.DeployEventsDays > 0 {
		if err := run("deploy_events", "event_time < $1::timestamptz", []any{now.AddDate(0, 0, -cfg.DeployEventsDays)}); err != nil {
			return result, err
		}
	}
	// span_bodies always carry their own tier; config cannot disable the
	// per-row TTL because expired bodies must not outlive their tier.
	{
		n, err := deleteExpired(ctx, s, "span_bodies",
			"ts + make_interval(days => retention_days) < $1::timestamptz", []any{now})
		if err != nil {
			return result, fmt.Errorf("retention span_bodies: %w", err)
		}
		result["span_bodies"] = n
		if n > 0 {
			metrics.RetentionDeleted.WithLabelValues("span_bodies").Add(float64(n))
		}
	}
	if cfg.PurgeLedgerMonths > 0 {
		if err := run("purge_ledger", "requested_at < $1::timestamptz", []any{now.AddDate(0, -cfg.PurgeLedgerMonths, 0)}); err != nil {
			return result, err
		}
	}
	return result, nil
}

func deleteExpired(ctx context.Context, s *Store, table, predicate string, args []any) (int64, error) {
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		q := `delete from lens.` + table + `
			where ctid in (select ctid from lens.` + table + ` where ` + predicate + ` limit 5000)`
		tag, err := s.Pool.Exec(ctx, q, args...)
		if err != nil {
			return total, err
		}
		n := tag.RowsAffected()
		total += n
		if n == 0 {
			return total, nil
		}
	}
}
