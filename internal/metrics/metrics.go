// Package metrics owns the process-wide counter registry (design-lens
// §9.3). Series are pre-declared; label values must come from fixed sets.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	UsageAccepted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_usage_accepted_total",
		Help: "Usage records durably persisted (dedup no-ops included), including aggregate metering rows.",
	})
	UsageDuplicates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_usage_duplicates_total",
		Help: "Usage records deduplicated on canonical hash.",
	})
	UsageRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_ingest_reject_total",
		Help: "Usage-v1 records rejected at ingest, by reason.",
	}, []string{"reason"})
	SpansAccepted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_spans_accepted_total",
		Help: "Spans durably persisted (dedup no-ops included).",
	})
	SpansDuplicates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_spans_duplicates_total",
		Help: "Spans deduplicated on (trace_id, span_id).",
	})
	SpansRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_ingest_spans_rejected_total",
		Help: "Spans dropped at ingest, by reason (§5.1 validation).",
	}, []string{"reason"})
	UnboundTokens = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_ingest_unbound_token_total",
		Help: "Exports refused for a bearer absent from the binding map, by transport.",
	}, []string{"transport"})
	SpansResourceTruncated = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_spans_resource_truncated_total",
		Help: "Rows whose resource attributes exceeded the per-row cap and were truncated.",
	})
	SchemaRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_ingest_schema_rejected_total",
		Help: "Records skipped for an unsupported schema major, by version.",
	}, []string{"version"})
	RedactionHits = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_redaction_hits_total",
		Help: "Redaction pass hits, by field.",
	}, []string{"field"})
	RedactionRuleHits = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_redaction_ruleset_hits_total",
		Help: "Redaction ruleset detector hits, by rule id.",
	}, []string{"rule"})
	RedactionRulesetInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "lens_redaction_ruleset_info",
		Help: "Active redaction ruleset version (value is always 1; version is the label).",
	}, []string{"version"})
	RedactionLeakSuspected = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_redaction_leak_suspected_total",
		Help: "Records dropped because material matched a ruleset detector after the redaction pass.",
	})
	RedactionCanaryHits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_redaction_canary_hits_total",
		Help: "Planted canaries that survived the redaction ruleset.",
	})
	RedactionCanaryRuns = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_redaction_canary_runs_total",
		Help: "Completed redaction canary monitor runs.",
	})
	QuotaRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_ingest_quota_rejected_total",
		Help: "Ingest batches rejected by the quota gate, by dimension.",
	}, []string{"scope"})
	SpanBodiesStored = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_span_bodies_total",
		Help: "Opt-in span bodies redacted and persisted.",
	})
	EventAccepted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_event_accepted_total",
		Help: "Deploy-event envelopes durably persisted (dedup no-ops included).",
	})
	EventDuplicates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_event_duplicates_total",
		Help: "Deploy-event envelopes deduplicated on event id.",
	})
	EventSchemaSkipped = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_event_schema_skipped_total",
		Help: "Deploy-event envelopes deferred for an unsupported major, by type and version.",
	}, []string{"type", "version"})
	EventInvalid = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_event_invalid_total",
		Help: "Deploy-event envelopes dropped as invalid, by reason.",
	}, []string{"reason"})
	SettingsStale = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_settings_stale_total",
		Help: "Workspace telemetry-settings lookups that fell back to fail-closed defaults because the snapshot was stale.",
	})
	RetentionDeleted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_retention_deleted_rows_total",
		Help: "Rows deleted by the retention job, by table.",
	}, []string{"table"})
	PurgeRuns = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lens_purge_runs_total",
		Help: "Purge executions, by outcome (completed, failed, or pending when interrupted).",
	}, []string{"status"})
)
