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
		Help: "Usage-v1 records durably persisted (dedup no-ops included).",
	})
	UsageDuplicates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "lens_ingest_usage_duplicates_total",
		Help: "Usage-v1 records deduplicated on canonical hash.",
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
		Help: "Redaction ruleset hits, by field.",
	}, []string{"field"})
)
