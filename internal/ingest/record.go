package ingest

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/redact"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// UsageSchemaVersion is the only accepted major in v0.x (design-lens §5.1);
// additive evolution within a major, breaking changes bump it.
const UsageSchemaVersion = 1

// requiredKeys is the frozen contract's required set — pinned against the
// vendored api/schemas/usage-v1.json in the fixture test.
var requiredKeys = []string{
	"usage_schema_version", "time", "request_id", "class", "workspace_id",
	"release", "provider", "model", "tokens_in", "tokens_out", "usage_source",
}

// classProviders is the schema's allOf matrix: the allowed provider set
// per traffic class (class-conditional provider).
var classProviders = map[string][]string{
	"model": {"anthropic", "openai", "azure-openai"},
	"mcp":   {"mcp"},
	"a2a":   {"a2a"},
}

var (
	uuidPattern   = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	ErrNotAnArray = errors.New("ingest body is not a JSON array")
)

// maxBatchRecords bounds per-batch amplification: the 4 MiB body cap still
// admits ~1.4M empty records, whose reject ack alone would OOM the pod. It
// must sit above the gateway emitter's max batch (metering.Options
// BatchSize, default 100, no config override) so an oversized batch can
// never poison-retry in their requeue-at-head loop.
const maxBatchRecords = 10_000

// ErrBatchTooLarge reports a batch over maxBatchRecords.
var ErrBatchTooLarge = errors.New("ingest batch exceeds record cap")

// Reject is one per-record rejection in the ack body.
type Reject struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

type releaseRef struct {
	Cluster   *string `json:"cluster"`
	Namespace *string `json:"namespace"`
	Name      *string `json:"name"`
	Digest    *string `json:"digest"`
}

type rawAttempt struct {
	Provider          *string `json:"provider"`
	Model             *string `json:"model"`
	Status            *string `json:"status"`
	TokensIn          *int64  `json:"tokens_in"`
	TokensOut         *int64  `json:"tokens_out"`
	ProviderRequestID *string `json:"provider_request_id"`
	LatencyMS         *int64  `json:"latency_ms"`
}

type cost struct {
	Currency          *string `json:"currency"`
	AmountMicros      *int64  `json:"amount_micros"`
	PriceTableVersion *int64  `json:"price_table_version"`
}

type enforcement struct {
	Mode         *string  `json:"mode"`
	BudgetScopes []string `json:"budget_scopes"`
	Failover     *bool    `json:"failover"`
	RateLimited  *bool    `json:"rate_limited"`
}

// rawRecord carries pointers for every field so missing-vs-zero is
// distinguishable; the shape mirrors the frozen contract exactly.
type rawRecord struct {
	UsageSchemaVersion *int64       `json:"usage_schema_version"`
	Time               *string      `json:"time"`
	RequestID          *string      `json:"request_id"`
	TraceID            *string      `json:"trace_id"`
	Class              *string      `json:"class"`
	WorkspaceID        *string      `json:"workspace_id"`
	ProjectID          *string      `json:"project_id"`
	Release            *releaseRef  `json:"release"`
	LeaseID            *string      `json:"lease_id"`
	Provider           *string      `json:"provider"`
	Model              *string      `json:"model"`
	Region             *string      `json:"region"`
	TokensIn           *int64       `json:"tokens_in"`
	TokensOut          *int64       `json:"tokens_out"`
	CacheReadTokens    *int64       `json:"cache_read_tokens"`
	CacheWriteTokens   *int64       `json:"cache_write_tokens"`
	UsageSource        *string      `json:"usage_source"`
	Attempts           []rawAttempt `json:"attempts"`
	Cost               *cost        `json:"cost"`
	Enforcement        *enforcement `json:"enforcement"`
}

// ParseBatch scrub-validates a bare-array usage-v1 body into write-through
// rows. Whole-body malformation is an error; per-record violations come
// back as rejects (ack semantics: never fail the batch — the
// producer's zero-loss outbox would poison-retry a 4xx).
func ParseBatch(body []byte) ([]store.UsageRow, []Reject, error) {
	var elements []json.RawMessage
	if err := json.Unmarshal(body, &elements); err != nil {
		return nil, nil, ErrNotAnArray
	}
	if len(elements) > maxBatchRecords {
		return nil, nil, fmt.Errorf("%w: %d records > %d cap", ErrBatchTooLarge, len(elements), maxBatchRecords)
	}
	rows := make([]store.UsageRow, 0, len(elements))
	var rejects []Reject
	for i, el := range elements {
		row, reason, err := parseElement(el)
		if err != nil {
			return nil, nil, err
		}
		if reason != "" {
			rejects = append(rejects, Reject{Index: i, Reason: reason})
			continue
		}
		rows = append(rows, *row)
	}
	return rows, rejects, nil
}

// parseElement scrub-canonicalizes and validates one record; a non-empty
// reason string means the record is rejected. The canonical form is the
// scrubbed record re-marshaled from a JSON map, so top-level key order is
// normalized (encoding/json sorts map keys) and the sha256 over it is
// stable across the producer's deterministic redeliveries.
func parseElement(el json.RawMessage) (*store.UsageRow, string, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(el, &m); err != nil {
		return nil, "malformed_record", nil
	}
	if scrubMap(m) {
		metrics.RedactionHits.WithLabelValues("usage_record").Inc()
	}
	canonical, err := json.Marshal(m)
	if err != nil {
		return nil, "malformed_record", nil
	}
	if redact.ContainsCredentialJSON(canonical) {
		metrics.RedactionLeakSuspected.Inc()
		metrics.UsageRejected.WithLabelValues("redaction_leak_suspected").Inc()
		return nil, "redaction_leak_suspected", nil
	}
	var rec rawRecord
	if err := json.Unmarshal(canonical, &rec); err != nil {
		return nil, "invalid_field_types", nil
	}
	if reason := validate(&rec); reason != "" {
		if v, ok := strings.CutPrefix(reason, "unsupported_schema_version:"); ok {
			metrics.SchemaRejected.WithLabelValues(v).Inc()
		} else {
			metrics.UsageRejected.WithLabelValues(reason).Inc()
		}
		return nil, reason, nil
	}
	row, err := toRow(&rec, canonical)
	if err != nil {
		return nil, "invalid_time", nil
	}
	return row, "", nil
}

// scrubMap applies the ruleset to the record's free-text fields in place —
// the gateway's emission-hook set (request_id, trace_id,
// attempts[].provider/model/provider_request_id) plus the remaining
// caller-influenced strings (model, region, cost.currency,
// attempts[].status, enforcement.budget_scopes): design §7.2 never trusts
// upstream. Unknown keys are untouched so additive fields survive in
// raw. scrubStr reports whether it scrubbed, so nested hits
// propagate.
func scrubMap(el map[string]json.RawMessage) bool {
	scrubStr := func(m map[string]json.RawMessage, key string) bool {
		v, ok := m[key]
		if !ok {
			return false
		}
		var s string
		if json.Unmarshal(v, &s) != nil {
			return false // non-string; the validator rejects it
		}
		if c, did := redact.String(s); did {
			b, _ := json.Marshal(c)
			m[key] = b
			return true
		}
		return false
	}
	hit := false
	for _, key := range []string{"request_id", "trace_id", "model", "region"} {
		if scrubStr(el, key) {
			hit = true
		}
	}
	if v, ok := el["cost"]; ok {
		var cm map[string]json.RawMessage
		if json.Unmarshal(v, &cm) == nil && scrubStr(cm, "currency") {
			b, _ := json.Marshal(cm)
			el["cost"] = b
			hit = true
		}
	}
	if v, ok := el["enforcement"]; ok {
		var em map[string]json.RawMessage
		if json.Unmarshal(v, &em) == nil {
			if bs, ok := em["budget_scopes"]; ok {
				var scopes []string
				if json.Unmarshal(bs, &scopes) == nil {
					shit := false
					for i, s := range scopes {
						if c, did := redact.String(s); did {
							scopes[i] = c
							shit = true
						}
					}
					if shit {
						b, _ := json.Marshal(scopes)
						em["budget_scopes"] = b
						eb, _ := json.Marshal(em)
						el["enforcement"] = eb
						hit = true
					}
				}
			}
		}
	}
	if v, ok := el["attempts"]; ok {
		var attempts []map[string]json.RawMessage
		if json.Unmarshal(v, &attempts) == nil {
			ahit := false
			for _, a := range attempts {
				for _, k := range []string{"provider", "model", "provider_request_id", "status"} {
					if scrubStr(a, k) {
						ahit = true
					}
				}
			}
			if ahit {
				b, _ := json.Marshal(attempts)
				el["attempts"] = b
				hit = true
			}
		}
	}
	return hit
}

// validate returns the first contract violation as a stable reject reason,
// or "" when the record conforms to usage-v1.
func validate(r *rawRecord) string {
	if r.UsageSchemaVersion == nil {
		return "missing_required:usage_schema_version"
	}
	if *r.UsageSchemaVersion != UsageSchemaVersion {
		return fmt.Sprintf("unsupported_schema_version:%d", *r.UsageSchemaVersion)
	}
	if r.Time == nil {
		return "missing_required:time"
	}
	if _, err := time.Parse(time.RFC3339, *r.Time); err != nil {
		return "invalid_time"
	}
	if r.RequestID == nil {
		return "missing_required:request_id"
	}
	if r.Class == nil {
		return "missing_required:class"
	}
	allowed, ok := classProviders[*r.Class]
	if !ok {
		return "invalid_class"
	}
	if r.WorkspaceID == nil || !uuidPattern.MatchString(*r.WorkspaceID) {
		return "invalid_workspace_id"
	}
	if r.ProjectID != nil && *r.ProjectID != "" && !uuidPattern.MatchString(*r.ProjectID) {
		return "invalid_project_id"
	}
	if r.LeaseID != nil && *r.LeaseID != "" && !uuidPattern.MatchString(*r.LeaseID) {
		return "invalid_lease_id"
	}
	if r.Release == nil {
		return "missing_required:release"
	}
	rel := r.Release
	if rel.Cluster == nil || rel.Namespace == nil || rel.Name == nil || rel.Digest == nil {
		return "invalid_release"
	}
	if !digestPattern.MatchString(*rel.Digest) {
		return "invalid_release_digest"
	}
	if r.Provider == nil {
		return "missing_required:provider"
	}
	if !contains(allowed, *r.Provider) {
		return "provider_class_mismatch"
	}
	if r.Model == nil {
		return "missing_required:model"
	}
	if r.TokensIn == nil {
		return "missing_required:tokens_in"
	}
	if *r.TokensIn < 0 {
		return "invalid_tokens"
	}
	if r.TokensOut == nil {
		return "missing_required:tokens_out"
	}
	if *r.TokensOut < 0 {
		return "invalid_tokens"
	}
	if (r.CacheReadTokens != nil && *r.CacheReadTokens < 0) ||
		(r.CacheWriteTokens != nil && *r.CacheWriteTokens < 0) {
		return "invalid_cache_tokens"
	}
	if r.UsageSource == nil {
		return "missing_required:usage_source"
	}
	if *r.UsageSource != "provider-reported" && *r.UsageSource != "estimated" {
		return "invalid_usage_source"
	}
	for _, a := range r.Attempts {
		if a.Provider == nil || a.Model == nil || a.Status == nil ||
			a.TokensIn == nil || a.TokensOut == nil {
			return "invalid_attempts"
		}
		if *a.TokensIn < 0 || *a.TokensOut < 0 ||
			(a.LatencyMS != nil && *a.LatencyMS < 0) {
			return "invalid_attempts"
		}
	}
	if r.Cost != nil {
		c := r.Cost
		if c.Currency == nil || c.AmountMicros == nil || c.PriceTableVersion == nil {
			return "invalid_cost"
		}
		if *c.AmountMicros < 0 || *c.PriceTableVersion < 1 {
			return "invalid_cost"
		}
	}
	if r.Enforcement != nil {
		e := r.Enforcement
		if e.Mode == nil || (*e.Mode != "gateway" && *e.Mode != "direct") {
			return "invalid_enforcement"
		}
	}
	return ""
}

func contains(set []string, s string) bool {
	for _, v := range set {
		if v == s {
			return true
		}
	}
	return false
}

func toRow(r *rawRecord, canonical []byte) (*store.UsageRow, error) {
	eventTime, err := time.Parse(time.RFC3339, *r.Time)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(canonical)
	row := &store.UsageRow{
		CanonicalHash:      hash[:],
		UsageSchemaVersion: int(*r.UsageSchemaVersion),
		EventTime:          eventTime,
		RequestID:          *r.RequestID,
		Class:              *r.Class,
		WorkspaceID:        *r.WorkspaceID,
		ReleaseCluster:     *r.Release.Cluster,
		ReleaseNamespace:   *r.Release.Namespace,
		ReleaseName:        *r.Release.Name,
		ReleaseDigest:      *r.Release.Digest,
		Provider:           *r.Provider,
		Model:              *r.Model,
		TokensIn:           *r.TokensIn,
		TokensOut:          *r.TokensOut,
		UsageSource:        *r.UsageSource,
		BudgetScopes:       []byte("[]"),
		Raw:                canonical,
	}
	row.TraceID = deref(r.TraceID)
	row.ProjectID = uuidPtr(r.ProjectID)
	row.LeaseID = uuidPtr(r.LeaseID)
	row.Region = r.Region
	row.CacheReadTokens = derefI64(r.CacheReadTokens)
	row.CacheWriteTokens = derefI64(r.CacheWriteTokens)
	if r.Cost != nil {
		row.CostMicros = r.Cost.AmountMicros
		row.CostCurrency = r.Cost.Currency
		if r.Cost.PriceTableVersion != nil {
			v := int32(*r.Cost.PriceTableVersion)
			row.PriceTableVersion = &v
		}
	}
	if r.Enforcement != nil {
		row.EnforcementMode = r.Enforcement.Mode
		row.Failover = r.Enforcement.Failover != nil && *r.Enforcement.Failover
		row.RateLimited = r.Enforcement.RateLimited != nil && *r.Enforcement.RateLimited
		if len(r.Enforcement.BudgetScopes) > 0 {
			b, _ := json.Marshal(r.Enforcement.BudgetScopes)
			row.BudgetScopes = b
		}
	}
	if r.Attempts != nil {
		b, _ := json.Marshal(r.Attempts)
		row.Attempts = b
	}
	return row, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func derefI64(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

// uuidPtr passes "" and nil through as NULL; anything else must already
// have passed the uuid check.
func uuidPtr(s *string) *string {
	if s == nil || *s == "" {
		return nil
	}
	return s
}
