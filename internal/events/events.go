// Package events consumes io.weftplane.* CloudEvents pushed by Core
// (design-lens §3.3): major-version gate, payload validation, redaction,
// leak-suspected drop, and idempotent persistence into lens.deploy_events.
// The transport lives on the internal ConnectRPC surface (lens-api 9443);
// this package is the at-least-once consumer core.
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/weftplane/weftplane-lens/internal/metrics"
	"github.com/weftplane/weftplane-lens/internal/redact"
	"github.com/weftplane/weftplane-lens/internal/store"
)

// AcceptedMajor is the only wefteventversion major Lens parses and stores.
const AcceptedMajor = 1

var (
	uuidPattern   = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	typePattern   = regexp.MustCompile(`^io\.weftplane\.[a-z0-9_.\-]{1,120}$`)
)

// Envelope is one CloudEvent as delivered over the internal stream.
type Envelope struct {
	ID               string          `json:"id"`
	Type             string          `json:"type"`
	Source           string          `json:"source"`
	Time             time.Time       `json:"time"`
	Dataschema       string          `json:"dataschema"`
	Wefteventversion int32           `json:"wefteventversion"`
	WorkspaceID      string          `json:"workspace_id"`
	ProjectID        *string         `json:"project_id,omitempty"`
	ReleaseNamespace string          `json:"release_namespace,omitempty"`
	ReleaseName      string          `json:"release_name,omitempty"`
	ReleaseDigest    string          `json:"release_digest,omitempty"`
	Cluster          string          `json:"cluster,omitempty"`
	Data             json.RawMessage `json:"data"`
}

// Result reports per-envelope disposition. Skipped means an unsupported
// major (cursor must not advance past it); Rejected means an accepted
// major with invalid payload (drop + metric, never fail the stream).
type Result struct {
	Accepted  bool
	Duplicate bool
	Skipped   bool
	Rejected  bool
	Reason    string
}

// Inserter is the store write boundary.
type Inserter interface {
	InsertDeployEvent(ctx context.Context, row store.DeployEventRow) (int, error)
}

// Processor validates, redacts, and stores envelopes.
type Processor struct {
	store Inserter
}

func NewProcessor(st Inserter) *Processor { return &Processor{store: st} }

func invalid(reason string) (Result, error) {
	metrics.EventInvalid.WithLabelValues(reason).Inc()
	return Result{Rejected: true, Reason: reason}, nil
}

// Consume processes one envelope. Store failures are returned as errors so
// the transport fails and Core replays from the cursor; validation and
// schema-major failures are per-envelope results.
func (p *Processor) Consume(ctx context.Context, env Envelope) (Result, error) {
	if env.Wefteventversion != AcceptedMajor {
		metrics.EventSchemaSkipped.WithLabelValues(env.Type, strconv.Itoa(int(env.Wefteventversion))).Inc()
		return Result{Skipped: true, Reason: "unsupported_major"}, nil
	}
	if !uuidPattern.MatchString(env.ID) {
		return invalid("invalid_id")
	}
	if !typePattern.MatchString(env.Type) {
		return invalid("invalid_type")
	}
	if env.Time.IsZero() {
		return invalid("invalid_time")
	}
	if !uuidPattern.MatchString(env.WorkspaceID) {
		return invalid("invalid_workspace_id")
	}
	var projectID *string
	if env.ProjectID != nil && *env.ProjectID != "" {
		if !uuidPattern.MatchString(*env.ProjectID) {
			return invalid("invalid_project_id")
		}
		v := strings.ToLower(*env.ProjectID)
		projectID = &v
	}
	if env.ReleaseDigest != "" && !digestPattern.MatchString(env.ReleaseDigest) {
		return invalid("invalid_release_digest")
	}
	data := env.Data
	if len(data) == 0 {
		data = json.RawMessage(`{}`)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return invalid("invalid_data")
	}
	if redacted, did := redact.ApplyJSON(data); did {
		metrics.RedactionHits.WithLabelValues("event_data").Inc()
		data = redacted
	}
	if redact.ContainsCredentialJSON(data) {
		metrics.RedactionLeakSuspected.Inc()
		return invalid("redaction_leak_suspected")
	}

	scrubField := func(field, v string) string {
		out, did := redact.String(v)
		if did {
			metrics.RedactionHits.WithLabelValues(field).Inc()
		}
		return out
	}
	row := store.DeployEventRow{
		EventID:          strings.ToLower(env.ID),
		EventTime:        env.Time.UTC(),
		Type:             env.Type,
		Wefteventversion: env.Wefteventversion,
		WorkspaceID:      strings.ToLower(env.WorkspaceID),
		ProjectID:        projectID,
		ReleaseNamespace: scrubField("event_release_namespace", env.ReleaseNamespace),
		ReleaseName:      scrubField("event_release_name", env.ReleaseName),
		ReleaseDigest:    env.ReleaseDigest,
		Cluster:          scrubField("event_cluster", env.Cluster),
		Data:             data,
	}
	n, err := p.store.InsertDeployEvent(ctx, row)
	if err != nil {
		return Result{}, fmt.Errorf("events: insert %s: %w", row.EventID, err)
	}
	if n == 0 {
		metrics.EventDuplicates.Inc()
		return Result{Duplicate: true}, nil
	}
	metrics.EventAccepted.Inc()
	return Result{Accepted: true}, nil
}
