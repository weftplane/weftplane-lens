// Package otlp is the native OTLP receiver (design-lens §7.1):
// 4317 gRPC + 4318 HTTP trace export, per-cluster bearer tokens
// with server-side workspace/cluster binding. Token-binding stamping is
// OTLP-only — the usage-v1 path carries release.cluster verbatim.
package otlp

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/weftplane/weftplane-lens/internal/ingest"
)

// Binding is one per-cluster ingest credential: the bearer token maps to
// the cluster whose telemetry it authenticates and the workspace that
// cluster's telemetry is attributed to — both bound server-side, so
// client identity claims are never trusted (§7.1).
type Binding struct {
	Token       string `json:"token"`
	Cluster     string `json:"cluster"`
	WorkspaceID string `json:"workspace_id"`
}

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// ErrNoBindings is the fail-closed signal: with no binding configured the
// OTLP surface denies everything.
var ErrNoBindings = errors.New("otlp: no ingest bindings configured")

// ParseBindings decodes the LENS_OTLP_BINDINGS payload (JSON array).
// Its errors carry only positions/field names — encoding/json never
// echoes input values — so the token material cannot reach the startup
// log via the returned error.
func ParseBindings(s string) ([]Binding, error) {
	if s == "" {
		return nil, ErrNoBindings
	}
	var bs []Binding
	if err := json.Unmarshal([]byte(s), &bs); err != nil {
		return nil, fmt.Errorf("otlp: bindings are a JSON array of {token,cluster,workspace_id}: %w", err)
	}
	if len(bs) == 0 {
		return nil, ErrNoBindings
	}
	for i := range bs {
		b := &bs[i]
		if b.Token == "" || b.Cluster == "" || !uuidPattern.MatchString(b.WorkspaceID) {
			return nil, fmt.Errorf("otlp: binding %d needs a token, a cluster, and a uuid workspace_id", i)
		}
		b.WorkspaceID = strings.ToLower(b.WorkspaceID)
	}
	return bs, nil
}

// Lookup resolves a bearer token to its binding with a constant-time
// digest compare over every entry (small sets; mirrors ingest.authorized).
func Lookup(bs []Binding, token string) *Binding {
	for i := range bs {
		if ingest.ConstTimeEqual(token, bs[i].Token) {
			return &bs[i]
		}
	}
	return nil
}
