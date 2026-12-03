// Package events is the deploy-events stub boundary:
// lens is a CONSUMER of Core's io.weftplane.* CloudEvents stream
// (design-lens §3.3), but no Core stream exists yet (verified:
// the core controlstream is Fleet agent↔hub only). The stub fixes the
// seam — a Consumer interface plus the store INSERT path — and defaults
// OFF, so the transport wiring does not touch the table contract.
// Lens is never a store of record for events: rows land in
// lens.deploy_events as operational telemetry (§7.6).
package events

import (
	"context"

	"github.com/weftplane/weftplane-lens/internal/store"
)

// Consumer handles one deploy event batch element; at-least-once with a
// Lens-held cursor when the real transport lands, so HandleDeployEvent
// must be idempotent (InsertDeployEvent's event_id conflict no-op is
// that guarantee).
type Consumer interface {
	HandleDeployEvent(ctx context.Context, ev store.DeployEventRow) error
}

// Disabled is the default consumer: OFF. It persists nothing and
// succeeds always, keeping the wiring live without the transport.
type Disabled struct{}

func (Disabled) HandleDeployEvent(context.Context, store.DeployEventRow) error { return nil }
