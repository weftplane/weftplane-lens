package query

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/settings"
)

// PutWorkspaceTelemetrySettings accepts Core's internal push of the
// workspace telemetry policy (§4.3). Entries are valid for 60 seconds;
// ingest fails closed (bodies off, 7-day tier) once stale.
func (s *Service) PutWorkspaceTelemetrySettings(ctx context.Context, req *connect.Request[lensv1.PutWorkspaceTelemetrySettingsRequest]) (*connect.Response[lensv1.PutWorkspaceTelemetrySettingsResponse], error) {
	p := principal(ctx)
	if p == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New(errUnauthorized))
	}
	if p.Class != ClassInternal {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New(errInternalSettng))
	}
	r := req.Msg
	ws := r.GetWorkspace()
	if !uuidShape(ws) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errWorkspaceUUID))
	}
	if _, err := p.Authorize(ws, nil); err != nil {
		return nil, scopeDenied()
	}
	days := int(r.GetRetentionDays())
	if !settings.ValidTier(days) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errSettingsTier))
	}
	if s.settings == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New(errSettingsDown))
	}
	normalized := settings.NormalizeRetention(days)
	s.settings.Put(ws, settings.Settings{
		StoreBodies:   r.GetStoreBodies(),
		RetentionDays: normalized,
	}, time.Time{})
	return connect.NewResponse(&lensv1.PutWorkspaceTelemetrySettingsResponse{
		StoreBodies:   r.GetStoreBodies(),
		RetentionDays: int32(normalized),
	}), nil
}
