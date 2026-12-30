package query

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/store"
)

const (
	maxPurgeTraceIDs = 1000
	purgeTimeout     = 10 * time.Minute
)

var (
	purgeDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	traceIDPattern     = regexp.MustCompile(`^[0-9a-fA-F]{32}$`)
)

// mintUUIDv7 mints an RFC 9562 UUIDv7 for purge identifiers. The
// timestamp prefix keeps ledger ids sortable while the random tail keeps
// concurrent requests distinct.
func mintUUIDv7(now time.Time) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ms := now.UnixMilli()
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	b[6] = (b[6] & 0x0f) | 0x70
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}

func scopeToProto(s *store.PurgeScope) *lensv1.PurgeScope {
	if s == nil {
		return &lensv1.PurgeScope{}
	}
	out := &lensv1.PurgeScope{
		ProjectId:     s.ProjectID,
		ReleaseDigest: s.ReleaseDigest,
		TraceIds:      s.TraceIDs,
	}
	if s.Start != nil {
		out.Start = timestamppb.New(*s.Start)
	}
	if s.End != nil {
		out.End = timestamppb.New(*s.End)
	}
	return out
}

func purgeLedgerToProto(r *store.PurgeLedgerRow) (*lensv1.PurgeStatus, error) {
	out := &lensv1.PurgeStatus{
		PurgeId:     r.PurgeID,
		WorkspaceId: r.WorkspaceID,
		Status:      r.Status,
		Attempts:    int32(r.Attempts),
		LastError:   r.LastError,
		RequestedBy: r.RequestedBy,
		RequestedAt: timestamppb.New(r.RequestedAt),
	}
	if r.CompletedAt != nil {
		out.CompletedAt = timestamppb.New(*r.CompletedAt)
	}
	var scope store.PurgeScope
	if len(r.Scope) > 0 {
		if err := json.Unmarshal(r.Scope, &scope); err != nil {
			return nil, err
		}
	}
	out.Scope = scopeToProto(&scope)
	if len(r.RowsDeleted) > 0 {
		rows := map[string]int64{}
		if err := json.Unmarshal(r.RowsDeleted, &rows); err != nil {
			return nil, err
		}
		out.RowsDeleted = rows
	}
	return out, nil
}

// RequestPurge enqueues a GDPR-style batched delete and returns the pending
// ledger row; execution runs asynchronously and is polled via
// GetPurgeStatus. Callers need explicit admin capability (platform or
// telemetry.admin) plus workspace containment. Project-scoped principals
// must name a project so a purge can never widen beyond their asserted scope.
func (s *Service) RequestPurge(ctx context.Context, req *connect.Request[lensv1.RequestPurgeRequest]) (*connect.Response[lensv1.RequestPurgeResponse], error) {
	p := principal(ctx)
	if p == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New(errUnauthorized))
	}
	if !p.Platform && !p.TelemetryAdmin {
		return nil, scopeDenied()
	}
	r := req.Msg
	ws := r.GetWorkspace()
	if !uuidShape(ws) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errWorkspaceUUID))
	}
	scopeMsg := r.GetScope()
	if scopeMsg == nil {
		scopeMsg = &lensv1.PurgeScope{}
	}
	projectID := ptrOrNil(scopeMsg.ProjectId)
	if projectID != nil && !uuidShape(*projectID) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errProjectUUID))
	}
	if len(p.Projects) > 0 && !p.Platform && projectID == nil {
		return nil, scopeDenied()
	}
	if _, err := p.Authorize(ws, projectID); err != nil {
		return nil, scopeDenied()
	}
	if scopeMsg.GetReleaseDigest() != "" && !purgeDigestPattern.MatchString(scopeMsg.GetReleaseDigest()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errPurgeDigest))
	}
	if len(scopeMsg.GetTraceIds()) > maxPurgeTraceIDs {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errPurgeTrace))
	}
	traceIDs := make([]string, 0, len(scopeMsg.GetTraceIds()))
	for _, id := range scopeMsg.GetTraceIds() {
		if !traceIDPattern.MatchString(id) {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errPurgeTrace))
		}
		traceIDs = append(traceIDs, strings.ToLower(id))
	}
	var start, end *time.Time
	if scopeMsg.GetStart() != nil {
		t := scopeMsg.GetStart().AsTime().UTC()
		start = &t
	}
	if scopeMsg.GetEnd() != nil {
		t := scopeMsg.GetEnd().AsTime().UTC()
		end = &t
	}
	if start != nil && end != nil && !end.After(*start) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errPurgeWindow))
	}
	scope := store.PurgeScope{
		ProjectID:     projectID,
		ReleaseDigest: scopeMsg.GetReleaseDigest(),
		TraceIDs:      traceIDs,
		Start:         start,
		End:           end,
	}
	scopeJSON, err := json.Marshal(scope)
	if err != nil {
		return nil, storeError(err)
	}
	now := timeNow().UTC()
	purgeID := mintUUIDv7(now)
	var requestedBy *string
	if p.ID != "" {
		requestedBy = &p.ID
	}
	row := store.PurgeLedgerRow{
		PurgeID:     purgeID,
		WorkspaceID: ws,
		RequestedBy: requestedBy,
		RequestedAt: now,
		Scope:       scopeJSON,
		Status:      "pending",
		RowsDeleted: []byte("{}"),
	}
	if err := s.store.CreatePurge(ctx, row); err != nil {
		return nil, storeError(err)
	}
	s.startPurge(purgeID)
	return connect.NewResponse(&lensv1.RequestPurgeResponse{Purge: &lensv1.PurgeStatus{
		PurgeId:     purgeID,
		WorkspaceId: ws,
		Status:      "pending",
		Scope:       scopeToProto(&scope),
		RowsDeleted: map[string]int64{},
		RequestedAt: timestamppb.New(now),
		RequestedBy: requestedBy,
	}}), nil
}

// GetPurgeStatus returns the workspace-scoped purge ledger row.
func (s *Service) GetPurgeStatus(ctx context.Context, req *connect.Request[lensv1.GetPurgeStatusRequest]) (*connect.Response[lensv1.GetPurgeStatusResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.GetPurgeStatusResponse]
	if cerr := s.guarded(ctx, r.GetWorkspace(), nil, func(ctx context.Context, _ []string) *connect.Error {
		if !uuidShape(r.GetPurgeId()) {
			return connect.NewError(connect.CodeInvalidArgument, errors.New(errPurgeUUID))
		}
		row, err := s.store.GetPurge(ctx, r.GetWorkspace(), r.GetPurgeId())
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return connect.NewError(connect.CodeNotFound, errors.New(errPurgeNotFound))
			}
			return storeError(err)
		}
		p := principal(ctx)
		if p != nil && len(p.Projects) > 0 && !p.Platform {
			var rowScope store.PurgeScope
			if len(row.Scope) > 0 {
				if err := json.Unmarshal(row.Scope, &rowScope); err != nil {
					return storeError(err)
				}
			}
			if rowScope.ProjectID == nil || !p.Projects[*rowScope.ProjectID] {
				return scopeDenied()
			}
		}
		status, err := purgeLedgerToProto(row)
		if err != nil {
			return storeError(err)
		}
		resp = connect.NewResponse(&lensv1.GetPurgeStatusResponse{Purge: status})
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}
