package query

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/weftplane/weftplane-lens/internal/events"
	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/store"
)

const deployEventCursorName = "deploy_events"

// QueryDeployEvents reads the release telemetry timeline written by the
// deploy-event consumer (§3.3), keyset-paginated on (event_time, id).
func (s *Service) QueryDeployEvents(ctx context.Context, req *connect.Request[lensv1.QueryDeployEventsRequest]) (*connect.Response[lensv1.QueryDeployEventsResponse], error) {
	r := req.Msg
	var resp *connect.Response[lensv1.QueryDeployEventsResponse]
	projectID := ptrOrNil(r.ProjectId)
	if cerr := s.guarded(ctx, r.GetWorkspace(), projectID, func(ctx context.Context, projects []string) *connect.Error {
		start, end := timeRange(r.GetTimeRange())
		bind := cursorBinding(
			r.GetWorkspace(),
			strings.Join(sortedCopy(projects), ","),
			deref(projectID),
			timeBound(start),
			timeBound(end),
			r.GetReleaseNamespace(),
			r.GetReleaseName(),
		)
		q := store.DeployEventQuery{
			Workspace:        r.GetWorkspace(),
			ReleaseNamespace: r.GetReleaseNamespace(),
			ReleaseName:      r.GetReleaseName(),
			Start:            start,
			End:              end,
			ProjectID:        projectID,
			Projects:         projects,
			Limit:            clampPageSize(r.GetPageSize()) + 1,
		}
		if r.GetPageToken() != "" {
			ks, err := s.codec.Decode("deploy-events", r.GetPageToken(), bind, timeNow())
			if err != nil {
				return connect.NewError(connect.CodeInvalidArgument, err)
			}
			q.After = &ks
		}
		rows, err := s.store.QueryDeployEvents(ctx, q)
		if err != nil {
			return storeError(err)
		}
		out := &lensv1.QueryDeployEventsResponse{}
		n := clampPageSize(r.GetPageSize())
		if len(rows) > n {
			last := rows[n-1]
			rows = rows[:n]
			out.NextPageToken = s.codec.Encode("deploy-events", bind, last.EventTime, last.ID, "")
		}
		out.Events = make([]*lensv1.DeployEvent, 0, len(rows))
		for i := range rows {
			row := &rows[i]
			data, err := jsonToStruct(row.Data)
			if err != nil {
				return storeError(err)
			}
			out.Events = append(out.Events, &lensv1.DeployEvent{
				EventId:          row.EventID,
				EventTime:        timestamppb.New(row.EventTime),
				Type:             row.Type,
				Wefteventversion: row.Wefteventversion,
				WorkspaceId:      row.WorkspaceID,
				ProjectId:        row.ProjectID,
				ReleaseNamespace: row.ReleaseNamespace,
				ReleaseName:      row.ReleaseName,
				ReleaseDigest:    row.ReleaseDigest,
				Cluster:          row.Cluster,
				Data:             data,
			})
		}
		resp = connect.NewResponse(out)
		return nil
	}); cerr != nil {
		return nil, cerr
	}
	return resp, nil
}

func envelopeFromProto(msg *lensv1.DeployEventEnvelope) (events.Envelope, error) {
	env := events.Envelope{
		ID:               msg.GetId(),
		Type:             msg.GetType(),
		Source:           msg.GetSource(),
		Dataschema:       msg.GetDataschema(),
		Wefteventversion: msg.GetWefteventversion(),
		WorkspaceID:      msg.GetWorkspaceId(),
		ProjectID:        ptrOrNil(msg.ProjectId),
		ReleaseNamespace: msg.GetReleaseNamespace(),
		ReleaseName:      msg.GetReleaseName(),
		ReleaseDigest:    msg.GetReleaseDigest(),
		Cluster:          msg.GetCluster(),
	}
	if msg.GetTime() != nil {
		env.Time = msg.GetTime().AsTime().UTC()
	}
	if msg.GetData() != nil {
		raw, err := json.Marshal(msg.GetData().AsMap())
		if err != nil {
			return env, err
		}
		env.Data = raw
	}
	return env, nil
}

// IngestDeployEvents consumes Core's at-least-once CloudEvent stream. A
// store failure fails the RPC so Core replays from the cursor; a skipped
// unsupported major freezes the cursor at the last accepted/duplicate/
// rejected event and later envelopes in the stream are drained without
// advancing it.
func (s *Service) IngestDeployEvents(ctx context.Context, stream *connect.ClientStream[lensv1.DeployEventEnvelope]) (*connect.Response[lensv1.IngestDeployEventsResponse], error) {
	p := principal(ctx)
	if p == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New(errUnauthorized))
	}
	if p.Class != ClassInternal {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New(errInternalEvents))
	}
	var accepted, duplicates, skipped, rejected int64
	var lastCursor string
	frozen := false
	for stream.Receive() {
		msg := stream.Msg()
		authorized := false
		if uuidShape(msg.GetWorkspaceId()) {
			var pid *string
			if msg.ProjectId != nil && uuidShape(*msg.ProjectId) {
				pid = msg.ProjectId
			}
			if _, err := p.Authorize(msg.GetWorkspaceId(), pid); err != nil {
				return nil, scopeDenied()
			}
			authorized = true
		} else if p.Platform {
			authorized = true
		} else {
			return nil, scopeDenied()
		}
		if frozen {
			continue
		}
		env, err := envelopeFromProto(msg)
		if err != nil {
			rejected++
			if authorized && msg.GetId() != "" {
				lastCursor = strings.ToLower(msg.GetId())
			}
			continue
		}
		res, err := s.events.Consume(ctx, env)
		if err != nil {
			return nil, storeError(err)
		}
		switch {
		case res.Skipped:
			skipped++
			frozen = true
		case res.Accepted:
			accepted++
			if authorized {
				lastCursor = strings.ToLower(env.ID)
			}
		case res.Duplicate:
			duplicates++
			if authorized {
				lastCursor = strings.ToLower(env.ID)
			}
		case res.Rejected:
			rejected++
			if authorized && env.ID != "" {
				lastCursor = strings.ToLower(env.ID)
			}
		}
	}
	streamErr := stream.Err()
	cursor, err := s.store.GetEventCursor(ctx, deployEventCursorName)
	if err != nil {
		return nil, storeError(err)
	}
	if lastCursor != "" {
		if err := s.store.SetEventCursor(ctx, deployEventCursorName, lastCursor); err != nil {
			return nil, storeError(err)
		}
		cursor = lastCursor
	}
	if streamErr != nil {
		return nil, streamErr
	}
	return connect.NewResponse(&lensv1.IngestDeployEventsResponse{
		Cursor:     cursor,
		Accepted:   accepted,
		Duplicates: duplicates,
		Skipped:    skipped,
		Rejected:   rejected,
	}), nil
}
