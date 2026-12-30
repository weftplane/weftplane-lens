package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/query/lensv1/lensv1connect"
	"github.com/weftplane/weftplane-lens/internal/settings"
	"github.com/weftplane/weftplane-lens/internal/store"
)

const opsPrincipalID = "11111111-1111-4111-8111-111111111111"

var opsTokenPayload = `[` +
	`{"token":"human-tok","class":"human","scopes":["workspace:` + ws1 + `"]},` +
	`{"token":"narrow-tok","class":"human","scopes":["workspace:` + ws1 + `","project:` + p1 + `"]},` +
	`{"token":"platform-tok","class":"human","scopes":["platform"]},` +
	`{"token":"admin-tok","class":"human","principal_id":"` + opsPrincipalID + `","scopes":["workspace:` + ws1 + `","telemetry.admin"]},` +
	`{"token":"narrow-admin-tok","class":"human","scopes":["workspace:` + ws1 + `","project:` + p1 + `","telemetry.admin"]},` +
	`{"token":"telemetry-admin-tok","class":"human","scopes":["telemetry.admin"]},` +
	`{"token":"internal-tok","class":"internal","scopes":["workspace:` + ws1 + `"]},` +
	`{"token":"fleet-tok","class":"internal","scopes":["platform"]}` +
	`]`

func opsServer(t *testing.T, fs *fakeStore, configure func(*Service)) *httptest.Server {
	t.Helper()
	tokens, err := ParseQueryTokens(opsTokenPayload)
	if err != nil {
		t.Fatal(err)
	}
	svc := New(fs, NewCursorCodec("test-key"))
	if configure != nil {
		configure(svc)
	}
	srv := httptest.NewServer(Mount(svc, tokens))
	t.Cleanup(srv.Close)
	return srv
}

// TestGetTraceReturnsBodies verifies opt-in redacted bodies ride alongside
// spans without being merged into span attributes.
func TestGetTraceReturnsBodies(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	fs := &fakeStore{
		spans: []store.SpanRow{sampleSpan()},
		bodies: []store.SpanBodyRow{{
			Ts: ts, TraceID: ws1, SpanID: "bbb", WorkspaceID: ws1,
			Kind: "prompt", BodyRedacted: "hello", RedactionRuleset: 2,
			CharCount: 5, Truncated: false, RetentionDays: 7,
		}},
	}
	srv := opsServer(t, fs, nil)
	resp, err := client(t, srv, "platform-tok").GetTrace(context.Background(),
		connect.NewRequest(&lensv1.GetTraceRequest{Workspace: ws1, TraceId: ws1}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Msg.Bodies) != 1 {
		t.Fatalf("bodies: %+v", resp.Msg.Bodies)
	}
	b := resp.Msg.Bodies[0]
	if b.Kind != "prompt" || b.Body != "hello" || b.RedactionRuleset != 2 ||
		b.CharCount != 5 || b.Truncated || b.SpanId != "bbb" || !b.Ts.AsTime().Equal(ts) {
		t.Fatalf("body mismatch: %+v", b)
	}
}

func TestTokenUsageAggregateAndRequests(t *testing.T) {
	d := "sha256:" + strings.Repeat("a", 64)
	fs := &fakeStore{
		usage:  []store.UsageHit{{WorkspaceID: ws1, Aggregate: true, Requests: 7, DedupKey: "k"}},
		groups: []store.UsageGroupHit{{ReleaseDigest: d, Records: 2, Requests: 9}},
	}
	srv := opsServer(t, fs, nil)
	c := client(t, srv, "platform-tok")
	resp, err := c.QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Msg.Records) != 1 || !resp.Msg.Records[0].Aggregate || resp.Msg.Records[0].Requests != 7 {
		t.Fatalf("aggregate record fields missing: %+v", resp.Msg.Records)
	}
	gresp, err := c.QueryTokenUsage(context.Background(),
		connect.NewRequest(&lensv1.QueryTokenUsageRequest{Workspace: ws1,
			GroupBy: []lensv1.GroupBy{lensv1.GroupBy_GROUP_BY_RELEASE}}))
	if err != nil {
		t.Fatal(err)
	}
	if len(gresp.Msg.Groups) != 1 || gresp.Msg.Groups[0].Requests != 9 {
		t.Fatalf("group requests missing: %+v", gresp.Msg.Groups)
	}
}

func TestPriceBookAdminAndValidation(t *testing.T) {
	fs := &fakeStore{}
	srv := opsServer(t, fs, nil)
	c := client(t, srv, "platform-tok")
	vf := timestamppb.New(time.Unix(1700000000, 0))
	if _, err := c.PutPriceEntry(context.Background(), connect.NewRequest(&lensv1.PutPriceEntryRequest{
		Provider: "openai", Model: "gpt", Unit: "input_token", MicrosPerUnit: 1500,
		Currency: "USD", ValidFrom: vf,
	})); err != nil {
		t.Fatal(err)
	}
	if fs.lastPriceIn == nil || fs.lastPriceIn.Provider != "openai" || fs.lastPriceIn.MicrosPerUnit != 1500 ||
		!fs.lastPriceIn.ValidFrom.Equal(vf.AsTime()) || fs.lastPriceIn.ValidTo != nil {
		t.Fatalf("price input not mapped: %+v", fs.lastPriceIn)
	}

	fs.priceErr = fmt.Errorf("%w: bad unit", store.ErrPriceValidation)
	if _, err := c.PutPriceEntry(context.Background(), connect.NewRequest(&lensv1.PutPriceEntryRequest{
		Provider: "openai", Model: "gpt", Unit: "bogus", ValidFrom: vf,
	})); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), errPriceInvalid) {
		t.Fatalf("validation mapping: %v", err)
	}
	fs.priceErr = store.ErrPriceConflict
	if _, err := c.PutPriceEntry(context.Background(), connect.NewRequest(&lensv1.PutPriceEntryRequest{
		Provider: "openai", Model: "gpt", Unit: "input_token", ValidFrom: vf,
	})); connect.CodeOf(err) != connect.CodeAlreadyExists || !strings.Contains(err.Error(), errPriceConflict) {
		t.Fatalf("conflict mapping: %v", err)
	}
	if _, err := client(t, srv, "human-tok").PutPriceEntry(context.Background(),
		connect.NewRequest(&lensv1.PutPriceEntryRequest{})); connect.CodeOf(err) != connect.CodePermissionDenied ||
		!strings.Contains(err.Error(), "telemetry-scope-denied") {
		t.Fatalf("human must be denied price admin: %v", err)
	}
}

func TestListPriceEntriesPaginationAndAsOf(t *testing.T) {
	vf1 := time.Unix(1700000000, 0).UTC()
	vf2 := time.Unix(1700003600, 0).UTC()
	vt := vf2.Add(time.Hour)
	fs := &fakeStore{priceEntries: []store.PriceEntry{
		{ID: 1, Provider: "openai", Model: "gpt", Unit: "input_token", MicrosPerUnit: 100, Currency: "USD", ValidFrom: vf1, CreatedAt: vf1},
		{ID: 2, Provider: "openai", Model: "gpt", Unit: "input_token", MicrosPerUnit: 200, Currency: "USD", ValidFrom: vf2, CreatedAt: vf2},
	}}
	srv := opsServer(t, fs, nil)
	c := client(t, srv, "platform-tok")
	asOf := timestamppb.New(vf2)
	req := &lensv1.ListPriceEntriesRequest{Provider: "openai", Model: "gpt", Unit: "input_token", AsOf: asOf, PageSize: 1}
	resp, err := c.ListPriceEntries(context.Background(), connect.NewRequest(req))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Msg.Entries) != 1 || resp.Msg.Entries[0].ValidTo != nil || resp.Msg.NextPageToken == "" {
		t.Fatalf("list page: %+v", resp.Msg)
	}
	if fs.lastPriceQ == nil || fs.lastPriceQ.AsOf == nil || !fs.lastPriceQ.AsOf.Equal(vf2) || fs.lastPriceQ.Limit != 2 {
		t.Fatalf("price query not mapped: %+v", fs.lastPriceQ)
	}
	req2 := &lensv1.ListPriceEntriesRequest{Provider: "openai", Model: "gpt", Unit: "input_token", AsOf: asOf, PageSize: 1, PageToken: resp.Msg.NextPageToken}
	if _, err := c.ListPriceEntries(context.Background(), connect.NewRequest(req2)); err != nil {
		t.Fatalf("page 2 must decode: %v", err)
	}
	if fs.lastPriceQ.After == nil || fs.lastPriceQ.After.ID != 1 || !fs.lastPriceQ.After.TS.Equal(vf1) {
		t.Fatalf("page 2 keyset wrong: %+v", fs.lastPriceQ.After)
	}
	req2.Provider = "other"
	if _, err := c.ListPriceEntries(context.Background(), connect.NewRequest(req2)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("changed filter replay must reject, got %v", err)
	}
	if _, err := c.ListPriceEntries(context.Background(), connect.NewRequest(&lensv1.ListPriceEntriesRequest{Unit: "bogus"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("bad unit filter must reject, got %v", err)
	}
	validToEntry := store.PriceEntry{ID: 3, Provider: "p", Model: "m", Unit: "request", Currency: "USD", ValidFrom: vf1, ValidTo: &vt, CreatedAt: vf1}
	fs.priceEntries = []store.PriceEntry{validToEntry}
	lresp, err := c.ListPriceEntries(context.Background(), connect.NewRequest(&lensv1.ListPriceEntriesRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if lresp.Msg.Entries[0].ValidTo == nil || !lresp.Msg.Entries[0].ValidTo.AsTime().Equal(vt) {
		t.Fatalf("bounded valid_to lost: %+v", lresp.Msg.Entries[0])
	}
}

func TestRequestPurgeAsyncAndGetStatus(t *testing.T) {
	fs := &fakeStore{purgeExecuted: make(chan string, 1)}
	srv := opsServer(t, fs, nil)
	c := client(t, srv, "admin-tok")
	traceID := strings.Repeat("AB", 16)
	digest := "sha256:" + strings.Repeat("c", 64)
	start := time.Unix(1700000000, 0)
	end := time.Unix(1700003600, 0)
	resp, err := c.RequestPurge(context.Background(), connect.NewRequest(&lensv1.RequestPurgeRequest{
		Workspace: ws1,
		Scope: &lensv1.PurgeScope{
			ProjectId: strptr(p1), ReleaseDigest: digest, TraceIds: []string{traceID},
			Start: timestamppb.New(start), End: timestamppb.New(end),
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	p := resp.Msg.Purge
	if p.Status != "pending" || len(p.PurgeId) != 36 || p.RequestedBy == nil || *p.RequestedBy != opsPrincipalID {
		t.Fatalf("pending purge response: %+v", p)
	}
	if p.Scope.ReleaseDigest != digest || len(p.Scope.TraceIds) != 1 || p.Scope.TraceIds[0] != strings.ToLower(traceID) {
		t.Fatalf("scope not normalized: %+v", p.Scope)
	}
	select {
	case got := <-fs.purgeExecuted:
		if got != p.PurgeId {
			t.Fatalf("executed purge id %s != %s", got, p.PurgeId)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("background purge did not run")
	}
	st, err := c.GetPurgeStatus(context.Background(), connect.NewRequest(&lensv1.GetPurgeStatusRequest{Workspace: ws1, PurgeId: p.PurgeId}))
	if err != nil {
		t.Fatal(err)
	}
	if st.Msg.Purge.Status != "completed" || st.Msg.Purge.Attempts != 1 || st.Msg.Purge.RequestedBy == nil ||
		*st.Msg.Purge.RequestedBy != opsPrincipalID || st.Msg.Purge.Scope.ProjectId == nil || *st.Msg.Purge.Scope.ProjectId != p1 {
		t.Fatalf("completed purge status: %+v", st.Msg.Purge)
	}
	if _, err := c.GetPurgeStatus(context.Background(), connect.NewRequest(&lensv1.GetPurgeStatusRequest{Workspace: ws1, PurgeId: ws1})); connect.CodeOf(err) != connect.CodeNotFound || !strings.Contains(err.Error(), errPurgeNotFound) {
		t.Fatalf("unknown purge must be not found: %v", err)
	}
	if _, err := c.GetPurgeStatus(context.Background(), connect.NewRequest(&lensv1.GetPurgeStatusRequest{Workspace: ws1, PurgeId: "bad"})); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), errPurgeUUID) {
		t.Fatalf("bad purge id: %v", err)
	}
}

func TestRequestPurgeValidationAndScope(t *testing.T) {
	fs := &fakeStore{}
	srv := opsServer(t, fs, nil)
	validDigest := "sha256:" + strings.Repeat("d", 64)
	cases := []struct {
		name string
		tok  string
		req  *lensv1.RequestPurgeRequest
		want connect.Code
	}{
		{"bad workspace", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: "bad"}, connect.CodeInvalidArgument},
		{"bad project", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{ProjectId: strptr("bad")}}, connect.CodeInvalidArgument},
		{"bad digest", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{ReleaseDigest: "sha256:xyz"}}, connect.CodeInvalidArgument},
		{"bad trace", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{TraceIds: []string{"zz"}}}, connect.CodeInvalidArgument},
		{"bad window", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{
			Start: timestamppb.New(time.Unix(200, 0)), End: timestamppb.New(time.Unix(100, 0)),
		}}, connect.CodeInvalidArgument},
		{"workspace token no admin", "human-tok", &lensv1.RequestPurgeRequest{Workspace: ws1}, connect.CodePermissionDenied},
		{"narrow token no admin", "narrow-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{ProjectId: strptr(p1)}}, connect.CodePermissionDenied},
		{"telemetry admin without workspace", "telemetry-admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1}, connect.CodePermissionDenied},
		{"narrow admin unscoped", "narrow-admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1}, connect.CodePermissionDenied},
		{"narrow admin other project", "narrow-admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{ProjectId: strptr(p2)}}, connect.CodePermissionDenied},
		{"workspace admin other workspace", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws2}, connect.CodePermissionDenied},
		{"trace limit", "admin-tok", &lensv1.RequestPurgeRequest{Workspace: ws1, Scope: &lensv1.PurgeScope{TraceIds: make([]string, maxPurgeTraceIDs+1)}}, connect.CodeInvalidArgument},
	}
	for _, tc := range cases {
		_, err := client(t, srv, tc.tok).RequestPurge(context.Background(), connect.NewRequest(tc.req))
		if connect.CodeOf(err) != tc.want {
			t.Fatalf("%s: want %v, got %v", tc.name, tc.want, err)
		}
	}
	// Narrow admin may purge its own project; platform may purge any workspace.
	if _, err := client(t, srv, "narrow-admin-tok").RequestPurge(context.Background(), connect.NewRequest(&lensv1.RequestPurgeRequest{
		Workspace: ws1, Scope: &lensv1.PurgeScope{ProjectId: strptr(p1), ReleaseDigest: validDigest},
	})); err != nil {
		t.Fatalf("narrow own project purge: %v", err)
	}
	if _, err := client(t, srv, "platform-tok").RequestPurge(context.Background(), connect.NewRequest(&lensv1.RequestPurgeRequest{
		Workspace: ws2,
	})); err != nil {
		t.Fatalf("platform purge: %v", err)
	}
	// A project-scoped principal cannot read another project's purge.
	var otherID string
	fs.mu.Lock()
	for id, row := range fs.purges {
		var sc store.PurgeScope
		_ = json.Unmarshal(row.Scope, &sc)
		if sc.ProjectID != nil && *sc.ProjectID == p1 {
			otherID = id
		}
	}
	fs.mu.Unlock()
	if otherID == "" {
		t.Fatal("purge row not recorded")
	}
	// force a purge scoped to p2 for the visibility check
	fs.mu.Lock()
	fs.purges[ws1] = &store.PurgeLedgerRow{
		PurgeID: ws1, WorkspaceID: ws1, RequestedAt: time.Now(), Status: "pending",
		Scope: []byte(`{"project_id":"` + p2 + `"}`), RowsDeleted: []byte(`{}`),
	}
	fs.mu.Unlock()
	if _, err := client(t, srv, "narrow-tok").GetPurgeStatus(context.Background(),
		connect.NewRequest(&lensv1.GetPurgeStatusRequest{Workspace: ws1, PurgeId: ws1})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("narrow other-project status must deny, got %v", err)
	}
}

func TestPurgeShutdownCancelsAndLeavesResumable(t *testing.T) {
	fs := &fakeStore{
		purgeStarted: make(chan string, 1),
		purgeRelease: make(chan struct{}),
	}
	var svc *Service
	srv := opsServer(t, fs, func(s *Service) { svc = s })
	resp, err := client(t, srv, "admin-tok").RequestPurge(context.Background(),
		connect.NewRequest(&lensv1.RequestPurgeRequest{Workspace: ws1}))
	if err != nil {
		t.Fatal(err)
	}
	var started string
	select {
	case started = <-fs.purgeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("purge job did not start")
	}
	if started != resp.Msg.Purge.PurgeId {
		t.Fatalf("started purge %s != %s", started, resp.Msg.Purge.PurgeId)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := svc.Shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown must report cancellation deadline, got %v", err)
	}
	row, err := fs.GetPurge(context.Background(), ws1, resp.Msg.Purge.PurgeId)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != "pending" || row.CompletedAt != nil || row.LastError == nil {
		t.Fatalf("interrupted purge must be resumable pending: %+v", row)
	}
}

func TestResumePurgesEnqueuesResumable(t *testing.T) {
	id1 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e611"
	id2 := "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e612"
	fs := &fakeStore{resumable: []string{id1, id2}, purgeExecuted: make(chan string, 2)}
	svc := New(fs, nil)
	if err := svc.ResumePurges(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case id := <-fs.purgeExecuted:
			got[id] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("resumed purge %d did not execute", i)
		}
	}
	if !got[id1] || !got[id2] {
		t.Fatalf("resumed purges mismatch: %v", got)
	}
	if err := svc.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestQueryDeployEvents(t *testing.T) {
	fs := &fakeStore{events: []store.DeployEventRow{
		{ID: 11, EventID: "a0000000-0000-4000-8000-000000000001", EventTime: time.Unix(1700000000, 0).UTC(),
			Type: "io.weftplane.deploy.succeeded", Wefteventversion: 1, WorkspaceID: ws1,
			ProjectID: strptr(p1), ReleaseNamespace: "prod", ReleaseName: "agent",
			ReleaseDigest: "sha256:" + strings.Repeat("a", 64), Cluster: "c1", Data: []byte(`{"k":"v"}`)},
		{ID: 12, EventID: "a0000000-0000-4000-8000-000000000002", EventTime: time.Unix(1700003600, 0).UTC(),
			Type: "io.weftplane.deploy.failed", Wefteventversion: 1, WorkspaceID: ws1,
			ReleaseNamespace: "prod", ReleaseName: "agent", Data: []byte(`{}`)},
	}}
	srv := opsServer(t, fs, nil)
	c := client(t, srv, "platform-tok")
	resp, err := c.QueryDeployEvents(context.Background(), connect.NewRequest(&lensv1.QueryDeployEventsRequest{
		Workspace: ws1, ReleaseNamespace: "prod", ReleaseName: "agent", PageSize: 1,
		TimeRange: &lensv1.TimeRange{Start: timestamppb.New(time.Unix(1699999999, 0)), End: timestamppb.New(time.Unix(1700007200, 0))},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Msg.Events) != 1 || resp.Msg.NextPageToken == "" {
		t.Fatalf("event page: %+v", resp.Msg)
	}
	ev := resp.Msg.Events[0]
	if ev.EventId != "a0000000-0000-4000-8000-000000000001" || ev.ProjectId == nil || *ev.ProjectId != p1 ||
		ev.Data.AsMap()["k"] != "v" || ev.Type != "io.weftplane.deploy.succeeded" {
		t.Fatalf("event mapping: %+v", ev)
	}
	if fs.lastEventQ == nil || fs.lastEventQ.ReleaseNamespace != "prod" || fs.lastEventQ.ReleaseName != "agent" ||
		fs.lastEventQ.Start == nil || fs.lastEventQ.End == nil || fs.lastEventQ.Limit != 2 {
		t.Fatalf("event query: %+v", fs.lastEventQ)
	}
	if _, err := c.QueryDeployEvents(context.Background(), connect.NewRequest(&lensv1.QueryDeployEventsRequest{
		Workspace: ws1, ReleaseNamespace: "prod", ReleaseName: "agent", PageSize: 1, PageToken: resp.Msg.NextPageToken,
		TimeRange: &lensv1.TimeRange{Start: timestamppb.New(time.Unix(1699999999, 0)), End: timestamppb.New(time.Unix(1700007200, 0))},
	})); err != nil {
		t.Fatal(err)
	}
	if fs.lastEventQ.After == nil || fs.lastEventQ.After.ID != 11 {
		t.Fatalf("event keyset not fed back: %+v", fs.lastEventQ.After)
	}
	if _, err := c.QueryDeployEvents(context.Background(), connect.NewRequest(&lensv1.QueryDeployEventsRequest{
		Workspace: ws1, ReleaseNamespace: "staging", ReleaseName: "agent", PageSize: 1, PageToken: resp.Msg.NextPageToken,
		TimeRange: &lensv1.TimeRange{Start: timestamppb.New(time.Unix(1699999999, 0)), End: timestamppb.New(time.Unix(1700007200, 0))},
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("changed filter replay must reject, got %v", err)
	}
	if _, err := client(t, srv, "narrow-tok").QueryDeployEvents(context.Background(),
		connect.NewRequest(&lensv1.QueryDeployEventsRequest{Workspace: ws1, ProjectId: strptr(p2)})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("out-of-scope project must deny, got %v", err)
	}
	if _, err := client(t, srv, "narrow-tok").QueryDeployEvents(context.Background(),
		connect.NewRequest(&lensv1.QueryDeployEventsRequest{Workspace: ws1})); err != nil {
		t.Fatalf("narrow query: %v", err)
	}
	if len(fs.lastEventQ.Projects) != 1 || fs.lastEventQ.Projects[0] != p1 {
		t.Fatalf("narrow project injection: %v", fs.lastEventQ.Projects)
	}
}

func TestPutWorkspaceTelemetrySettings(t *testing.T) {
	fs := &fakeStore{}
	cache := settings.NewCache(settings.DefaultTTL)
	srv := opsServer(t, fs, func(s *Service) { s.SetSettingsCache(cache) })
	c := client(t, srv, "internal-tok")
	resp, err := c.PutWorkspaceTelemetrySettings(context.Background(), connect.NewRequest(&lensv1.PutWorkspaceTelemetrySettingsRequest{
		Workspace: ws1, StoreBodies: true, RetentionDays: 14,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Msg.StoreBodies || resp.Msg.RetentionDays != 14 {
		t.Fatalf("settings response: %+v", resp.Msg)
	}
	storeBodies, days := cache.BodyPolicy(ws1)
	if !storeBodies || days != 14 {
		t.Fatalf("cache not updated: %v/%d", storeBodies, days)
	}
	resp, err = c.PutWorkspaceTelemetrySettings(context.Background(), connect.NewRequest(&lensv1.PutWorkspaceTelemetrySettingsRequest{
		Workspace: ws1, StoreBodies: false, RetentionDays: 0,
	}))
	if err != nil || resp.Msg.RetentionDays != 7 || resp.Msg.StoreBodies {
		t.Fatalf("zero tier default: %+v %v", resp.Msg, err)
	}
	if _, err := c.PutWorkspaceTelemetrySettings(context.Background(), connect.NewRequest(&lensv1.PutWorkspaceTelemetrySettingsRequest{
		Workspace: ws1, RetentionDays: 5,
	})); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), errSettingsTier) {
		t.Fatalf("bad tier: %v", err)
	}
	if _, err := client(t, srv, "human-tok").PutWorkspaceTelemetrySettings(context.Background(),
		connect.NewRequest(&lensv1.PutWorkspaceTelemetrySettingsRequest{Workspace: ws1})); connect.CodeOf(err) != connect.CodePermissionDenied ||
		!strings.Contains(err.Error(), errInternalSettng) {
		t.Fatalf("human class must deny settings push: %v", err)
	}
	if _, err := c.PutWorkspaceTelemetrySettings(context.Background(), connect.NewRequest(&lensv1.PutWorkspaceTelemetrySettingsRequest{
		Workspace: ws2,
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("out-of-scope workspace must deny: %v", err)
	}
	noCache := opsServer(t, &fakeStore{}, nil)
	if _, err := client(t, noCache, "internal-tok").PutWorkspaceTelemetrySettings(context.Background(),
		connect.NewRequest(&lensv1.PutWorkspaceTelemetrySettingsRequest{Workspace: ws1})); connect.CodeOf(err) != connect.CodeUnavailable ||
		!strings.Contains(err.Error(), errSettingsDown) {
		t.Fatalf("nil cache: %v", err)
	}
}

func TestIngestDeployEventsStream(t *testing.T) {
	fs := &fakeStore{}
	srv := opsServer(t, fs, nil)
	st := lensv1connect.NewLensQueryClient(&http.Client{}, srv.URL,
		connect.WithInterceptors(authClientInterceptor("internal-tok"))).IngestDeployEvents(context.Background())
	id1 := "a0000000-0000-4000-8000-000000000011"
	id2 := "a0000000-0000-4000-8000-000000000012"
	id3 := "a0000000-0000-4000-8000-000000000013"
	for _, env := range []*lensv1.DeployEventEnvelope{
		{Id: id1, Type: "io.weftplane.deploy.succeeded", Time: timestamppb.New(time.Unix(1700000000, 0)), Wefteventversion: 1, WorkspaceId: ws1, Data: nil},
		{Id: id1, Type: "io.weftplane.deploy.succeeded", Time: timestamppb.New(time.Unix(1700000000, 0)), Wefteventversion: 1, WorkspaceId: ws1},
		{Id: "bad-id", Type: "io.weftplane.deploy.succeeded", Time: timestamppb.New(time.Unix(1700000001, 0)), Wefteventversion: 1, WorkspaceId: ws1},
	} {
		if err := st.Send(env); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := st.CloseAndReceive()
	if err != nil {
		t.Fatal(err)
	}
	if resp.Msg.Accepted != 1 || resp.Msg.Duplicates != 1 || resp.Msg.Rejected != 1 || resp.Msg.Skipped != 0 {
		t.Fatalf("stream counts: %+v", resp.Msg)
	}
	if resp.Msg.Cursor != "bad-id" {
		t.Fatalf("cursor must advance past rejected event id: %q", resp.Msg.Cursor)
	}

	// Unknown major freezes the cursor: the skipped envelope is not
	// advanced past, and later envelopes in the same stream do not move it.
	st2 := lensv1connect.NewLensQueryClient(&http.Client{}, srv.URL,
		connect.WithInterceptors(authClientInterceptor("internal-tok"))).IngestDeployEvents(context.Background())
	for _, env := range []*lensv1.DeployEventEnvelope{
		{Id: id2, Type: "io.weftplane.deploy.failed", Time: timestamppb.New(time.Unix(1700000010, 0)), Wefteventversion: 2, WorkspaceId: ws1},
		{Id: id3, Type: "io.weftplane.deploy.failed", Time: timestamppb.New(time.Unix(1700000011, 0)), Wefteventversion: 1, WorkspaceId: ws1},
	} {
		if err := st2.Send(env); err != nil {
			t.Fatal(err)
		}
	}
	resp2, err := st2.CloseAndReceive()
	if err != nil {
		t.Fatal(err)
	}
	if resp2.Msg.Skipped != 1 || resp2.Msg.Accepted != 0 || resp2.Msg.Cursor != "bad-id" {
		t.Fatalf("skipped-major cursor must freeze: %+v", resp2.Msg)
	}
	if len(fs.insertedEvents) != 1 {
		t.Fatalf("only the accepted event may be stored: %+v", fs.insertedEvents)
	}
	// Authz is re-checked even after the frozen major skip.
	stFrozen := lensv1connect.NewLensQueryClient(&http.Client{}, srv.URL,
		connect.WithInterceptors(authClientInterceptor("internal-tok"))).IngestDeployEvents(context.Background())
	if err := stFrozen.Send(&lensv1.DeployEventEnvelope{Id: id2, Type: "io.weftplane.deploy.failed", Time: timestamppb.New(time.Unix(1700000020, 0)), Wefteventversion: 2, WorkspaceId: ws1}); err != nil {
		t.Fatal(err)
	}
	if err := stFrozen.Send(&lensv1.DeployEventEnvelope{Id: id3, Type: "io.weftplane.deploy.failed", Time: timestamppb.New(time.Unix(1700000021, 0)), Wefteventversion: 1, WorkspaceId: ws2}); err != nil {
		t.Fatal(err)
	}
	if _, err := stFrozen.CloseAndReceive(); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("frozen stream must still enforce workspace authz: %v", err)
	}
	if fs.eventCursor != "bad-id" {
		t.Fatalf("unauthorized frozen envelope moved cursor: %q", fs.eventCursor)
	}
	humanStream := lensv1connect.NewLensQueryClient(&http.Client{}, srv.URL,
		connect.WithInterceptors(authClientInterceptor("human-tok"))).IngestDeployEvents(context.Background())
	_, openErr := humanStream.CloseAndReceive()
	if connect.CodeOf(openErr) != connect.CodePermissionDenied || !strings.Contains(openErr.Error(), errInternalEvents) {
		t.Fatalf("human class must not open the internal stream: %v", openErr)
	}
}

func TestIngestDeployEventsInvalidWorkspaceRequiresPlatform(t *testing.T) {
	id := "a0000000-0000-4000-8000-000000000021"
	for _, tc := range []struct {
		name      string
		workspace string
	}{
		{"invalid", "not-a-uuid"},
		{"missing", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &fakeStore{eventCursor: "prior"}
			srv := opsServer(t, fs, nil)
			st := client(t, srv, "internal-tok").IngestDeployEvents(context.Background())
			if err := st.Send(&lensv1.DeployEventEnvelope{Id: id, Type: "io.weftplane.deploy.failed", Time: timestamppb.New(time.Unix(1700000030, 0)), Wefteventversion: 1, WorkspaceId: tc.workspace}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CloseAndReceive(); connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Fatalf("invalid workspace must fail containment authz: %v", err)
			}
			if fs.eventCursor != "prior" {
				t.Fatalf("unauthorized envelope moved cursor: %q", fs.eventCursor)
			}
			if len(fs.insertedEvents) != 0 {
				t.Fatalf("unauthorized envelope stored: %+v", fs.insertedEvents)
			}
		})
	}
}

func TestIngestDeployEventsPlatformInvalidWorkspaceCanAdvanceCursor(t *testing.T) {
	fs := &fakeStore{}
	srv := opsServer(t, fs, nil)
	st := client(t, srv, "fleet-tok").IngestDeployEvents(context.Background())
	id := "a0000000-0000-4000-8000-000000000022"
	if err := st.Send(&lensv1.DeployEventEnvelope{Id: id, Type: "io.weftplane.deploy.failed", Time: timestamppb.New(time.Unix(1700000031, 0)), Wefteventversion: 1, WorkspaceId: "not-a-uuid"}); err != nil {
		t.Fatal(err)
	}
	resp, err := st.CloseAndReceive()
	if err != nil {
		t.Fatalf("platform token stream failed: %v", err)
	}
	if resp.Msg.Rejected != 1 || resp.Msg.Cursor != id {
		t.Fatalf("platform invalid-workspace envelope: %+v", resp.Msg)
	}
	if fs.eventCursor != id {
		t.Fatalf("platform cursor not advanced: %q", fs.eventCursor)
	}
	if len(fs.insertedEvents) != 0 {
		t.Fatalf("invalid workspace must not be stored: %+v", fs.insertedEvents)
	}
}

func TestPurgeLedgerDecodeErrors(t *testing.T) {
	if _, err := purgeLedgerToProto(&store.PurgeLedgerRow{Scope: []byte("not-json")}); err == nil {
		t.Fatal("bad scope JSON must fail")
	}
	if _, err := purgeLedgerToProto(&store.PurgeLedgerRow{RowsDeleted: []byte("not-json")}); err == nil {
		t.Fatal("bad rows_deleted JSON must fail")
	}
	if got := mintUUIDv7(time.Unix(1700000000, 0)); len(got) != 36 || got[14] != '7' {
		t.Fatalf("uuidv7 shape: %q", got)
	}
}
