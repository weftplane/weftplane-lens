package events

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftplane/weftplane-lens/internal/store"
)

type fakeInserter struct {
	rows []store.DeployEventRow
	next int
	err  error
}

func (f *fakeInserter) InsertDeployEvent(_ context.Context, row store.DeployEventRow) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.rows = append(f.rows, row)
	if f.next == 0 {
		return 0, nil
	}
	return f.next, nil
}

func validEnvelope() Envelope {
	proj := "0190f0f0-0000-7000-8000-000000000002"
	return Envelope{
		ID:               "0190f0f0-0000-7000-8000-000000000001",
		Type:             "io.weftplane.release.reconciled",
		Source:           "weftplane-core",
		Time:             time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC),
		Dataschema:       "https://weftplane.io/schemas/events/io.weftplane.release.reconciled/1.json",
		Wefteventversion: 1,
		WorkspaceID:      "0190f0f0-0000-7000-8000-0000000000aa",
		ProjectID:        &proj,
		ReleaseNamespace: "default",
		ReleaseName:      "agent-a",
		ReleaseDigest:    "sha256:" + strings.Repeat("a", 64),
		Cluster:          "cluster-a",
		Data:             []byte(`{"note":"contact jane@example.com","actor":"Bearer abcdef0123456789"}`),
	}
}

func TestConsumeAcceptedRedactsAndNormalizes(t *testing.T) {
	ins := &fakeInserter{next: 1}
	p := NewProcessor(ins)
	env := validEnvelope()
	env.ReleaseName = "agent secret = aB3dE5fG7hI9jK1lM2nO4pQ6rS8tU0vW"
	res, err := p.Consume(context.Background(), env)
	if err != nil || !res.Accepted {
		t.Fatalf("consume failed: res=%+v err=%v", res, err)
	}
	if len(ins.rows) != 1 {
		t.Fatalf("rows inserted = %d", len(ins.rows))
	}
	row := ins.rows[0]
	if row.EventID != strings.ToLower(env.ID) || row.WorkspaceID != env.WorkspaceID {
		t.Fatalf("identity not normalized: %+v", row)
	}
	if strings.Contains(row.ReleaseName, "aB3dE5fG7hI9jK1lM2nO4pQ6rS8tU0vW") {
		t.Fatalf("release name leaked credential: %q", row.ReleaseName)
	}
	got := string(row.Data)
	if strings.Contains(got, "jane@example.com") || strings.Contains(got, "abcdef0123456789") {
		t.Fatalf("event data not redacted: %s", got)
	}
	if !strings.Contains(got, "[REDACTED:email]") || !strings.Contains(got, "[REDACTED:credential_bearer]") {
		t.Fatalf("expected rule sentinels in %s", got)
	}
}

func TestConsumeNumericAndMissingDataAccepted(t *testing.T) {
	cases := []struct {
		name     string
		data     []byte
		wantData string
	}{
		{"numeric", []byte(`{"count":1795255200}`), `{"count":1795255200}`},
		{"missing", nil, `{}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ins := &fakeInserter{next: 1}
			p := NewProcessor(ins)
			env := validEnvelope()
			env.Data = c.data
			res, err := p.Consume(context.Background(), env)
			if err != nil || !res.Accepted {
				t.Fatalf("consume failed: res=%+v err=%v", res, err)
			}
			if len(ins.rows) != 1 {
				t.Fatalf("rows inserted = %d", len(ins.rows))
			}
			if string(ins.rows[0].Data) != c.wantData {
				t.Fatalf("data = %q, want %q", ins.rows[0].Data, c.wantData)
			}
		})
	}
}

func TestConsumeDuplicate(t *testing.T) {
	ins := &fakeInserter{next: 0}
	p := NewProcessor(ins)
	res, err := p.Consume(context.Background(), validEnvelope())
	if err != nil || !res.Duplicate || res.Accepted {
		t.Fatalf("expected duplicate, got %+v err=%v", res, err)
	}
}

func TestUnknownMajorSkippedWithoutStore(t *testing.T) {
	ins := &fakeInserter{next: 1}
	p := NewProcessor(ins)
	env := validEnvelope()
	env.Wefteventversion = 2
	res, err := p.Consume(context.Background(), env)
	if err != nil || !res.Skipped || res.Accepted || len(ins.rows) != 0 {
		t.Fatalf("expected skipped without insert, got %+v err=%v rows=%d", res, err, len(ins.rows))
	}
	// Even a malformed payload of an unknown major is skipped, not parsed.
	env.ID = "not-a-uuid"
	env.Data = []byte("not json")
	res, err = p.Consume(context.Background(), env)
	if err != nil || !res.Skipped {
		t.Fatalf("unknown major must skip before validation: %+v err=%v", res, err)
	}
}

func TestInvalidEnvelopesDroppedWithoutError(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Envelope)
		reason string
	}{
		{"id", func(e *Envelope) { e.ID = "nope" }, "invalid_id"},
		{"type", func(e *Envelope) { e.Type = "io.other.event" }, "invalid_type"},
		{"time", func(e *Envelope) { e.Time = time.Time{} }, "invalid_time"},
		{"workspace", func(e *Envelope) { e.WorkspaceID = "nope" }, "invalid_workspace_id"},
		{"project", func(e *Envelope) { s := "nope"; e.ProjectID = &s }, "invalid_project_id"},
		{"digest", func(e *Envelope) { e.ReleaseDigest = "sha256:bad" }, "invalid_release_digest"},
		{"data", func(e *Envelope) { e.Data = []byte(`[1,2]`) }, "invalid_data"},
		{"data-null", func(e *Envelope) { e.Data = []byte(`null`) }, "invalid_data"},
		{"data-null-padded", func(e *Envelope) { e.Data = []byte(" \n null \t") }, "invalid_data"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ins := &fakeInserter{next: 1}
			p := NewProcessor(ins)
			env := validEnvelope()
			c.mutate(&env)
			res, err := p.Consume(context.Background(), env)
			if err != nil {
				t.Fatalf("invalid envelope must not fail the stream: %v", err)
			}
			if !res.Rejected || res.Reason != c.reason || len(ins.rows) != 0 {
				t.Fatalf("got res=%+v rows=%d, want reason %s", res, len(ins.rows), c.reason)
			}
		})
	}
}

func TestStoreErrorPropagates(t *testing.T) {
	ins := &fakeInserter{err: errors.New("boom")}
	p := NewProcessor(ins)
	if _, err := p.Consume(context.Background(), validEnvelope()); err == nil {
		t.Fatal("store failure must be returned for retry")
	}
}
