package ingest

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/weftplane/weftplane-lens/internal/store"
)

type fakeStore struct {
	rows     []store.UsageRow
	err      error
	inserted int // forced return value; -1 = report len(rows)
}

func (f *fakeStore) InsertUsageRecords(_ context.Context, rows []store.UsageRow) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.rows = append(f.rows, rows...)
	if f.inserted < 0 {
		return len(rows), nil
	}
	return f.inserted, nil
}

func testServer(t *testing.T, fs *fakeStore) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	New(fs, []string{"dev-token"}, slog.New(slog.DiscardHandler)).Mount(mux)
	return httptest.NewServer(mux)
}

const validRecord = `{
  "usage_schema_version": 1,
  "time": "2026-11-21T10:00:00Z",
  "request_id": "req-1",
  "class": "model",
  "workspace_id": "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a1",
  "release": {"cluster": "dev", "namespace": "ai-agents", "name": "sre-assistant",
    "digest": "sha256:7f3a1b0c9d8e2f4a6b8c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a"},
  "provider": "anthropic",
  "model": "claude-haiku-5-5",
  "tokens_in": 120,
  "tokens_out": 80,
  "usage_source": "provider-reported"
}`

func postUsage(t *testing.T, srv *httptest.Server, token, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/ingest/usage", strings.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

type ackBody struct {
	Accepted int      `json:"accepted"`
	Rejected []Reject `json:"rejected"`
}

func decodeAck(t *testing.T, resp *http.Response) ackBody {
	t.Helper()
	var ack ackBody
	if err := json.NewDecoder(resp.Body).Decode(&ack); err != nil {
		t.Fatalf("decode ack: %v", err)
	}
	return ack
}

func TestUsageBatchAccepted(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	resp := postUsage(t, srv, "dev-token", "["+validRecord+","+validRecord+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("content type %q", resp.Header.Get("Content-Type"))
	}
	if resp.Header.Get("X-Request-Id") == "" {
		t.Fatal("X-Request-Id not set (D2)")
	}
	ack := decodeAck(t, resp)
	if ack.Accepted != 2 || len(ack.Rejected) != 0 {
		t.Fatalf("ack %+v", ack)
	}
	if len(fs.rows) != 2 {
		t.Fatalf("rows not written through: %d", len(fs.rows))
	}
}

// TestUsageWriteThroughBeforeAck proves the write-through ordering: the fake only
// observes rows because the handler inserted them BEFORE responding.
func TestUsageWriteThroughBeforeAck(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	resp := postUsage(t, srv, "dev-token", "["+validRecord+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("ack returned before durable insert: %d rows", len(fs.rows))
	}
}

// TestDuplicateRedeliveryAccepted asserts that an all-conflict insert
// (everything already persisted) still acks 202 — the gateway's
// crash-window redelivery is a no-op, never an error.
func TestDuplicateRedeliveryAccepted(t *testing.T) {
	fs := &fakeStore{inserted: 0} // simulate ON CONFLICT DO NOTHING for all
	srv := testServer(t, fs)
	resp := postUsage(t, srv, "dev-token", "["+validRecord+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	ack := decodeAck(t, resp)
	if ack.Accepted != 1 {
		t.Fatalf("redelivered record must count as durably persisted: %+v", ack)
	}
}

func TestUsagePartialReject(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	invalid := strings.Replace(validRecord, `"request_id": "req-1",`, "", 1)
	resp := postUsage(t, srv, "dev-token", "["+validRecord+","+invalid+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	ack := decodeAck(t, resp)
	if ack.Accepted != 1 {
		t.Fatalf("ack %+v", ack)
	}
	if len(ack.Rejected) != 1 || ack.Rejected[0].Index != 1 ||
		ack.Rejected[0].Reason != "missing_required:request_id" {
		t.Fatalf("ack %+v", ack)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rejected record must not persist: %d rows", len(fs.rows))
	}
}

func TestUsageAuthRequired(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)

	resp := postUsage(t, srv, "", "["+validRecord+"]")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing token: status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("missing token content type %q", ct)
	}
	var problem map[string]any
	body, _ := io.ReadAll(resp.Body)
	if err := json.Unmarshal(body, &problem); err != nil {
		t.Fatalf("problem decode: %v", err)
	}
	if problem["type"] != "https://weftplane.io/problems/unauthorized" {
		t.Fatalf("problem type %v", problem["type"])
	}

	resp = postUsage(t, srv, "wrong-token", "["+validRecord+"]")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad token: status %d", resp.StatusCode)
	}
	if len(fs.rows) != 0 {
		t.Fatal("unauthenticated batch must not persist")
	}
}

func TestUsageNDJSONRejected(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	ndjson := `{"usage_schema_version": 1}` + "\n" + `{"usage_schema_version": 1}` + "\n"
	resp := postUsage(t, srv, "dev-token", ndjson)
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var problem map[string]any
	body, _ := io.ReadAll(resp.Body)
	if err := json.Unmarshal(body, &problem); err != nil {
		t.Fatalf("problem decode: %v", err)
	}
	if problem["type"] != "https://weftplane.io/problems/telemetry-unsupported-media-type" {
		t.Fatalf("problem type %v", problem["type"])
	}
}

func TestUsageMalformedBatch(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	resp := postUsage(t, srv, "dev-token", "[{\"usage_schema_version\": 1,")
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestUsageTooLarge(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	var b strings.Builder
	b.WriteByte('[')
	for b.Len() < 5<<20 {
		b.WriteString(`{"pad":"`)
		b.WriteString(strings.Repeat("x", 1024))
		b.WriteString(`"},`)
	}
	b.WriteString(validRecord)
	b.WriteByte(']')
	resp := postUsage(t, srv, "dev-token", b.String())
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestUsageStoreDown(t *testing.T) {
	fs := &fakeStore{err: context.DeadlineExceeded}
	srv := testServer(t, fs)
	resp := postUsage(t, srv, "dev-token", "["+validRecord+"]")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestUsageFreeTextScrubbed(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	scrubbed := strings.Replace(validRecord,
		`"request_id": "req-1"`,
		`"request_id": "call anthropic with sk-ant-verysecretkey123"`, 1)
	resp := postUsage(t, srv, "dev-token", "["+scrubbed+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}
	if fs.rows[0].RequestID != "call anthropic with [REDACTED:credential_provider_key]" {
		t.Fatalf("request_id not scrubbed: %q", fs.rows[0].RequestID)
	}
	if !strings.Contains(string(fs.rows[0].Raw), "[REDACTED:credential_provider_key]") {
		t.Fatal("raw copy not scrubbed")
	}
	if strings.Contains(string(fs.rows[0].Raw), "sk-ant-verysecretkey123") {
		t.Fatal("credential survived in raw")
	}
}

func TestUsageUnknownMajorSkipsWithMetric(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	body, err := os.ReadFile("../../api/fixtures/usage-v1/invalid/unknown-major.json")
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	resp := postUsage(t, srv, "dev-token", "["+string(body)+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	ack := decodeAck(t, resp)
	if ack.Accepted != 0 || len(ack.Rejected) != 1 ||
		ack.Rejected[0].Reason != "unsupported_schema_version:2" {
		t.Fatalf("ack %+v", ack)
	}
	if len(fs.rows) != 0 {
		t.Fatal("unknown-major record must not persist")
	}
}

func TestUsageEmptyBatch(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	resp := postUsage(t, srv, "dev-token", "[]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	ack := decodeAck(t, resp)
	if ack.Accepted != 0 || len(ack.Rejected) != 0 {
		t.Fatalf("ack %+v", ack)
	}
}

// TestUsageAttemptsScrubbed is the F1 regression: a credential planted in
// attempts[].provider_request_id must not survive in raw, attempts, or the
// canonical hash input (the original bug discarded the scrubbed slice).
func TestUsageAttemptsScrubbed(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	const secret = "sk-ant-api03-VERYSECRETKEYVALUE99"
	plant := strings.Replace(validRecord,
		`"usage_source": "provider-reported"`,
		`"usage_source": "provider-reported",
  "attempts": [{"provider": "anthropic", "model": "claude-haiku-5-5",
    "status": "failed", "tokens_in": 0, "tokens_out": 0,
    "provider_request_id": "call `+secret+`"}]`, 1)
	resp := postUsage(t, srv, "dev-token", "["+plant+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}
	for _, loc := range []string{string(fs.rows[0].Raw), string(fs.rows[0].Attempts)} {
		if strings.Contains(loc, secret) {
			t.Fatalf("credential survived: %s", loc)
		}
		if !strings.Contains(loc, "[REDACTED:credential_") {
			t.Fatalf("scrub sentinel missing: %s", loc)
		}
	}
}

// TestUsageCallerStringsScrubbed is the F3 regression: model, region, and
// enforcement.budget_scopes are caller-influenced free text and must be
// scrubbed; identity fields (release.*) stay verbatim.
func TestUsageCallerStringsScrubbed(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)
	const secret = "sk-verylongsecretkey123456"
	plant := strings.Replace(validRecord, `"model": "claude-haiku-5-5"`,
		`"model": "claude-haiku-5-5 x-api-key: `+secret+`"`, 1)
	plant = strings.Replace(plant, `"tokens_in": 120`,
		`"region": "note authorization: `+secret+`", "tokens_in": 120`, 1)
	plant = strings.Replace(plant, `"usage_source": "provider-reported"`,
		`"usage_source": "provider-reported",
  "enforcement": {"mode": "gateway", "budget_scopes": ["ws: bearer `+secret+`"]}`, 1)
	resp := postUsage(t, srv, "dev-token", "["+plant+"]")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(fs.rows) != 1 {
		t.Fatalf("rows %d", len(fs.rows))
	}
	raw := string(fs.rows[0].Raw)
	if strings.Contains(raw, secret) {
		t.Fatal("credential survived in raw")
	}
	if !strings.Contains(raw, "[REDACTED:credential_") {
		t.Fatal("scrub sentinel missing in raw")
	}
	if !strings.Contains(raw, `"ai-agents"`) || !strings.Contains(raw, "sha256:7f3a") {
		t.Fatal("identity fields must stay verbatim")
	}
}

// TestUsageBatchRecordCap is the F2 regression: over-cap batches are
// rejected whole (the ack blowup dies with the cap), at-cap batches pass —
// the cap sits 100x above the gateway emitter's max batch (100), so their
// requeue-at-head loop can never poison-retry.
func TestUsageBatchRecordCap(t *testing.T) {
	fs := &fakeStore{inserted: -1}
	srv := testServer(t, fs)

	over := "[" + strings.TrimSuffix(strings.Repeat("{},", maxBatchRecords+1), ",") + "]"
	resp := postUsage(t, srv, "dev-token", over)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("over-cap status %d", resp.StatusCode)
	}

	atCap := "[" + strings.TrimSuffix(strings.Repeat("{},", maxBatchRecords), ",") + "]"
	resp = postUsage(t, srv, "dev-token", atCap)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("at-cap status %d", resp.StatusCode)
	}
}
