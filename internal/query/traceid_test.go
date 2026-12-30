package query

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/store"
)

func TestGetTraceAcceptsOTLPHexTraceID(t *testing.T) {
	const traceHex = "0102030405060708090a0b0c0d0e0f10"
	ts := time.Unix(1700000000, 0).UTC()
	span := sampleSpan()
	span.TraceID = traceHex
	fs := &fakeStore{
		spans: []store.SpanRow{span},
		bodies: []store.SpanBodyRow{{
			Ts: ts, TraceID: traceHex, SpanID: "15161718191a1b1c", WorkspaceID: ws1,
			Kind: "prompt", BodyRedacted: "hello", RedactionRuleset: 2,
			CharCount: 5, RetentionDays: 7,
		}},
	}
	srv := opsServer(t, fs, nil)
	resp, err := client(t, srv, "platform-tok").GetTrace(context.Background(),
		connect.NewRequest(&lensv1.GetTraceRequest{Workspace: ws1, TraceId: traceHex}))
	if err != nil {
		t.Fatalf("32-hex trace id: %v", err)
	}
	if len(resp.Msg.Spans) != 1 || resp.Msg.Spans[0].GetTraceId() != traceHex {
		t.Fatalf("spans: %+v", resp.Msg.Spans)
	}
	if len(resp.Msg.Bodies) != 1 || resp.Msg.Bodies[0].GetBody() != "hello" {
		t.Fatalf("bodies: %+v", resp.Msg.Bodies)
	}
}

func TestGetTraceRejectsMalformedTraceIDs(t *testing.T) {
	fs := &fakeStore{spans: []store.SpanRow{sampleSpan()}}
	srv := opsServer(t, fs, nil)
	c := client(t, srv, "platform-tok")
	bad := []string{
		"aaa",
		strings.Repeat("a", 31),
		strings.Repeat("a", 33),
		strings.Repeat("g", 32),
	}
	for _, id := range bad {
		_, err := c.GetTrace(context.Background(),
			connect.NewRequest(&lensv1.GetTraceRequest{Workspace: ws1, TraceId: id}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("%q: want InvalidArgument, got %v", id, err)
		}
		if !strings.Contains(err.Error(), errTraceID) {
			t.Fatalf("%q: unexpected message: %v", id, err)
		}
	}
}
