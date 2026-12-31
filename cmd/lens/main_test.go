package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/weftplane/weftplane-lens/internal/otlp"
)

type fakeUsage struct{}

func (fakeUsage) Mount(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/ingest/usage", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
}

func TestBuildIngestMuxDisablesOTLPWithoutBindings(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := otlp.New(nil, nil, logger)
	mux := buildIngestMux(fakeUsage{}, svc, nil)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/traces", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /v1/traces with OTLP disabled = %d, want 404", rec.Code)
	}

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/ingest/usage", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/ingest/usage = %d, want 200", rec.Code)
	}
}

func TestBuildIngestMuxMountsOTLPHTTPWithBindings(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bindings := []otlp.Binding{{
		Token:       "otlp-token",
		Cluster:     "cluster-a",
		WorkspaceID: "11111111-1111-1111-1111-111111111111",
	}}
	svc := otlp.New(nil, bindings, logger)
	mux := buildIngestMux(fakeUsage{}, svc, bindings)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/traces", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /v1/traces with OTLP enabled = %d, want 401 (auth required)", rec.Code)
	}
}

func TestOTLPListenerEnabled(t *testing.T) {
	if otlpListenerEnabled(nil) {
		t.Fatal("nil bindings must leave OTLP disabled")
	}
	if otlpListenerEnabled([]otlp.Binding{}) {
		t.Fatal("empty bindings must leave OTLP disabled")
	}
	if !otlpListenerEnabled([]otlp.Binding{{Token: "t"}}) {
		t.Fatal("configured bindings must enable OTLP")
	}
}

func TestListenerLogArgsOnlyStartedListeners(t *testing.T) {
	got := listenerLogArgs(":4318", ":8081", ":4317", ":9443", false, false)
	want := []any{"ingest", ":4318", "ops", ":8081"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("disabled listeners = %v, want %v", got, want)
	}

	got = listenerLogArgs(":4318", ":8081", ":4317", ":9443", true, true)
	want = []any{"ingest", ":4318", "ops", ":8081", "otlp-grpc", ":4317", "query", ":9443"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("all listeners = %v, want %v", got, want)
	}

	got = listenerLogArgs(":4318", ":8081", ":4317", ":9443", true, false)
	want = []any{"ingest", ":4318", "ops", ":8081", "otlp-grpc", ":4317"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("otlp-only listeners = %v, want %v", got, want)
	}
}
