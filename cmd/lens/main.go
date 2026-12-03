// lens is the Weftplane telemetry plane: usage-v1 + OTLP ingest, the C9
// query API, and the ops listener (design-lens §3.1). The ingest surface
// and ops are served; the query listener lands with its batch.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/ingest"
	"github.com/weftplane/weftplane-lens/internal/otlp"
	"github.com/weftplane/weftplane-lens/internal/query"
	"github.com/weftplane/weftplane-lens/internal/store"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("LENS_DATABASE_URL")
	if dsn == "" {
		logger.Error("LENS_DATABASE_URL is required: write-through ingest has no fallback store")
		os.Exit(1)
	}
	tokens := strings.Split(os.Getenv("LENS_INGEST_TOKENS"), ",")
	trimmed := tokens[:0]
	for _, t := range tokens {
		if t = strings.TrimSpace(t); t != "" {
			trimmed = append(trimmed, t)
		}
	}
	if len(trimmed) == 0 {
		logger.Error("LENS_INGEST_TOKENS is required: the ingest endpoint fails closed without a token")
		os.Exit(1)
	}
	bindings, err := otlp.ParseBindings(os.Getenv("LENS_OTLP_BINDINGS"))
	if err != nil {
		// No bindings at all is a deploy-time state, not a crash: the
		// OTLP surface then denies everything (fail-closed) while the
		// usage-v1 endpoint stays up. A malformed payload is still fatal.
		if errors.Is(err, otlp.ErrNoBindings) {
			logger.Warn("OTLP disabled: no ingest bindings configured")
			bindings = nil
		} else {
			logger.Error("LENS_OTLP_BINDINGS invalid", "err", err)
			os.Exit(1)
		}
	}

	// The query API (C9, §5.4): bearer tokens with scope sets, same
	// hygiene rules as the ingest bindings — value-free errors, fail-
	// closed at load. With no tokens the 9443 listener never opens
	// (ingest stays up); a malformed payload is fatal.
	var queryTokens []query.Token
	queryTokens, qerr := query.ParseQueryTokens(os.Getenv("LENS_QUERY_TOKENS"))
	switch {
	case errors.Is(qerr, query.ErrNoQueryTokens):
		logger.Warn("query API disabled: no query tokens configured")
	case qerr != nil:
		logger.Error("LENS_QUERY_TOKENS invalid", "err", qerr)
		os.Exit(1)
	}

	st, err := store.New(ctx, dsn)
	if err != nil {
		logger.Error("store open failed", "err", err)
		os.Exit(1)
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		logger.Error("migrate failed", "err", err)
		os.Exit(1)
	}

	var queryHandler http.Handler
	var queryAddr string
	if queryTokens != nil {
		cursorKey := os.Getenv("LENS_CURSOR_KEY")
		if err := query.ValidateCursorKey(cursorKey); err != nil {
			logger.Error("LENS_CURSOR_KEY invalid", "err", err)
			os.Exit(1)
		}
		queryHandler = query.Mount(query.New(st, query.NewCursorCodec(cursorKey)), queryTokens)
		queryAddr = env("LENS_QUERY_ADDR", ":9443")
	}

	ingestMux := http.NewServeMux()
	ingest.New(st, trimmed, logger).Mount(ingestMux)
	svc := otlp.New(st, bindings, logger)
	svc.MountHTTP(ingestMux)
	ingestAddr := env("LENS_INGEST_ADDR", ":4318")

	opsMux := http.NewServeMux()
	opsMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	opsMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := st.Ping(ctx); err != nil {
			http.Error(w, "store unreachable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	opsMux.Handle("GET /metrics", promhttp.Handler())
	opsAddr := env("LENS_OPS_ADDR", ":8081")

	servers := []*http.Server{
		{Addr: ingestAddr, Handler: ingestMux, ReadHeaderTimeout: 10 * time.Second},
		{Addr: opsAddr, Handler: opsMux, ReadHeaderTimeout: 10 * time.Second},
	}
	if queryHandler != nil {
		servers = append(servers, &http.Server{Addr: queryAddr, Handler: queryHandler, ReadHeaderTimeout: 10 * time.Second})
	}
	errCh := make(chan error, len(servers)+1)
	for _, srv := range servers {
		srv := srv
		go func() { errCh <- srv.ListenAndServe() }()
	}

	// OTLP/gRPC on 4317 (bearer-only per the final auth ruling; TLS
	// terminates upstream). Keepalives keep long-idle upstream links alive.
	grpcAddr := env("LENS_OTLP_GRPC_ADDR", ":4317")
	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("grpc listen failed", "err", err)
		os.Exit(1)
	}
	grpcSrv := grpc.NewServer(grpc.KeepaliveParams(keepalive.ServerParameters{
		Time:    30 * time.Second,
		Timeout: 10 * time.Second,
	}))
	collectorpb.RegisterTraceServiceServer(grpcSrv, svc)
	go func() { errCh <- grpcSrv.Serve(grpcLis) }()
	logArgs := []any{"ingest", ingestAddr, "otlp-grpc", grpcAddr, "ops", opsAddr}
	if queryHandler != nil {
		logArgs = append(logArgs, "query", queryAddr)
	}
	logger.Info("lens up", logArgs...)

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			logger.Error("listener failed", "err", err)
			os.Exit(1)
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(shutdownCtx)
	}
	grpcSrv.GracefulStop()
}
