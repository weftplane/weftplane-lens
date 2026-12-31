// lens is the Weftplane telemetry plane: usage-v1 + OTLP ingest, the C9
// query API, and the ops listener (design-lens §3.1).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/weftplane/weftplane-lens/internal/ingest"
	"github.com/weftplane/weftplane-lens/internal/otlp"
	"github.com/weftplane/weftplane-lens/internal/query"
	"github.com/weftplane/weftplane-lens/internal/quota"
	"github.com/weftplane/weftplane-lens/internal/redact"
	"github.com/weftplane/weftplane-lens/internal/settings"
	"github.com/weftplane/weftplane-lens/internal/store"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func durationEnv(key string, def time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def, nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s: must be a positive duration", key)
	}
	return v, nil
}

// otlpListenerEnabled gates the OTLP surface: with no bindings neither the
// /v1/traces route nor the gRPC listener is started (no OTLP ports open).
func otlpListenerEnabled(bindings []otlp.Binding) bool {
	return len(bindings) > 0
}

// buildIngestMux mounts usage-v1 unconditionally and OTLP/HTTP only when
// bindings exist, so a disabled OTLP surface is absent rather than
// unauthorized-but-mounted.
func buildIngestMux(usage interface{ Mount(*http.ServeMux) }, svc *otlp.Service, bindings []otlp.Binding) *http.ServeMux {
	mux := http.NewServeMux()
	usage.Mount(mux)
	if otlpListenerEnabled(bindings) {
		svc.MountHTTP(mux)
	}
	return mux
}

// listenerLogArgs names only the listeners actually opened.
func listenerLogArgs(ingestAddr, opsAddr, grpcAddr, queryAddr string, otlpEnabled, queryEnabled bool) []any {
	args := []any{"ingest", ingestAddr, "ops", opsAddr}
	if otlpEnabled {
		args = append(args, "otlp-grpc", grpcAddr)
	}
	if queryEnabled {
		args = append(args, "query", queryAddr)
	}
	return args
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

	quotaCfg, err := quota.ConfigFromEnv(os.Getenv)
	if err != nil {
		logger.Error("ingest quota config invalid", "err", err)
		os.Exit(1)
	}
	retentionCfg, err := store.RetentionConfigFromEnv(os.Getenv)
	if err != nil {
		logger.Error("retention config invalid", "err", err)
		os.Exit(1)
	}
	retentionInterval, err := durationEnv("LENS_RETENTION_INTERVAL", time.Hour)
	if err != nil {
		logger.Error("retention interval invalid", "err", err)
		os.Exit(1)
	}
	canaryInterval, err := durationEnv("LENS_CANARY_INTERVAL", 24*time.Hour)
	if err != nil {
		logger.Error("canary interval invalid", "err", err)
		os.Exit(1)
	}
	settingsCache := settings.NewCache(settings.DefaultTTL)
	if err := settingsCache.LoadJSON(os.Getenv("LENS_WORKSPACE_SETTINGS"), time.Now()); err != nil {
		logger.Error("LENS_WORKSPACE_SETTINGS invalid", "err", err)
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
	var codec *query.CursorCodec
	if queryTokens != nil {
		cursorKey := os.Getenv("LENS_CURSOR_KEY")
		if err := query.ValidateCursorKey(cursorKey); err != nil {
			logger.Error("LENS_CURSOR_KEY invalid", "err", err)
			os.Exit(1)
		}
		codec = query.NewCursorCodec(cursorKey)
	}
	// Purge resume/drain runs even when the 9443 listener is disabled; the
	// cursor codec is only required to mount the query handler.
	qsvc := query.New(st, codec)
	qsvc.SetSettingsCache(settingsCache)
	qsvc.SetLogger(logger)
	if err := qsvc.ResumePurges(ctx); err != nil {
		logger.Error("purge resume failed", "err", err)
	}
	if queryTokens != nil {
		queryHandler = query.Mount(qsvc, queryTokens)
		queryAddr = env("LENS_QUERY_ADDR", ":9443")
	}

	limiter := quota.New(quotaCfg, nil)
	ingestHandler := ingest.New(st, trimmed, logger)
	ingestHandler.SetLimiter(limiter)
	svc := otlp.New(st, bindings, logger)
	svc.SetLimiter(limiter)
	svc.SetSettings(settingsCache)
	ingestMux := buildIngestMux(ingestHandler, svc, bindings)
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
	// With no bindings configured OTLP is disabled and the listener never
	// opens (no 4317 port; /v1/traces is not mounted on 4318 either).
	otlpEnabled := otlpListenerEnabled(bindings)
	grpcAddr := env("LENS_OTLP_GRPC_ADDR", ":4317")
	var grpcSrv *grpc.Server
	if otlpEnabled {
		grpcLis, err := net.Listen("tcp", grpcAddr)
		if err != nil {
			logger.Error("grpc listen failed", "err", err)
			os.Exit(1)
		}
		grpcSrv = grpc.NewServer(grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}))
		collectorpb.RegisterTraceServiceServer(grpcSrv, svc)
		go func() { errCh <- grpcSrv.Serve(grpcLis) }()
	}
	logArgs := listenerLogArgs(ingestAddr, opsAddr, grpcAddr, queryAddr, otlpEnabled, queryHandler != nil)
	logger.Info("lens up", logArgs...)

	var bg sync.WaitGroup
	bg.Add(2)
	go func() {
		defer bg.Done()
		runCanary := func() {
			if err := redact.RunCanary(); err != nil {
				logger.Error("redaction canary failed", "err", err)
				return
			}
			logger.Info("redaction canary passed")
		}
		runCanary()
		ticker := time.NewTicker(canaryInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runCanary()
			}
		}
	}()
	go func() {
		defer bg.Done()
		runRetention := func() {
			rctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
			defer cancel()
			deleted, err := st.RunRetention(rctx, time.Now().UTC(), retentionCfg)
			if err != nil {
				logger.Error("retention run failed", "err", err)
				return
			}
			logger.Info("retention run complete", "deleted", deleted)
		}
		runRetention()
		ticker := time.NewTicker(retentionInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runRetention()
			}
		}
	}()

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
	if grpcSrv != nil {
		grpcSrv.GracefulStop()
	}
	if err := qsvc.Shutdown(shutdownCtx); err != nil {
		logger.Error("purge shutdown", "err", err)
	}
	bg.Wait()
}
