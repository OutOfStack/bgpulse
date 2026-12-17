package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/outofstack/bgpulse/internal/event"
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/outofstack/bgpulse/internal/ris"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func roleLogger(role string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("role", role, "namespace", liveNS, "source", event.Source, "collector", ris.Collector)
}

func metricsFlag(fs *flag.FlagSet, env, addr string) *string {
	return fs.String("metrics-listen", envOr(env, addr), "loopback /metrics address (env "+env+")")
}

// Serve only local process metrics. A failed bind is a startup error.
func serveMetrics(ctx context.Context, addr string, reg *metrics.Registry, log *slog.Logger) (func(), error) {
	l, err := listenLoopback(ctx, addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	log.Info("metrics listening", "addr", l.Addr().String())
	go func() {
		if err := srv.Serve(l); err != nil && err != http.ErrServerClosed {
			log.Error("metrics stopped", "error", err)
		}
	}()
	return func() { _ = srv.Close() }, nil
}
