package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"github.com/outofstack/bgpulse/internal/event"
	"github.com/outofstack/bgpulse/internal/ingest"
	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/outofstack/bgpulse/internal/ris"
)

func ingestLive(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	url := natsFlag(fs)
	addr := metricsFlag(fs, "BGPULSE_INGEST_METRICS_LISTEN", "127.0.0.1:8081")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("ingest takes no positional arguments")
	}

	// The pilot has one live subscription per host. The OS releases this guard even on a crash.
	guard, err := new(net.ListenConfig).Listen(ctx, "tcp4", "127.0.0.1:7421")
	if err != nil {
		return fmt.Errorf("acquire local rrc21 ingest guard: %w", err)
	}
	defer func() { _ = guard.Close() }()
	log := slog.Default()
	reg := metrics.New("ingest")
	m := ingest.NewMetrics(reg)
	stop, err := serveMetrics(ctx, *addr, reg, log)
	if err != nil {
		return err
	}
	defer stop()
	nc, err := connectNATS(*url, "bgpulse-ingest")
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	defer nc.Close()
	if nc.MaxPayload() < event.RawRecordLimit {
		return fmt.Errorf("ingest needs NATS max_payload >= 2 MiB, got %d", nc.MaxPayload())
	}
	js, err := natsjs.New(nc)
	if err != nil {
		return err
	}
	check, cancel := context.WithTimeout(ctx, 10*time.Second)
	b, err := jetstream.OpenCapture(check, js, liveNS, ris.Collector)
	cancel()
	if err != nil {
		return err
	}
	log.Info("ingest starting", "raw_retention", jetstream.RawStream(liveNS).MaxAge.String())
	return ingest.Run(ctx, b, liveNS, ingest.URL, log, m)
}
