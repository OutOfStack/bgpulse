package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"

	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/outofstack/bgpulse/internal/persist"
	"github.com/outofstack/bgpulse/internal/store"
)

func persistLive(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("persist", flag.ContinueOnError)
	natsURL, hosts := natsFlag(fs), scyllaFlag(fs)
	addr := metricsFlag(fs, "BGPULSE_PERSIST_METRICS_LISTEN", "127.0.0.1:8082")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("persist takes no positional arguments")
	}
	log := slog.Default()
	reg := metrics.New("persist")
	m := persist.NewMetrics(reg)
	stop, err := serveMetrics(ctx, *addr, reg, log)
	if err != nil {
		return err
	}
	defer stop()
	_, sess, in, closeAll, err := open(ctx, liveNS, *natsURL, *hosts, "bgpulse-persist", scyllaTimeout)
	if err != nil {
		return err
	}
	defer closeAll()

	log.Info("persist starting", "consumer", jetstream.HistoryConsumer,
		"keyspace", store.Keyspace(liveNS), "history_retention", store.HistoryRetention.String())
	c := persist.Consumer{In: in, History: store.NewHistory(sess, liveNS), Sources: store.NewSources(sess, liveNS), Log: log, Metrics: m}
	return c.Run(ctx)
}
