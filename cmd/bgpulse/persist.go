package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"

	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/persist"
	"github.com/outofstack/bgpulse/internal/store"
)

func persistLive(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("persist", flag.ContinueOnError)
	natsURL, hosts := natsFlag(fs), scyllaFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("persist takes no positional arguments")
	}
	_, sess, in, closeAll, err := open(ctx, liveNS, *natsURL, *hosts, "bgpulse-persist", scyllaTimeout)
	if err != nil {
		return err
	}
	defer closeAll()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	log.Info("persist starting", "namespace", liveNS, "consumer", jetstream.HistoryConsumer,
		"keyspace", store.Keyspace(liveNS), "history_retention", store.HistoryRetention.String())
	c := persist.Consumer{In: in, History: store.NewHistory(sess, liveNS), Sources: store.NewSources(sess, liveNS), Log: log}
	return c.Run(ctx)
}
