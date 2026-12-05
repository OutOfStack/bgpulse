package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/store"
	"github.com/outofstack/bgpulse/migrations"
)

// A namespace becomes part of NATS subjects, a stream name and a keyspace name.
var namespaceRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

func setup(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	natsURL, hosts := natsFlag(fs), scyllaFlag(fs)
	ns := fs.String("namespace", liveNS, "resource namespace")
	check := fs.Bool("check", false, "only verify that resources exist and match; change nothing")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if !namespaceRE.MatchString(*ns) {
		return fmt.Errorf("invalid namespace %q: want %s", *ns, namespaceRE)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	migs, err := store.Load(migrations.FS)
	if err != nil {
		return err
	}
	js, sess, closeAll, err := connect(*natsURL, *hosts, "bgpulse-setup", scyllaTimeout)
	if err != nil {
		return err
	}
	defer closeAll()

	stream, keyspace := jetstream.RawStream(*ns).Name, store.Keyspace(*ns)
	if *check {
		if err = jetstream.Check(ctx, js, *ns); err != nil {
			return err
		}
		if err = store.Check(ctx, sess, *ns, migs); err != nil {
			return err
		}
		logger.Info("resources ok", "namespace", *ns, "stream", stream, "keyspace", keyspace, "migrations", len(migs))
		return nil
	}
	if err = jetstream.Ensure(ctx, js, *ns); err != nil {
		return err
	}
	applied, err := store.Migrate(ctx, sess, *ns, migs)
	if err != nil {
		return err
	}
	names := make([]string, len(applied))
	for i, m := range applied {
		names[i] = fmt.Sprintf("%04d_%s", m.Version, m.Name)
	}
	logger.Info("setup complete", "namespace", *ns, "stream", stream, "keyspace", keyspace, "applied", names)
	return nil
}

// liveNS is the namespace the long-running roles serve.
const liveNS = "live"

func natsFlag(fs *flag.FlagSet) *string {
	return fs.String("nats", envOr("BGPULSE_NATS_URL", nats.DefaultURL), "NATS server URL (env BGPULSE_NATS_URL)")
}

func scyllaFlag(fs *flag.FlagSet) *string {
	return fs.String("scylla", envOr("BGPULSE_SCYLLA_HOSTS", "127.0.0.1:9042"), "comma-separated Scylla contact points (env BGPULSE_SCYLLA_HOSTS)")
}

// openLive connects a role to the live namespace and refuses to start when its schema, stream or consumer drifted.
func openLive(ctx context.Context, natsURL, hosts, name string, timeout time.Duration) (natsjs.JetStream, *gocql.Session, *jetstream.Input, func(), error) {
	migs, err := store.Load(migrations.FS)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	js, sess, closeAll, err := connect(natsURL, hosts, name, timeout)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	check, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err = store.Check(check, sess, liveNS, migs); err != nil {
		closeAll()
		return nil, nil, nil, nil, err
	}
	in, err := jetstream.OpenInput(check, js, liveNS)
	if err != nil {
		closeAll()
		return nil, nil, nil, nil, err
	}
	return js, sess, in, closeAll, nil
}

// scyllaTimeout is the Scylla request timeout of setup, whose DDL is slow on a small dev node, and persist.
const scyllaTimeout = 30 * time.Second

// connect opens NATS and Scylla with the given Scylla request timeout. The NATS client reconnects indefinitely.
func connect(natsURL, hosts, name string, timeout time.Duration) (natsjs.JetStream, *gocql.Session, func(), error) {
	nc, err := nats.Connect(natsURL, nats.Name(name), nats.MaxReconnects(-1))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("nats: %w", err)
	}
	js, err := natsjs.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, nil, err
	}
	cluster := gocql.NewCluster(strings.Split(hosts, ",")...)
	cluster.Timeout = timeout
	sess, err := cluster.CreateSession()
	if err != nil {
		nc.Close()
		return nil, nil, nil, fmt.Errorf("scylla: %w", err)
	}
	return js, sess, func() { sess.Close(); nc.Close() }, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
