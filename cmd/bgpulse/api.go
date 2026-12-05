package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/outofstack/bgpulse/internal/api"
	"github.com/outofstack/bgpulse/internal/store"
)

// listenLoopback listens on addr and refuses a bound address outside the loopback interface: the API has no
// authentication and its cursors are unsigned. Checking the bound address also covers wildcards and hostnames.
func listenLoopback(ctx context.Context, addr string) (net.Listener, error) {
	l, err := new(net.ListenConfig).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if a, ok := l.Addr().(*net.TCPAddr); !ok || !a.IP.IsLoopback() {
		_ = l.Close()
		return nil, fmt.Errorf("listen %q: the API has no authentication, so it binds to a loopback address only", addr)
	}
	return l, nil
}

func serveAPI(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	natsURL, hosts := natsFlag(fs), scyllaFlag(fs)
	listen := fs.String("listen", envOr("BGPULSE_API_LISTEN", "127.0.0.1:8080"), "HTTP listen address (env BGPULSE_API_LISTEN)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("api takes no positional arguments")
	}
	l, err := listenLoopback(ctx, *listen)
	if err != nil {
		return err
	}
	defer func() { _ = l.Close() }() // also covers a startup check that fails before Serve
	js, sess, in, closeAll, err := open(ctx, liveNS, *natsURL, *hosts, "bgpulse-api", 2*time.Second)
	if err != nil {
		return err
	}
	defer closeAll()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	reader := store.NewReader(sess, liveNS)
	s := &api.Server{
		Reader: reader, Input: in, Log: log, Now: time.Now,
		Ready: func(ctx context.Context) error {
			if !js.Conn().IsConnected() {
				return errors.New("nats disconnected")
			}
			return reader.Ping(ctx)
		},
	}
	srv := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	log.Info("api listening", "addr", l.Addr().String(), "namespace", liveNS, "keyspace", store.Keyspace(liveNS))
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
	}
	stop, cancelStop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelStop()
	return srv.Shutdown(stop)
}
