package main

import (
	"context"
	"strings"
	"testing"
)

func TestListenLoopback(t *testing.T) {
	l, err := listenLoopback(t.Context(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
	for _, addr := range []string{"0.0.0.0:0", ":0"} {
		if _, err = listenLoopback(t.Context(), addr); err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("listenLoopback(%q) = %v, want a loopback refusal", addr, err)
		}
	}
	for role, start := range map[string]func(context.Context, []string) error{"ingest": ingestLive, "persist": persistLive} {
		err = start(t.Context(), []string{"-metrics-listen", "0.0.0.0:0", "-nats", "nats://127.0.0.1:1"})
		if err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("%s metrics wildcard: %v", role, err)
		}
	}
	// Startup refuses a wildcard before it dials NATS or Scylla, which listen nowhere here.
	err = serveAPI(t.Context(), []string{"-listen", "0.0.0.0:0", "-nats", "nats://127.0.0.1:1", "-scylla", "127.0.0.1:1"})
	if err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Errorf("serveAPI on a wildcard: %v", err)
	}
}
