package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestIndependentProbes(t *testing.T) {
	unavailable := errors.New("offline")
	for _, tc := range []struct {
		name       string
		db, js     error
		dbUp, jsUp string
	}{
		{"Scylla down", unavailable, nil, "0", "1"},
		{"NATS down", nil, unavailable, "1", "0"},
		{"recovered", nil, nil, "1", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := probe(t.Context(), func(context.Context) error { return tc.db }, func(context.Context) (*jetstream.Pipeline, error) {
				return &jetstream.Pipeline{Pending: 42}, tc.js
			})
			w := httptest.NewRecorder()
			promhttp.HandlerFor(snapshot, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			b := w.Body.String()
			const labels = `{collector="rrc21",role="api",source="ris"} `
			if !strings.Contains(b, "bgpulse_scylla_up"+labels+tc.dbUp+"\n") || !strings.Contains(b, "bgpulse_jetstream_up"+labels+tc.jsUp+"\n") ||
				strings.Contains(b, "bgpulse_history_pending_records"+labels+"42\n") != (tc.js == nil) {
				t.Fatal(b)
			}
			if tc.js != nil && strings.Contains(b, "bgpulse_history_pending_records") {
				t.Fatal("unavailable backlog reported")
			}
		})
	}
}

func TestBoundedRoutes(t *testing.T) {
	s := Server{Now: time.Now}
	m := newRequestMetrics()
	h := s.handler(m)
	for i := range 100 {
		for _, path := range []string{"/arbitrary-" + strconv.Itoa(i), "/v1/source/history?cursor=secret-" + strconv.Itoa(i)} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
			if w.Code != http.StatusNotFound && w.Code != http.StatusBadRequest {
				t.Fatal(w.Code)
			}
		}
	}
	// Count first: WithLabelValues creates a missing series.
	if testutil.CollectAndCount(m.requests) != 2 || testutil.CollectAndCount(m.bytes) != 2 || testutil.CollectAndCount(m.duration) != 2 ||
		testutil.ToFloat64(m.requests.WithLabelValues("/", "not_found")) != 100 ||
		testutil.ToFloat64(m.requests.WithLabelValues("GET /v1/source/history", "invalid_cursor")) != 100 {
		t.Fatal("route labels are unbounded or miscounted")
	}
}
