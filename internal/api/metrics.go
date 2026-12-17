package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type requestMetrics struct {
	registry        *metrics.Registry
	requests, bytes *prometheus.CounterVec
	duration        *prometheus.HistogramVec
}

func newRequestMetrics() *requestMetrics {
	const route = "route"
	r := metrics.New("api")
	return &requestMetrics{
		registry: r,
		requests: r.NewCounterVec(prometheus.CounterOpts{Name: "api_requests_total", Help: "API responses by matched pattern and response code."}, []string{route, "outcome"}),
		bytes:    r.NewCounterVec(prometheus.CounterOpts{Name: "api_response_bytes_total", Help: "JSON body bytes written."}, []string{route}),
		duration: r.NewHistogramVec(prometheus.HistogramOpts{Name: "api_request_duration_seconds", Help: "API request duration including response writes."}, []string{route}),
	}
}

// Only ServeMux patterns and fixed API error codes are labels. Even unknown paths share one pattern.
func (m *requestMetrics) observe(route, outcome string, n int, d time.Duration) {
	m.requests.WithLabelValues(route, outcome).Inc()
	m.bytes.WithLabelValues(route).Add(float64(n))
	m.duration.WithLabelValues(route).Observe(d.Seconds())
}

// Use an independent snapshot per scrape. Failed probes omit unavailable values
// instead of reporting an empty backlog or the previous successful scrape.
func (s *Server) scrape(r *metrics.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
		defer cancel()
		snapshot := probe(ctx, s.Reader.Ping, s.Input.Pipeline)
		promhttp.HandlerFor(prometheus.Gatherers{r, snapshot}, promhttp.HandlerOpts{}).ServeHTTP(w, req)
	}
}

func probe(ctx context.Context, ping func(context.Context) error, pipeline func(context.Context) (*jetstream.Pipeline, error)) *metrics.Registry {
	r := metrics.New("api")
	db := r.Gauge("scylla_up", "One if the Scylla system query succeeds.")
	js := r.Gauge("jetstream_up", "One if the JetStream pipeline snapshot succeeds.")
	var g sync.WaitGroup
	g.Go(func() {
		if ping(ctx) == nil {
			db.Set(1)
		}
	})
	p, err := pipeline(ctx)
	g.Wait()
	if err != nil {
		return r
	}
	js.Set(1)
	r.Gauge("history_pending_records", "Raw records waiting for delivery.").Set(float64(p.Pending))
	r.Gauge("history_ack_pending_records", "Delivered records waiting for ACK.").Set(float64(p.AckPending))
	r.Gauge("history_ack_floor", "Consumer ACK floor in raw stream sequence numbers.").Set(float64(p.AckFloor))
	r.Gauge("raw_headroom_bytes", "Remaining raw stream capacity before byte rejection.").Set(float64(p.RawHeadroomBytes))
	r.Gauge("quarantine_records", "Currently retained quarantine records.").Set(float64(p.Quarantined))
	if p.OldestPendingSeconds != nil {
		r.Gauge("history_oldest_pending_seconds", "Age of the oldest known outstanding retained record.").Set(*p.OldestPendingSeconds)
		r.Gauge("raw_headroom_seconds", "Remaining raw age budget of the oldest known outstanding record.").Set(*p.RawHeadroomSeconds)
	}
	return r
}
