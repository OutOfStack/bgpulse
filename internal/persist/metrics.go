package persist

import (
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics counts delivery attempts. A successful projection can still be redelivered.
type Metrics struct {
	redelivered, ackErrors, acked, expired, quarantined, quarantineErrors, projectionErrors, incompatible prometheus.Counter
	latency, age                                                                                          prometheus.Histogram
}

// NewMetrics registers history consumer metrics.
func NewMetrics(r *metrics.Registry) *Metrics {
	return &Metrics{
		redelivered:      r.Counter("persist_redeliveries_total", "Deliveries after the first attempt."),
		ackErrors:        r.Counter("persist_ack_errors_total", "Unconfirmed ACKs."),
		acked:            r.Counter("persist_acks_total", "Confirmed consumer ACKs including expired and quarantined records."),
		expired:          r.Counter("persist_expired_total", "Records expired before projection."),
		quarantined:      r.Counter("persist_quarantined_total", "Confirmed quarantine publishes including retries."),
		quarantineErrors: r.Counter("persist_quarantine_errors_total", "Failed quarantine publishes."),
		projectionErrors: r.Counter("persist_projection_errors_total", "Projection failures requiring redelivery."),
		incompatible:     r.Counter("persist_incompatible_total", "Incompatible records stopping the consumer."),
		latency:          r.Duration("persist_projection_duration_seconds", "Decode and required write time per delivery attempt."),
		age:              r.NewHistogram(prometheus.HistogramOpts{Name: "persist_projection_lag_seconds", Help: "Stream acceptance to successful projection, including retries.", Buckets: []float64{.01, .05, .1, .5, 1, 2, 5, 10, 30, 60, 300, 600, 1200}}),
	}
}
