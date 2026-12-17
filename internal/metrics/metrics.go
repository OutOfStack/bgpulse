// Package metrics gives each running role its own Prometheus registry.
package metrics

import (
	"github.com/outofstack/bgpulse/internal/event"
	"github.com/outofstack/bgpulse/internal/ris"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Registry registers only application metrics for one role.
type Registry struct {
	*prometheus.Registry
	promauto.Factory
}

// New fixes the pilot source and collector on every series.
func New(role string) *Registry {
	r := prometheus.NewRegistry()
	labels := prometheus.Labels{"role": role, "source": event.Source, "collector": ris.Collector}
	reg := prometheus.WrapRegistererWith(labels, r)
	return &Registry{r, promauto.With(prometheus.WrapRegistererWithPrefix("bgpulse_", reg))}
}

// Gauge registers an instantaneous value.
func (r *Registry) Gauge(name, help string) prometheus.Gauge {
	return r.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
}

// Counter registers a process-lifetime count.
func (r *Registry) Counter(name, help string) prometheus.Counter {
	return r.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
}

// Duration registers a latency histogram in seconds.
func (r *Registry) Duration(name, help string) prometheus.Histogram {
	return r.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: []float64{.0001, .0005, .001, .005, .01, .05, .1, .5, 1, 2, 5, 10, 30}})
}
