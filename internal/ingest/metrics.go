package ingest

import (
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics spans reconnects. Only a subscription acknowledgement sets connected.
type Metrics struct {
	retrying                                                                       prometheus.Gauge
	connected, blocked, queued, bytes, lastReceive, lastEvent, lastAck             prometheus.Gauge
	received, accepted, reconnects, gaps, lookupErrors, publishErrors, disconnects prometheus.Counter
	latency                                                                        prometheus.Histogram
}

// NewMetrics registers the live source and publisher metrics.
func NewMetrics(r *metrics.Registry) *Metrics {
	return &Metrics{
		retrying:      r.Gauge("ingest_broker_retrying", "One while an authoritative lookup or publish awaits a successful retry."),
		connected:     r.Gauge("ris_connected", "One while the RIS subscription is acknowledged."),
		blocked:       r.Gauge("ingest_backpressured", "One while the source reader waits for queue space."),
		queued:        r.Gauge("ingest_queue_records", "Records admitted to the byte budget awaiting PubAck, including in-flight."),
		bytes:         r.Gauge("ingest_queue_bytes", "Encoded bytes held against the queue budget."),
		lastReceive:   r.Gauge("ris_last_receive_timestamp_seconds", "Last RIS data receipt in Unix seconds, zero until first data."),
		lastEvent:     r.Gauge("ris_last_event_timestamp_seconds", "Last available RIS event time in Unix seconds, zero until known."),
		lastAck:       r.Gauge("ingest_last_puback_timestamp_seconds", "Last successful raw PubAck in Unix seconds, including controls."),
		received:      r.Counter("ris_messages_total", "RIS data messages received before envelope encoding."),
		accepted:      r.Counter("ingest_accepted_total", "Source messages accepted by JetStream, excluding controls."),
		reconnects:    r.Counter("ris_reconnects_total", "RIS connection attempts after the first."),
		gaps:          r.Counter("ris_gap_opens_total", "Gap opening controls generated, including startup."),
		lookupErrors:  r.Counter("ingest_lookup_errors_total", "Failed authoritative subject tail lookups."),
		publishErrors: r.Counter("ingest_publish_errors_total", "Publish attempts without a confirmed PubAck."),
		disconnects:   r.Counter("ris_disconnects_total", "RIS read sessions ending before local shutdown."),
		latency:       r.Duration("ingest_publish_duration_seconds", "Time per raw publish attempt including failures."),
	}
}
