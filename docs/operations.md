# Local pipeline incidents

Run `ingest`, `persist` and `api` in separate terminals after [setup](../README.md#develop). Each writes JSON logs to stderr. Keep their HTTP listeners on loopback. A failed scrape means the process or endpoint is unavailable. Check its startup logs and address first.

| Role | Prometheus endpoint | Override |
|---|---|---|
| ingest | http://127.0.0.1:8081/metrics | `-metrics-listen` or `BGPULSE_INGEST_METRICS_LISTEN` |
| persist | http://127.0.0.1:8082/metrics | `-metrics-listen` or `BGPULSE_PERSIST_METRICS_LISTEN` |
| api | http://127.0.0.1:8080/metrics | API listener, `-listen` or `BGPULSE_API_LISTEN` |

## Triage

```sh
curl -sS http://127.0.0.1:8081/metrics
curl -sS http://127.0.0.1:8082/metrics
curl -sS http://127.0.0.1:8080/metrics
curl -sS http://127.0.0.1:8080/v1/status
curl -sS http://127.0.0.1:8080/v1/gaps
```

Compare two samples at least 15 seconds apart. Counters reset on restart. Record the UTC interval, role, collector, connection epoch and affected stream sequences from logs. Keep raw records and credentials private.

| What you see | Next check |
|---|---|
| `bgpulse_ris_connected 0` with `bgpulse_ingest_broker_retrying 0` | Check the subscription, DNS, TLS and RIS reachability. |
| `bgpulse_ris_connected` toggles while `bgpulse_ris_messages_total` stays flat | RIS acknowledges the subscription but sends no data. Check the collector's status upstream. |
| `bgpulse_ingest_broker_retrying 1`, rising `bgpulse_ingest_publish_errors_total` or `bgpulse_ingest_lookup_errors_total`, or growing queue bytes | Check the subject lookup and PubAck errors, NATS availability and capacity. |
| Receipts and PubAcks advance while `bgpulse_history_oldest_pending_seconds` grows | Check persist, Scylla and the ACK floor. |
| Status returns 503 | Read `bgpulse_jetstream_up` and `bgpulse_scylla_up` separately on the API scrape. A successful system query alone cannot prove application writes work. |

### RIS disconnect

Inspect the ingest log for the disconnect reason. Allow its backoff to reconnect and verify one ingester owns the subscription. Confirm `bgpulse_ris_connected` returns to 1, then check that `bgpulse_ris_messages_total` and `bgpulse_ingest_accepted_total` advance. Acknowledging a subscription alone does not close a gap. Check the gap end after resumed data reaches persistence. Keep the missing interval unresolved unless reconciled.

### NATS unavailable or full

Check `curl -sS http://127.0.0.1:8222/healthz?js-enabled-only=true`, the NATS logs, disk space on the volume host, and `history.raw_headroom_bytes` when status is available. The 10 GiB cap rejects new messages. The 20-minute timer can expire older messages independently. A prolonged block can disconnect RIS. Restore connectivity or expand approved storage. If capacity cannot be recovered, stop intake gracefully and record the uncertain pre-PubAck interval. Preserve volumes and the consumer. Verify retries clear, the queue drains and the last PubAck advances.

### Scylla unavailable or persist stalled

Check the persist logs for projection or ACK errors. When `bgpulse_jetstream_up` is 1, monitor `bgpulse_raw_headroom_seconds` on the API scrape while restoring Scylla. An absent age gauge means JetStream could not locate an outstanding retained record. Check pending and ACK-pending counts to distinguish a drained consumer from an unknown age. Leave the durable consumer intact so retries can finish. If persist exited, run `make setup ARGS=-check` and restart the compatible worker. Verify the ACK floor advances within the same stream, pending and ACK-pending drain, and a known recent record can be read back. Check for expiry and quarantine before declaring coverage complete.

### Quarantine or unsupported schema

Correlate the raw sequence, category and build with the quarantine headers. A failed quarantine publish leaves the original pending. Restore quarantine capacity before retrying. An incompatible record stops persist and requires a compatible binary. Reproduce parser fixes with a fixture and [isolated replay](architecture.md#fixture-replay) before planning repair. Never manually ACK past the record.

### Retention exceeded

Record the last confirmed ACK floor, stream creation time and surviving range. If the oldest record disappeared, mark the uncertain interval incomplete even if pending is now zero. Check expiry logs, retained gaps and any independent capture. Reconcile available input in an isolated namespace and document unrecoverable intervals. A stream recreation resets sequence numbers.

## Optional local alerts

For Prometheus running on the same host, merge the following into its configuration and adjust the rules path relative to the config file. The [pilot rules](../deploy/monitoring/alerts.yml) include a two-minute limit without RIS data, five-minute persistence failures and a warning halfway through the oldest pending record's time budget. Adjust thresholds in that file. Check it with `promtool check rules deploy/monitoring/alerts.yml`. From `deploy/monitoring`, run `promtool test rules alerts_test.yml` to simulate failures and recovery.

```yaml
rule_files:
  - deploy/monitoring/alerts.yml
scrape_configs:
  - job_name: bgpulse
    scrape_interval: 15s
    static_configs:
      - targets: ["127.0.0.1:8080", "127.0.0.1:8081", "127.0.0.1:8082"]
```

These rules require an external Prometheus process. The development stack does not install a monitoring server or send notifications.
