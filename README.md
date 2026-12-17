# BGPulse

An Internet routing observatory. BGPulse ingests live BGP updates from public route collectors and reconstructs routing state for each observer. It then flags suspicious routing changes, such as unexpected origin ASNs and RPKI-invalid announcements.

## Why

BGP is how networks announce which IP prefixes they can reach. Routes change constantly. Links fail, providers change and policies shift, and sometimes there are misconfigurations or hijacks. Public collectors such as RIPE RIS and RouteViews publish what their peers see. BGPulse turns that stream into answers like these:

- What changed for this prefix, and which observers saw it?
- Which prefixes suddenly started originating from an unexpected ASN?
- Which networks are the noisiest, with the most route changes or withdrawals?
- Did one collector see a change before another?
- Which prefix/origin pairs fail RPKI validation?

It reports _observations from participating peers_, not the whole Internet, and flags _candidate_ anomalies, not confirmed hijacks.

## Try it

```bash
go run ./cmd/bgpulse watch -host rrc21
```

This streams live BGP UPDATEs from one RIPE RIS collector and prints each announcement (with its AS path and origin) and each withdrawal. Ctrl-C prints a summary.

To measure all message types from `rrc21`, run `go run ./cmd/bgpulse sample`. It samples for 30 minutes, resubscribes halfway through, and writes a JSON summary to stdout. Use `-duration 30s` for a quick check. See the [capture results and PubAck benchmark](docs/benchmarks/rrc21-sample.md).

## Develop

Needs Go (version in `go.mod`) and Docker or Podman with Compose. The dev stack runs Scylla with 2 CPUs and 4 GiB by default; on WSL2/Podman give the VM more than that, or set `SCYLLA_SMP` / `SCYLLA_MEMORY`.

| Target | What it does |
|---|---|
| `make build` / `make test` / `make lint` / `make vuln` | Build, unit tests with `-race`, golangci-lint, govulncheck |
| `make up` / `make down` | Start or stop pinned NATS and Scylla from `deploy/compose.yaml` (localhost ports, volumes kept) |
| `make setup` | Create the JetStream streams/consumer and apply CQL migrations; `make setup ARGS=-check` only verifies |
| `make test-integration` | Integration tests against the running stack |

For one all-types `rrc21` subscription, setup gives the raw stream a 20-minute maximum age and a 10 GiB cap, and the quarantine stream 7 days and 1 GiB. The RF=1 pilot budgets 30 minutes of queryable history. Check the host's free disk before sustained capture. [Capacity worksheet and upgrade notes](docs/benchmarks/dev-capacity.md)

After `make up` and `make setup`, run `go run ./cmd/bgpulse ingest` to capture `rrc21` to JetStream. Ingest only needs NATS after provisioning. Run one ingester for the subscription across all hosts. Ctrl-C stops the socket and gives pending records up to 30 seconds to receive a PubAck. [Capture and recovery](docs/architecture.md#durable-capture)

Run `go run ./cmd/bgpulse persist` alongside it to write the stream to Scylla history and source status. It ACKs a record only after its rows are written, quarantines records it can never project, and retries the rest. Stopping it is safe: unacknowledged records are redelivered. [History consumer](docs/architecture.md#history-consumer)

Run `go run ./cmd/bgpulse api` to query the last 30 minutes on `127.0.0.1:8080`. `/v1/status` reports the last stored collector control and persist lag. `/v1/prefix/history?prefix=...` and `/v1/source/history` return paginated history, and `/v1/gaps` lists capture interruptions. [API reference](docs/api.md)

Each live role exposes Prometheus metrics on loopback. Check `/metrics` on port 8081 for live RIS and PubAck activity, 8082 for projection and retry outcomes, and 8080 for request metrics, dependency checks and backlog. See the [local incident runbook and alert rules](docs/operations.md).

To replay a checked-in fixture into an isolated run, provision it with `go run ./cmd/bgpulse setup -namespace replay_r1`, then run `go run ./cmd/bgpulse replay -namespace replay_r1 testdata/ris/rrc21-replay.jsonl`. Replay publishes the frames, projects them with the history consumer and prints a JSON manifest: input digest, expected row counts and a digest of the rows read back. It refuses any namespace that is not `replay_<run>`, and replaying the same run gives the same history. [Fixture replay](docs/architecture.md#fixture-replay)

## How

See [current architecture and data flow](docs/architecture.md) for the implemented `watch`, `sample`, `setup`, `ingest`, `persist`, `api` and `replay` paths. The pipeline below shows the target architecture.

```
RIPE RIS Live ─▶ ingest ─▶ NATS JetStream ─▶ persist ─▶ ScyllaDB ─▶ HTTP API
 (RouteViews)               (durable buffer)  state          (history,
                                               analytics       state,
                                               RPKI            aggregates)
```

- **Go**, a single binary with subcommands (`setup`, `ingest`, `persist`, `state`, `api`, `replay`).
- **NATS JetStream** is the durable boundary: a message counts as accepted once JetStream has stored it, and consumers replay from there.
- **ScyllaDB** holds query-specific tables: time-bucketed raw history, per-prefix history, per-observer route state and windowed aggregates.
- At-least-once processing with deterministic IDs and idempotent writes. No exactly-once claims.
- Historical MRT archives are used for state bootstrap and for replay benchmarks (1k → 50k events/s).

## Roadmap

1. **Ingestion and history:** RIS Live → JetStream → Scylla, plus prefix history, gap tracking and a status API.
2. **Routing state:** per-observer RIB from MRT snapshots and live updates, with honest coverage labels.
3. **Analytics:** windowed churn and top lists, RPKI validation, a second collector or RouteViews, and candidate incidents.
4. **Performance and reliability:** replay benchmarks, an HA profile, and backup/restore.
