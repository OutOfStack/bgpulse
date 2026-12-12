# HTTP API

`bgpulse api` serves read-only JSON over the history, gap and status tables, plus the history consumer's backlog. It binds to `127.0.0.1:8080` by default (`-listen`, env `BGPULSE_API_LISTEN`) and has no authentication or TLS, so it refuses any address outside the loopback interface. At startup it checks the schema, streams and consumer like the other roles, and refuses to start on drift.

```bash
go run ./cmd/bgpulse api
curl -s localhost:8080/v1/status
curl -s 'localhost:8080/v1/prefix/history?prefix=193.0.0.0/21&limit=10'
```

## Endpoints

| Endpoint | Parameters | Result |
|---|---|---|
| `GET /metrics` | | Prometheus text or negotiated exposition format, including independent dependency probes |
| `GET /health/live` | | `{"status":"ok"}` while the process runs |
| `GET /health/ready` | | 200 when NATS is connected and Scylla answers within 2 s, else 503 |
| `GET /v1/status` | | The collector's last lifecycle control, the `history-v1` backlog, raw stream fill and quarantine count |
| `GET /v1/prefix/history` | `prefix`, `from`, `to`, `limit`, `cursor` | Prefix events from every observer, newest first |
| `GET /v1/source/history` | `source`, `collector`, `from`, `to`, `limit`, `cursor` | Raw messages with their stored RIS frame, newest first |
| `GET /v1/gaps` | `source`, `collector`, `from`, `to` | Collector gaps that overlap the range |

- `prefix` is one exact CIDR. Host bits are masked, so `192.0.2.7/24` queries `192.0.2.0/24`. More-specific and covering prefixes are not searched.
- `source` defaults to `ris`, the only source captured, and `collector` to `rrc21`, the only collector. Any other value is rejected, and so is any parameter not listed for the endpoint.
- `from` and `to` are RFC 3339 times. They form the half-open range `[from, to)` at microsecond precision, compared with source event time. `to` defaults to now and may be at most 5 minutes ahead.
- For history, `from` defaults to 15 minutes before `to`, and the range may span at most 30 minutes, which is the history budget. For gaps, the default is 24 hours and the maximum is 30 days.
- `payload` is the stored frame as JSON. Whitespace between tokens is dropped but string escapes are kept, and `payload_sha256` hashes the stored bytes.
- `limit` takes 1 to 1,000 and defaults to 100. A history page also ends early when its raw payloads, or its prefix paths and attributes, would pass 3 MiB, which keeps the body under 4 MiB. It always holds at least one row.

### Order and pagination

History is ordered by event time, newest first, then by `event_id` or `message_id` in ascending order. When more rows exist, the response carries `next_cursor`. Pass it back as `cursor`, optionally with a new `limit`, and send no other parameter. The cursor holds the filters, the fixed range and the last row returned. It expires after 15 minutes.

Rows written late inside the range can be missed by a page sequence already past their position. Repeat the query to refresh; IDs are stable across repeats.

Cursors are unsigned base64 JSON. A modified cursor can only change the caller's own bounded query, and every field is revalidated. Cursor signing is required before the API is exposed beyond localhost.

### Pipeline status

`/v1/status` combines two independent reads. `sources` holds the most recently projected lifecycle control. `lifecycle_snapshot_age_seconds` measures time since that control was received, or `null` before the first projection. A quiet lifecycle can coexist with active traffic. Check the [ingest scrape](operations.md) for live health.

| Field under `history` | Meaning |
|---|---|
| `stream_created`, `ack_floor_stream_seq` | Raw stream creation time and the history consumer's contiguous ACK floor. Compare sequences only within one incarnation. ACKs include quarantine and expiry. |
| `pending`, `ack_pending` | Records awaiting delivery and delivered records awaiting ACK |
| `oldest_pending_seconds`, `raw_headroom_seconds` | Age of the oldest known outstanding retained record and time remaining until age expiry, floored at zero. Both are `null` if no such record can be located. |
| `raw_headroom_bytes` | Remaining configured raw stream bytes. An incoming record can exceed this before it reaches zero. Physical free disk may be lower. |

`/v1/status` returns 503 on a dependency error. The API's `/metrics` endpoint still reports separate probe results. It omits unavailable backlog measurements.

### Coverage

An empty page does not prove that nothing happened. Each history response includes a `coverage` block:

| Field | Meaning |
|---|---|
| `as_of` | When the response was built |
| `retained_from` | `as_of` minus 30 minutes. Rows with an earlier event time have expired |
| `unprojected_since` | Stream time of the oldest raw record `persist` has not acknowledged, or `null` when it has caught up. Rows received after that time may be missing |
| `gaps` | Collector interruptions overlapping the range. While a gap is open, `end` is `null`. A `start` of `null` means no boundary survived |

`/v1/gaps` returns each gap once, even though storage copies it into every UTC day it touches. A gap still open is also read from the status row, because no copy exists yet for days after its last control. Such a gap has an empty `reason`, since the status row keeps only the latest control's reason. `truncated: true` means one day held more than 1,000 gaps.

### Errors

```json
{"error": {"code": "invalid_argument", "message": "...", "request_id": "34c1...", "retryable": false}}
```

| Status | Code | When |
|---|---|---|
| 400 | `invalid_argument` | The query string does not parse, a parameter is malformed or out of bounds, or a cursor is combined with other filters |
| 400 | `invalid_cursor` | The cursor does not decode, belongs to the other endpoint, or fails validation |
| 410 | `cursor_expired` | The cursor is older than 15 minutes |
| 404 | `not_found` | Unknown endpoint, or a method other than GET |
| 503 | `unavailable` | Scylla or NATS failed or timed out. Retry later |

Every JSON response sets `X-Request-Id`, and the server logs failures under the same ID. Each request has 5 seconds, and each Scylla request 2 seconds.

## Bounds

A history request reads at most 7 five-minute buckets × 4 shards = 28 raw partitions, or 2 hourly prefix partitions, plus gap and status reads. A gap request reads at most 31 day partitions. Every request stays inside the 64-partition budget. Buckets are read newest first, and an older bucket is opened only when the newer ones cannot fill the page. Partitions are read in pages of at most 100 rows with no prefetch, so the history read runs one CQL query at a time. Coverage is read alongside it. Gap day partitions are read up to 8 at a time, next to the status row.
