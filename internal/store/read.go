package store

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"time"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

// gapLimit bounds the gap rows read from one day partition.
const gapLimit = 1000

// gapReaders bounds the day partitions one gap read queries at once.
const gapReaders = 8

// readPage caps the CQL page size of each partition iterator.
const readPage = 100

// Pos is a position in history order: event time descending, then ID ascending. IDs are unique per table, so the last
// returned position resumes every partition.
type Pos struct {
	TimeUS int64  `json:"t"`
	ID     string `json:"id"`
}

// before reports whether p comes before q in history order.
func (p Pos) before(q Pos) bool {
	return p.TimeUS > q.TimeUS || p.TimeUS == q.TimeUS && p.ID < q.ID
}

// PrefixEvent is one prefix_events_v1 row.
type PrefixEvent struct {
	EventTimeUS      int64          `json:"event_time_us"`
	EventID          string         `json:"event_id"`
	MessageID        string         `json:"message_id"`
	ChildOrdinal     int            `json:"child_ordinal"`
	Source           string         `json:"source"`
	Collector        string         `json:"collector"`
	ObserverID       string         `json:"observer_id"`
	PeerIP           string         `json:"peer_ip"`
	PeerASN          int64          `json:"peer_asn"`
	Action           string         `json:"action"`
	NextHop          *string        `json:"next_hop,omitempty"`
	Path             jsontext.Value `json:"path,omitzero"`
	OriginASN        *int64         `json:"origin_asn,omitempty"`
	OriginResolution *string        `json:"origin_resolution,omitempty"`
	Attributes       jsontext.Value `json:"attributes,omitzero"`
}

// RawMessage is one raw_messages_v1 row. Payload is the stored RIS frame; PayloadSHA256 hashes those bytes.
type RawMessage struct {
	EventTimeUS     int64          `json:"event_time_us"`
	MessageID       string         `json:"message_id"`
	SourceMessageID string         `json:"source_message_id"`
	ObserverID      string         `json:"observer_id"`
	MessageType     string         `json:"message_type"`
	PayloadSHA256   string         `json:"payload_sha256"`
	Payload         jsontext.Value `json:"payload"`
}

// Gap is one collector interruption. A nil Start means no boundary survived; a nil End means it is still open.
type Gap struct {
	ID       string     `json:"id"`
	Start    *time.Time `json:"start"`
	End      *time.Time `json:"end"`
	Reason   string     `json:"reason"`
	Resolved bool       `json:"resolved"`
}

// Status is a collector's source_status_v1 row. Status is "unknown" before persist has projected any control.
type Status struct {
	Source             string     `json:"source"`
	Collector          string     `json:"collector"`
	Status             string     `json:"status"`
	Reason             string     `json:"reason,omitempty"`
	ConnectionEpoch    string     `json:"connection_epoch,omitempty"`
	SubscriptionHash   string     `json:"subscription_sha256,omitempty"`
	LastReceivedAt     *time.Time `json:"last_received_at"`
	LastAcceptedAt     *time.Time `json:"last_accepted_at"`
	LastEventTimeUS    *int64     `json:"last_event_time_us"`
	ActiveGapID        *string    `json:"active_gap_id"`
	ActiveGapStartedAt *time.Time `json:"active_gap_started_at"`
	UpdatedAt          *time.Time `json:"updated_at"`
}

// Reader runs the bounded read queries of one namespace. It never writes.
type Reader struct {
	sess                      *gocql.Session
	prefix, raw, gaps, status string
}

// NewReader returns the reader for namespace ns.
func NewReader(s *gocql.Session, ns string) *Reader {
	ks := Keyspace(ns)
	return &Reader{
		sess: s,
		prefix: `SELECT event_time_us, event_id, message_id, child_ordinal, source, collector, observer_id, peer_ip,
			peer_asn, action, next_hop, path_json, origin_asn, origin_resolution, attributes_json FROM ` + ks +
			`.prefix_events_v1 WHERE prefix = ? AND bucket_start = ? AND shard = 0 AND event_time_us >= ? AND event_time_us <= ?`,
		raw: `SELECT event_time_us, message_id, source_message_id, observer_id, message_type, payload_hash, payload FROM ` +
			ks + `.raw_messages_v1 WHERE source = ? AND collector = ? AND bucket_start = ? AND shard = ?
			AND event_time_us >= ? AND event_time_us <= ?`,
		gaps: `SELECT gap_id, started_at, ended_at, reason, resolved FROM ` + ks +
			`.source_gaps_v1 WHERE source = ? AND collector = ? AND day = ? AND started_at < ? LIMIT ?`,
		status: `SELECT status, reason, connection_epoch, subscription_hash, last_received_at, last_accepted_at,
			last_event_time_us, active_gap_id, active_gap_started_at, updated_at FROM ` + ks +
			`.source_status_v1 WHERE source = ? AND collector = ?`,
	}
}

// PrefixHistory returns events of canonical prefix p with event time in [from, to), in history order, starting after
// `after` when it is set. A page ends at limit rows or before its paths and attributes would exceed maxBytes, but
// always holds at least one row. next is the position to resume from, nil when no events remain.
func (r *Reader) PrefixHistory(ctx context.Context, p string, from, to time.Time, after *Pos, limit, maxBytes int) (
	events []PrefixEvent, next *Pos, err error,
) {
	return read(from, to, after, prefixBucket, limit, func(b time.Time, lo, hi int64) []*gocql.Iter {
		return []*gocql.Iter{r.iter(ctx, limit, r.prefix, p, b, lo, hi)}
	}, scanPrefix, budget(maxBytes, func(e PrefixEvent) int { return len(e.Path) + len(e.Attributes) }))
}

// SourceHistory returns raw messages of one collector with event time in [from, to), in history order, starting after
// `after` when it is set. A page ends at limit rows or before its payloads would exceed maxBytes, but always holds at
// least one row. next is the position to resume from, nil when no messages remain.
func (r *Reader) SourceHistory(ctx context.Context, source, collector string, from, to time.Time, after *Pos,
	limit, maxBytes int,
) (msgs []RawMessage, next *Pos, err error) {
	return read(from, to, after, rawBucket, limit, func(b time.Time, lo, hi int64) []*gocql.Iter {
		its := make([]*gocql.Iter, rawShards)
		for shard := range its {
			// Rows spread evenly over the shards; a fuller shard just loads its next page.
			its[shard] = r.iter(ctx, limit/rawShards+1, r.raw, source, collector, b, int16(shard), lo, hi)
		}
		return its
	}, scanRaw, budget(maxBytes, func(m RawMessage) int { return len(m.Payload) }))
}

// budget reports a page full before the sizes of its rows would exceed maxBytes, keeping at least one row.
func budget[T any](maxBytes int, size func(T) int) func(T) bool {
	used := 0
	return func(row T) bool {
		n := size(row)
		if used > 0 && used+n > maxBytes {
			return true
		}
		used += n
		return false
	}
}

// iter opens one partition read. Without prefetch, a page loads only when the merge reaches it, so a history read runs
// one query at a time and reads few rows past the ones it returns.
func (r *Reader) iter(ctx context.Context, limit int, q string, args ...any) *gocql.Iter {
	return r.sess.Query(q, args...).WithContext(ctx).PageSize(min(limit+1, readPage)).Prefetch(0).Iter()
}

func scanPrefix(it *gocql.Iter) (e PrefixEvent, pos Pos, ok bool) {
	var path, attrs *string
	ok = it.Scan(&e.EventTimeUS, &e.EventID, &e.MessageID, &e.ChildOrdinal, &e.Source, &e.Collector,
		&e.ObserverID, &e.PeerIP, &e.PeerASN, &e.Action, &e.NextHop, &path, &e.OriginASN, &e.OriginResolution, &attrs)
	if path != nil {
		e.Path = jsontext.Value(*path)
	}
	if attrs != nil {
		e.Attributes = jsontext.Value(*attrs)
	}
	return e, Pos{e.EventTimeUS, e.EventID}, ok
}

func scanRaw(it *gocql.Iter) (m RawMessage, pos Pos, ok bool) {
	var payload []byte
	ok = it.Scan(&m.EventTimeUS, &m.MessageID, &m.SourceMessageID, &m.ObserverID, &m.MessageType,
		&m.PayloadSHA256, &payload)
	m.Payload = payload
	return m, Pos{m.EventTimeUS, m.MessageID}, ok
}

// read pages through the time buckets of [from, to) newest first. Buckets do not overlap in time, so the partitions of
// an older bucket are opened only once the newer ones run dry. open returns a bucket's partitions read over the
// inclusive event-time range [lo, hi] in µs.
func read[T any](from, to time.Time, after *Pos, width time.Duration, limit int,
	open func(bucket time.Time, lo, hi int64) []*gocql.Iter, scan func(*gocql.Iter) (T, Pos, bool), full func(T) bool,
) (rows []T, next *Pos, err error) {
	lo, hi := from.UnixMicro(), to.UnixMicro()-1
	if after != nil {
		hi = min(hi, after.TimeUS)
	}
	var last Pos
	for b := time.UnixMicro(hi).UTC().Truncate(width); b.Add(width).UnixMicro() > lo; b = b.Add(-width) {
		var more bool
		if rows, last, more, err = merge(open(b, lo, hi), after, limit, rows, last, scan, full); err != nil {
			return nil, nil, err
		}
		if more {
			return rows, &last, nil
		}
	}
	return rows, nil, nil
}

// merge appends rows from the partition iterators in history order, skipping rows up to and including `after`, until
// rows holds limit or full reports that the next row does not fit. It advances last to the position of the last
// appended row, and more reports that a row was left unread. It closes every iterator.
func merge[T any](its []*gocql.Iter, after *Pos, limit int, rows []T, last Pos, scan func(*gocql.Iter) (T, Pos, bool),
	full func(T) bool,
) (_ []T, _ Pos, more bool, err error) {
	type head struct {
		row T
		pos Pos
		ok  bool
	}
	heads := make([]head, len(its))
	next := func(i int) {
		h := &heads[i]
		for {
			h.row, h.pos, h.ok = scan(its[i])
			// Rows at the cursor's time are re-read because CQL cannot resume inside a mixed-order clustering key.
			if !h.ok || after == nil || after.before(h.pos) {
				return
			}
		}
	}
	for i := range heads {
		next(i)
	}
	for {
		best := -1
		for i, h := range heads {
			if h.ok && (best < 0 || h.pos.before(heads[best].pos)) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		if len(rows) == limit || full != nil && full(heads[best].row) {
			more = true
			break
		}
		rows, last = append(rows, heads[best].row), heads[best].pos
		next(best)
	}
	for _, it := range its {
		err = errors.Join(err, it.Close())
	}
	return rows, last, more, err
}

// Gaps returns the collector gaps that overlap [from, to), at most gapLimit per UTC day. A gap copied into several
// days appears once, preferring a closed copy. The status row adds an open gap whose later days hold no copy yet.
// truncated reports that a day partition reached gapLimit.
func (r *Reader) Gaps(ctx context.Context, source, collector string, from, to time.Time) (
	gaps []Gap, truncated bool, err error,
) {
	byID := map[string]int{}
	add := func(g Gap) {
		if g.End != nil && !g.End.After(from) {
			return
		}
		if i, ok := byID[g.ID]; !ok {
			byID[g.ID] = len(gaps)
			gaps = append(gaps, g)
		} else if gaps[i].End == nil && g.End != nil {
			gaps[i] = g
		}
	}
	// CQL timestamps hold milliseconds and the driver truncates, so round the exclusive bound up to keep a gap that
	// starts inside to's last millisecond.
	before := to.Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond)
	first, last := from.UTC().Truncate(day), to.Add(-time.Microsecond).UTC().Truncate(day)
	days := make([]struct {
		gaps []Gap
		full bool
	}, last.Sub(first)/day+1)
	var st *Status
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(gapReaders)
	g.Go(func() (err error) { // first, so it does not queue behind the day reads
		st, err = r.Status(ctx, source, collector)
		return err
	})
	for i := range days {
		g.Go(func() (err error) {
			days[i].gaps, days[i].full, err = r.gapDay(ctx, source, collector, first.Add(time.Duration(i)*day), before)
			return err
		})
	}
	if err = g.Wait(); err != nil {
		return nil, false, err
	}
	// Merge in day order, so the result and the closed-copy preference match a sequential read.
	for _, d := range days {
		for _, gap := range d.gaps {
			add(gap)
		}
		truncated = truncated || d.full
	}
	if st.ActiveGapID != nil && (st.ActiveGapStartedAt == nil || st.ActiveGapStartedAt.Before(to)) {
		// The status row keeps the latest control's reason, not the gap's, so the reason stays unknown here.
		add(Gap{ID: *st.ActiveGapID, Start: st.ActiveGapStartedAt})
	}
	return gaps, truncated, nil
}

// gapDay returns up to gapLimit gaps of one day partition that start before `before`. truncated reports that more
// remain.
func (r *Reader) gapDay(ctx context.Context, source, collector string, d, before time.Time) (
	gaps []Gap, truncated bool, err error,
) {
	// One row past the limit tells a full day from a truncated one.
	it := r.sess.Query(r.gaps, source, collector, d, before, gapLimit+1).WithContext(ctx).Iter()
	for {
		var g Gap
		var start time.Time
		if !it.Scan(&g.ID, &start, &g.End, &g.Reason, &g.Resolved) {
			break
		}
		if len(gaps) == gapLimit {
			truncated = true
			break
		}
		if !start.Equal(unknownGapStart) {
			start = start.UTC()
			g.Start = &start
		}
		gaps = append(gaps, g)
	}
	return gaps, truncated, it.Close()
}

// Ping checks that Scylla answers.
func (r *Reader) Ping(ctx context.Context) error {
	return r.sess.Query("SELECT release_version FROM system.local").WithContext(ctx).Exec()
}

// Status returns the collector's status row.
func (r *Reader) Status(ctx context.Context, source, collector string) (*Status, error) {
	s := &Status{Source: source, Collector: collector}
	err := r.sess.Query(r.status, source, collector).WithContext(ctx).Scan(&s.Status, &s.Reason, &s.ConnectionEpoch,
		&s.SubscriptionHash, &s.LastReceivedAt, &s.LastAcceptedAt, &s.LastEventTimeUS, &s.ActiveGapID,
		&s.ActiveGapStartedAt, &s.UpdatedAt)
	if errors.Is(err, gocql.ErrNotFound) {
		s.Status = "unknown"
		return s, nil
	}
	return s, err
}
