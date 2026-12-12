//go:build integration

package integration

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"github.com/outofstack/bgpulse/internal/api"
	"github.com/outofstack/bgpulse/internal/event"
	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/store"
)

// apiServer serves the API for e's namespace with a fixed clock.
func (e *env) apiServer(t *testing.T, now time.Time) *httptest.Server {
	t.Helper()
	s := &api.Server{Reader: store.NewReader(e.sess, e.ns), Input: e.input(t), Now: func() time.Time { return now },
		Log: slog.New(slog.NewTextHandler(t.Output(), nil))}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv
}

// get fetches base+path and decodes the JSON body into out, requiring status want.
func get(t *testing.T, base, path string, want int, out any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != want {
		t.Fatalf("GET %s: %s %s", path, resp.Status, b)
	}
	if err = json.Unmarshal(b, out); err != nil {
		t.Fatalf("GET %s: %v in %s", path, err, b)
	}
}

type page struct {
	Events []struct {
		EventID     string `json:"event_id"`
		EventTimeUS int64  `json:"event_time_us"`
	} `json:"events"`
	Messages []struct {
		MessageID   string `json:"message_id"`
		EventTimeUS int64  `json:"event_time_us"`
	} `json:"messages"`
	NextCursor string `json:"next_cursor"`
	Coverage   struct {
		RetainedFrom     time.Time   `json:"retained_from"`
		UnprojectedSince *time.Time  `json:"unprojected_since"`
		Gaps             []store.Gap `json:"gaps"`
	} `json:"coverage"`
}

// TestAPIHistory pages prefix and raw history across 5-minute buckets, an hour boundary, raw shards and equal event
// times, and checks every limit returns each row exactly once in history order.
func TestAPIHistory(t *testing.T) {
	e := newEnv(t)
	e.setup(t)
	hour := time.Date(2026, 11, 21, 11, 0, 0, 0, time.UTC)
	now := hour.Add(10 * time.Minute)
	h := store.NewHistory(e.sess, e.ns)
	h.Now = func() time.Time { return now }
	type row struct {
		id string
		us int64
	}
	offsets := []time.Duration{-12 * time.Minute, -7 * time.Minute, -7 * time.Minute, -7 * time.Minute,
		-time.Second, -time.Second, 0, 0, 0, 4 * time.Minute, 9 * time.Minute}
	raws, prefixes := make([]row, 0, len(offsets)), make([]row, 0, len(offsets))
	var payload []byte
	for i, at := range offsets {
		raw := update(fmt.Sprintf("api-%d", i), hour.Add(at), "192.0.2.0/24")
		m, err := event.Normalize(raw)
		if err != nil {
			t.Fatal(err)
		}
		if err = h.Write(t.Context(), m, raw); err != nil {
			t.Fatal(err)
		}
		raws = append(raws, row{m.MessageID, m.EventTimeUS})
		payload = raw
		for _, c := range m.Children {
			if c.Prefix.String() == "198.51.100.0/24" {
				prefixes = append(prefixes, row{c.EventID, m.EventTimeUS})
			}
		}
	}
	shards := map[int16]bool{}
	for _, r := range raws {
		shards[rawShard(r.id)] = true
	}
	if len(shards) < 2 {
		t.Fatal("fixtures use one raw shard")
	}
	order := func(a, b row) int { return cmp.Or(cmp.Compare(b.us, a.us), cmp.Compare(a.id, b.id)) }
	slices.SortFunc(raws, order)
	slices.SortFunc(prefixes, order)

	srv := e.apiServer(t, now)
	rng := "&from=" + url.QueryEscape(hour.Add(-15*time.Minute).Format(time.RFC3339)) +
		"&to=" + url.QueryEscape(now.Format(time.RFC3339))
	for _, tc := range []struct {
		endpoint, query string
		want            []row
	}{
		{"/v1/prefix/history", "prefix=198.51.100.7/24" + rng, prefixes},
		{"/v1/source/history", "collector=rrc21" + rng, raws},
	} {
		for _, limit := range []int{1, 2, 3, 1000} {
			var got []row
			path := tc.endpoint + "?" + tc.query + "&limit=" + strconv.Itoa(limit)
			for pages := 0; ; pages++ {
				if pages > len(tc.want) {
					t.Fatalf("%s: more pages than rows", path)
				}
				var p page
				get(t, srv.URL, path, http.StatusOK, &p)
				for _, ev := range p.Events {
					got = append(got, row{ev.EventID, ev.EventTimeUS})
				}
				for _, m := range p.Messages {
					got = append(got, row{m.MessageID, m.EventTimeUS})
				}
				if len(p.Events)+len(p.Messages) > limit {
					t.Fatalf("%s: page of %d rows", path, len(p.Events)+len(p.Messages))
				}
				if !p.Coverage.RetainedFrom.Equal(now.Add(-store.HistoryRetention)) || p.Coverage.UnprojectedSince != nil {
					t.Errorf("%s: coverage %+v", path, p.Coverage)
				}
				if p.NextCursor == "" {
					break
				}
				path = tc.endpoint + "?cursor=" + p.NextCursor + "&limit=" + strconv.Itoa(limit)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("%s limit %d:\n got %v\nwant %v", tc.endpoint, limit, got, tc.want)
			}
		}
	}

	// The payload budget ends a page early, but never before its first row.
	r := store.NewReader(e.sess, e.ns)
	budget := len(payload) + len(payload)/2
	msgs, next, err := r.SourceHistory(t.Context(), "ris", "rrc21", hour.Add(-15*time.Minute), now, nil, 100, budget)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || next == nil || *next != (store.Pos{TimeUS: msgs[0].EventTimeUS, ID: msgs[0].MessageID}) {
		t.Errorf("budget %d B: %d rows, next %v", budget, len(msgs), next)
	}
	if msgs, _, err = r.SourceHistory(t.Context(), "ris", "rrc21", hour.Add(-15*time.Minute), now, nil, 100, 1); err != nil || len(msgs) != 1 {
		t.Errorf("budget below one payload: %d rows, %v", len(msgs), err)
	}

	var fail struct {
		Error struct {
			Code      string `json:"code"`
			RequestID string `json:"request_id"`
			Retryable bool   `json:"retryable"`
		} `json:"error"`
	}
	get(t, srv.URL, "/v1/prefix/history?prefix=bad", http.StatusBadRequest, &fail)
	if fail.Error.Code != "invalid_argument" || fail.Error.RequestID == "" || fail.Error.Retryable {
		t.Errorf("bad request answered %+v", fail.Error)
	}
	get(t, srv.URL, "/v1/nope", http.StatusNotFound, &fail)
	if fail.Error.Code != "not_found" {
		t.Errorf("unknown endpoint answered %+v", fail.Error)
	}
}

// TestAPIGapsStatus reads gaps copied into several days, an open gap known only from the status row, and the
// history consumer backlog.
func TestAPIGapsStatus(t *testing.T) {
	e := newEnv(t)
	e.setup(t)
	ctx, now := t.Context(), time.Now().UTC().Truncate(time.Millisecond) // CQL timestamps hold milliseconds
	src := store.NewSources(e.sess, e.ns)
	created := now.Add(-time.Hour)

	// A closed gap with an unknown start is copied into all 31 retained days.
	r := &recorder{ns: e.ns, now: now.Add(-2 * time.Hour)}
	unknown := event.Gap{ID: "g-unknown", Reason: "restart"}
	closed := unknown
	closed.End = r.now
	// An open gap whose only control arrived an hour after it started, three days ago: its last day copy is always
	// before the queried range, so only the status row reports it.
	start := now.Add(-74 * time.Hour)
	r2 := &recorder{ns: e.ns, now: start.Add(time.Hour), ordinal: 2}
	open := event.Gap{ID: "g-open", Start: start, Reason: "source_error"}
	// A closed gap with a known start, for the millisecond bound.
	msStart := now.Add(-4 * time.Hour)
	r3 := &recorder{ns: e.ns, now: now.Add(-3 * time.Hour), ordinal: 4}
	ms := event.Gap{ID: "g-ms", Start: msStart, Reason: "read_timeout"}
	msClosed := ms
	msClosed.End = r3.now
	for seq, env := range []*event.Envelope{r.control("gap_open", unknown), r.control("gap_close", closed),
		r3.control("gap_open", ms), r3.control("gap_close", msClosed), r2.control("gap_open", open)} {
		if err := src.Apply(ctx, env, created, uint64(seq+1)); err != nil {
			t.Fatal(err)
		}
	}

	srv := e.apiServer(t, now)
	var gaps struct {
		Gaps []store.Gap `json:"gaps"`
	}
	q := func(from, to time.Time) string {
		return "/v1/gaps?from=" + url.QueryEscape(from.Format(time.RFC3339Nano)) + "&to=" + url.QueryEscape(to.Format(time.RFC3339Nano))
	}
	get(t, srv.URL, q(now.Add(-40*time.Hour), now), http.StatusOK, &gaps)
	byID := map[string]store.Gap{}
	for _, g := range gaps.Gaps {
		if _, dup := byID[g.ID]; dup {
			t.Errorf("gap %s listed twice", g.ID)
		}
		byID[g.ID] = g
	}
	if g := byID["g-unknown"]; len(gaps.Gaps) != 3 || g.Start != nil || g.End == nil || !g.End.Equal(closed.End) {
		t.Errorf("gaps %+v", gaps.Gaps)
	}
	if g := byID["g-open"]; g.Start == nil || !g.Start.Equal(start) || g.End != nil || g.Reason != "" {
		t.Errorf("open gap %+v", g)
	}
	get(t, srv.URL, q(now.Add(-time.Hour), now), http.StatusOK, &gaps)
	if len(gaps.Gaps) != 1 || gaps.Gaps[0].ID != "g-open" {
		t.Errorf("last hour: gaps %+v, want only the open gap", gaps.Gaps)
	}
	// A range ending half a millisecond after a gap starts still overlaps it.
	get(t, srv.URL, q(msStart.Add(-time.Hour), msStart.Add(500*time.Microsecond)), http.StatusOK, &gaps)
	if !slices.ContainsFunc(gaps.Gaps, func(g store.Gap) bool { return g.ID == "g-ms" }) {
		t.Errorf("range ending inside the start's millisecond: gaps %+v, want g-ms", gaps.Gaps)
	}

	var status struct {
		LifecycleAge *float64       `json:"lifecycle_snapshot_age_seconds"`
		Sources      []store.Status `json:"sources"`
		History      struct {
			StreamCreated    time.Time  `json:"stream_created"`
			Headroom         *float64   `json:"raw_headroom_seconds"`
			Bytes            uint64     `json:"raw_headroom_bytes"`
			Pending          uint64     `json:"pending"`
			UnprojectedSince *time.Time `json:"unprojected_since"`
		} `json:"history"`
	}
	get(t, srv.URL, "/v1/status", http.StatusOK, &status)
	if s := status.Sources[0]; s.Status != "gap_open" || s.ActiveGapID == nil || *s.ActiveGapID != "g-open" ||
		status.LifecycleAge == nil || *status.LifecycleAge != 73*3600 || status.History.StreamCreated.IsZero() || status.History.Headroom != nil || status.History.Pending != 0 || status.History.UnprojectedSince != nil {
		t.Errorf("status %+v, history %+v", s, status.History)
	}
	e.publish(t, r.data("api-backlog", update("api-backlog", now, "192.0.2.0/24")))
	get(t, srv.URL, "/v1/status", http.StatusOK, &status)
	if status.History.Headroom == nil || *status.History.Headroom <= 0 || status.History.Bytes == 0 || status.History.Pending != 1 || status.History.UnprojectedSince == nil {
		t.Errorf("after an unprojected record: history %+v", status.History)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"history_pending_records", "jetstream_up", "scylla_up"} {
		if !strings.Contains(string(body), "bgpulse_"+name+`{collector="rrc21",role="api",source="ris"} 1`+"\n") {
			t.Fatalf("missing %s in %s", name, body)
		}
	}
}

// frozenConsumer simulates reading consumer info just before the stream is replaced.
type frozenConsumer struct {
	natsjs.Consumer
	info *natsjs.ConsumerInfo
}

func (c frozenConsumer) Info(context.Context) (*natsjs.ConsumerInfo, error) { return c.info, nil }

func TestPipelineStreamRecreation(t *testing.T) {
	e := newEnv(t)
	e.setup(t)
	in := e.input(t)
	prior := in.CachedInfo()
	if err := e.js.DeleteStream(t.Context(), jetstream.RawStream(e.ns).Name); err != nil {
		t.Fatal(err)
	}
	if err := jetstream.Ensure(t.Context(), e.js, e.ns); err != nil {
		t.Fatal(err)
	}
	current := e.input(t).Created
	p, err := in.Pipeline(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if current.Equal(in.Created) || !p.StreamCreated.Equal(current) {
		t.Fatalf("reported %v, want recreated stream %v (startup %v)", p.StreamCreated, current, in.Created)
	}
	in.Consumer = frozenConsumer{in.Consumer, prior}
	if _, err = in.Pipeline(t.Context()); err == nil {
		t.Fatal("mixed the previous consumer with the new raw stream")
	}
}
