// Package api serves the read-only HTTP JSON API over history, gaps and pipeline status.
package api

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/outofstack/bgpulse/internal/event"
	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/ris"
	"github.com/outofstack/bgpulse/internal/store"
	"golang.org/x/sync/errgroup"
)

// Request bounds. Capping spans at the store retentions keeps a request inside 64 partitions; the store's
// TestPartitionBudget checks that against its partition layout.
const (
	historyDefault = 15 * time.Minute
	historyMax     = store.HistoryRetention
	gapsDefault    = 24 * time.Hour
	gapsMax        = store.GapRetention
	defaultLimit   = 100
	maxLimit       = 1000
	// rowBudget caps the variable-size row fields (raw payloads, paths and attributes) of one page. The rest of the
	// 4 MiB body cap holds the fixed fields of up to maxLimit rows. One RIS frame is at most 1 MiB.
	rowBudget      = 3 << 20
	cursorTTL      = 15 * time.Minute
	requestTimeout = 5 * time.Second
)

const source = event.Source

const (
	kindPrefix = "prefix"
	kindSource = "source"
)

// Server answers API requests. It only reads.
type Server struct {
	Reader *store.Reader
	Input  *jetstream.Input
	Ready  func(context.Context) error // dependency check for /health/ready
	Log    *slog.Logger
	Now    func() time.Time
}

// Handler routes the API endpoints.
func (s *Server) Handler() http.Handler {
	return s.handler(newRequestMetrics())
}

func (s *Server) handler(m *requestMetrics) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", s.scrape(m.registry))
	ok := map[string]string{"status": "ok"}
	mux.HandleFunc("GET /health/live", s.handle(m, func(*http.Request) (any, error) { return ok, nil }))
	mux.HandleFunc("GET /health/ready", s.handle(m, func(r *http.Request) (any, error) { return ok, s.Ready(r.Context()) }))
	mux.HandleFunc("GET /v1/status", s.handle(m, s.status))
	mux.HandleFunc("GET /v1/gaps", s.handle(m, s.gaps))
	mux.HandleFunc("GET /v1/prefix/history", s.handle(m, s.prefixHistory))
	mux.HandleFunc("GET /v1/source/history", s.handle(m, s.sourceHistory))
	mux.HandleFunc("/", s.handle(m, func(*http.Request) (any, error) {
		return nil, &apiError{http.StatusNotFound, "not_found", "unknown endpoint or method"}
	}))
	return mux
}

// apiError is a client-visible failure. Any other error is reported as a retryable 503.
type apiError struct {
	status    int
	code, msg string
}

func (e *apiError) Error() string { return e.code + ": " + e.msg }

func badRequest(format string, a ...any) error {
	return &apiError{http.StatusBadRequest, "invalid_argument", fmt.Sprintf(format, a...)}
}

func (s *Server) handle(m *requestMetrics, f func(*http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		b := make([]byte, 8)
		_, _ = rand.Read(b)
		id := hex.EncodeToString(b)
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		status := http.StatusOK
		outcome := "ok"
		body, err := f(r.WithContext(ctx))
		var out []byte
		if err == nil {
			out, err = json.Marshal(body, jsontext.PreserveRawStrings(true)) // keep escapes in stored RIS frames
		}
		if err != nil {
			ae, ok := errors.AsType[*apiError](err)
			if !ok {
				s.Log.Error("request failed", "request_id", id, "route", r.Pattern, "err", err)
				ae = &apiError{http.StatusServiceUnavailable, "unavailable", "a dependency is unavailable"}
			}
			status = ae.status
			outcome = ae.code
			out, _ = json.Marshal(map[string]any{"error": map[string]any{
				"code": ae.code, "message": ae.msg, "request_id": id, "retryable": status == http.StatusServiceUnavailable,
			}})
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", id)
		w.WriteHeader(status)
		n, _ := w.Write(out)
		m.observe(r.Pattern, outcome, n, time.Since(start))
	}
}

type coverage struct {
	AsOf             time.Time   `json:"as_of"`
	RetainedFrom     time.Time   `json:"retained_from"`
	UnprojectedSince *time.Time  `json:"unprojected_since"`
	Gaps             []store.Gap `json:"gaps"`
	GapsTruncated    bool        `json:"gaps_truncated,omitzero"`
}

func (s *Server) status(r *http.Request) (any, error) {
	var st *store.Status
	var p *jetstream.Pipeline
	g, ctx := errgroup.WithContext(r.Context())
	g.Go(func() (err error) {
		st, err = s.Reader.Status(ctx, source, ris.Collector)
		return err
	})
	g.Go(func() (err error) {
		p, err = s.Input.Pipeline(ctx)
		return err
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}
	now := s.Now().UTC()
	var age *float64
	if st.UpdatedAt != nil {
		seconds := max(0, now.Sub(*st.UpdatedAt).Seconds())
		age = &seconds
	}
	return struct {
		LifecycleAge     *float64            `json:"lifecycle_snapshot_age_seconds"`
		AsOf             time.Time           `json:"as_of"`
		Sources          []*store.Status     `json:"sources"`
		History          *jetstream.Pipeline `json:"history"`
		HistoryRetention string              `json:"history_retention"`
	}{age, now, []*store.Status{st}, p, store.HistoryRetention.String()}, nil
}

func (s *Server) gaps(r *http.Request) (any, error) {
	now := s.Now().UTC()
	v, err := query(r, "gaps")
	if err != nil {
		return nil, err
	}
	collector, err := parseKey(kindSource, v.Get("collector"))
	if err != nil {
		return nil, err
	}
	from, to, err := parseRange(v, now, gapsDefault, gapsMax)
	if err != nil {
		return nil, err
	}
	gaps, truncated, err := s.Reader.Gaps(r.Context(), source, collector, from, to)
	if err != nil {
		return nil, err
	}
	return struct {
		Source    string      `json:"source"`
		Collector string      `json:"collector"`
		From      time.Time   `json:"from"`
		To        time.Time   `json:"to"`
		AsOf      time.Time   `json:"as_of"`
		Gaps      []store.Gap `json:"gaps"`
		Truncated bool        `json:"truncated,omitzero"`
	}{source, collector, from, to, now, gaps, truncated}, nil
}

func (s *Server) prefixHistory(r *http.Request) (any, error) {
	var events []store.PrefixEvent
	p, err := s.history(r, kindPrefix, func(ctx context.Context, q *cursor, limit int) (next *store.Pos, err error) {
		events, next, err = s.Reader.PrefixHistory(ctx, q.Key, q.From, q.To, q.After, limit, rowBudget)
		return next, err
	})
	if err != nil {
		return nil, err
	}
	return struct {
		Prefix string              `json:"prefix"`
		Events []store.PrefixEvent `json:"events"`
		*historyPage
	}{p.key, events, p}, nil
}

func (s *Server) sourceHistory(r *http.Request) (any, error) {
	var msgs []store.RawMessage
	p, err := s.history(r, kindSource, func(ctx context.Context, q *cursor, limit int) (next *store.Pos, err error) {
		msgs, next, err = s.Reader.SourceHistory(ctx, source, q.Key, q.From, q.To, q.After, limit, rowBudget)
		return next, err
	})
	if err != nil {
		return nil, err
	}
	return struct {
		Source    string             `json:"source"`
		Collector string             `json:"collector"`
		Messages  []store.RawMessage `json:"messages"`
		*historyPage
	}{source, p.key, msgs, p}, nil
}

// historyPage holds the response fields both history endpoints share.
type historyPage struct {
	From       time.Time `json:"from"`
	To         time.Time `json:"to"`
	NextCursor string    `json:"next_cursor,omitzero"`
	Coverage   *coverage `json:"coverage"`
	key        string    // canonical prefix or collector
}

// history parses a history request of kind, lets read fetch its rows, and adds the next cursor and coverage.
func (s *Server) history(r *http.Request, kind string,
	read func(ctx context.Context, q *cursor, limit int) (*store.Pos, error),
) (*historyPage, error) {
	now := s.Now().UTC()
	v, err := query(r, kind)
	if err != nil {
		return nil, err
	}
	q, limit, err := parseHistory(v, kind, now)
	if err != nil {
		return nil, err
	}
	// Coverage explains what the page may be missing: expired rows, records persist has not projected yet, and
	// collector gaps. It is read alongside the page.
	c := &coverage{AsOf: now, RetainedFrom: now.Add(-store.HistoryRetention)}
	p := &historyPage{From: q.From, To: q.To, Coverage: c, key: q.Key}
	var next *store.Pos
	g, ctx := errgroup.WithContext(r.Context())
	g.Go(func() (err error) {
		next, err = read(ctx, q, limit)
		return err
	})
	g.Go(func() (err error) {
		c.UnprojectedSince, err = s.Input.UnprojectedSince(ctx)
		return err
	})
	g.Go(func() (err error) {
		c.Gaps, c.GapsTruncated, err = s.Reader.Gaps(ctx, source, ris.Collector, q.From, q.To)
		return err
	})
	if err = g.Wait(); err != nil {
		return nil, err
	}
	if next != nil {
		p.NextCursor = q.next(*next, now)
	}
	return p, nil
}

// cursor is a self-contained history query position. A request with a cursor takes every filter from it, so a
// cursor cannot be combined with different filters. It is unsigned: the API binds to localhost only.
type cursor struct {
	V     int        `json:"v"`
	Kind  string     `json:"kind"`
	Key   string     `json:"key"` // canonical prefix or collector
	From  time.Time  `json:"from"`
	To    time.Time  `json:"to"`
	After *store.Pos `json:"after"`
	Exp   time.Time  `json:"exp"`
}

func (c *cursor) next(after store.Pos, now time.Time) string {
	n := *c
	n.V, n.After, n.Exp = 1, &after, now.Add(cursorTTL)
	b, _ := json.Marshal(&n) // cannot fail: plain fields
	return base64.RawURLEncoding.EncodeToString(b)
}

// params lists the query parameters of each endpoint.
//
//nolint:goconst // parameter names read best as the literals the handlers look up
var params = map[string][]string{
	kindPrefix: {"prefix", "from", "to", "limit", "cursor"},
	kindSource: {"source", "collector", "from", "to", "limit", "cursor"},
	"gaps":     {"source", "collector", "from", "to"},
}

// query parses the request's query string for endpoint. Undecodable pairs, which URL.Query drops, and unknown
// parameters fail rather than silently widen a request, for example to a first page when the cursor is malformed or
// to the default range when from is misspelled. source may only name the captured source.
func query(r *http.Request, endpoint string) (url.Values, error) {
	v, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, badRequest("query string: %v", err)
	}
	for k := range v {
		if !slices.Contains(params[endpoint], k) {
			return nil, badRequest("unknown parameter %q", k)
		}
	}
	if s, ok := v["source"]; ok && (len(s) != 1 || s[0] != source) {
		return nil, badRequest("source must be %q", source)
	}
	return v, nil
}

// parseHistory validates a prefix or source history request into a query and page limit. A cursor replaces every
// parameter but limit.
func parseHistory(v url.Values, kind string, now time.Time) (*cursor, int, error) {
	limit := defaultLimit
	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxLimit {
			return nil, 0, badRequest("limit must be 1..%d", maxLimit)
		}
		limit = n
	}
	if s := v.Get("cursor"); s != "" {
		for k := range v {
			if k != "cursor" && k != "limit" {
				return nil, 0, badRequest("a cursor carries every filter; drop %q", k)
			}
		}
		c, err := decodeCursor(s, kind, now)
		return c, limit, err
	}
	param := "prefix"
	if kind == kindSource {
		param = "collector"
	}
	c := &cursor{Kind: kind}
	var err error
	if c.Key, err = parseKey(kind, v.Get(param)); err != nil {
		return nil, 0, err
	}
	if c.From, c.To, err = parseRange(v, now, historyDefault, historyMax); err != nil {
		return nil, 0, err
	}
	return c, limit, nil
}

// decodeCursor decodes a cursor and revalidates every field as a fresh query would be.
func decodeCursor(s, kind string, now time.Time) (*cursor, error) {
	invalid := &apiError{http.StatusBadRequest, "invalid_cursor", "cursor is malformed or belongs to another endpoint"}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, invalid
	}
	var c cursor
	if err = json.Unmarshal(b, &c, json.RejectUnknownMembers(true)); err != nil || c.V != 1 || c.Kind != kind ||
		c.After == nil {
		return nil, invalid
	}
	if now.After(c.Exp) {
		return nil, &apiError{http.StatusGone, "cursor_expired", "cursor expired; repeat the query"}
	}
	key, err := parseKey(kind, c.Key)
	if err != nil || key != c.Key || checkRange(c.From, c.To, now, historyMax) != nil ||
		c.After.TimeUS < c.From.UnixMicro() || c.After.TimeUS >= c.To.UnixMicro() || c.Exp.Sub(now) > cursorTTL {
		return nil, invalid
	}
	return &c, nil
}

// parseKey validates a history filter: a CIDR, returned canonical, or a collector, which may only be the captured one
// and defaults to it.
func parseKey(kind, s string) (string, error) {
	if kind == kindPrefix {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return "", badRequest("prefix: want a CIDR such as 192.0.2.0/24")
		}
		return p.Masked().String(), nil
	}
	if s != "" && s != ris.Collector {
		return "", badRequest("collector: only %s is captured", ris.Collector)
	}
	return ris.Collector, nil
}

// parseRange reads RFC 3339 from and to as the half-open range [from, to) at microsecond precision. to defaults to
// now and from to `def` before to. The range must pass checkRange with maxSpan.
func parseRange(v url.Values, now time.Time, def, maxSpan time.Duration) (from, to time.Time, err error) {
	parse := func(name string, fallback time.Time) (time.Time, error) {
		s := v.Get(name)
		if s == "" {
			return fallback, nil
		}
		t, pErr := time.Parse(time.RFC3339Nano, s)
		if pErr != nil {
			return t, badRequest("%s: want an RFC 3339 time", name)
		}
		return t.UTC().Truncate(time.Microsecond), nil
	}
	if to, err = parse("to", now.Truncate(time.Microsecond)); err != nil {
		return from, to, err
	}
	if from, err = parse("from", to.Add(-def)); err != nil {
		return from, to, err
	}
	return from, to, checkRange(from, to, now, maxSpan)
}

// checkRange requires a non-empty range of at most maxSpan that ends at most store.MaxClockSkew after now.
func checkRange(from, to, now time.Time, maxSpan time.Duration) error {
	switch {
	case !from.Before(to):
		return badRequest("from must be before to")
	case to.Sub(from) > maxSpan:
		return badRequest("range may span at most %s", maxSpan)
	case to.After(now.Add(store.MaxClockSkew)):
		return badRequest("to may be at most %s ahead of now", store.MaxClockSkew)
	}
	return nil
}
