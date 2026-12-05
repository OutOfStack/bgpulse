package api

import (
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/outofstack/bgpulse/internal/store"
)

var now = time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

func code(err error) string {
	if ae, ok := errors.AsType[*apiError](err); ok {
		return ae.code
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func TestParseHistory(t *testing.T) {
	tests := []struct {
		name, query, kind string
		key               string
		from, to          time.Time
		limit             int
		err               string
	}{
		{name: "defaults", query: "prefix=192.0.2.0/24", kind: kindPrefix, key: "192.0.2.0/24",
			from: now.Add(-15 * time.Minute), to: now, limit: 100},
		{name: "canonical prefix", query: "prefix=192.0.2.7/24&limit=1000", kind: kindPrefix, key: "192.0.2.0/24",
			from: now.Add(-15 * time.Minute), to: now, limit: 1000},
		{name: "ipv6 and explicit range", query: "prefix=2001:DB8::1/32&from=2026-12-04T09:35:00Z&to=2026-12-04T11:05:00%2B01:00",
			kind: kindPrefix, key: "2001:db8::/32", from: now.Add(-25 * time.Minute), to: now.Add(5 * time.Minute), limit: 100},
		{name: "source default collector", query: "", kind: kindSource, key: "rrc21",
			from: now.Add(-15 * time.Minute), to: now, limit: 100},
		{name: "bad prefix", query: "prefix=192.0.2.0", kind: kindPrefix, err: "invalid_argument"},
		{name: "missing prefix", query: "", kind: kindPrefix, err: "invalid_argument"},
		{name: "other collector", query: "collector=rrc00", kind: kindSource, err: "invalid_argument"},
		{name: "limit zero", query: "limit=0", kind: kindSource, err: "invalid_argument"},
		{name: "limit too big", query: "limit=1001", kind: kindSource, err: "invalid_argument"},
		{name: "range too long", query: "from=2026-12-04T09:29:59Z", kind: kindSource, err: "invalid_argument"},
		{name: "empty range", query: "from=2026-12-04T10:00:00Z&to=2026-12-04T10:00:00Z", kind: kindSource, err: "invalid_argument"},
		{name: "too far ahead", query: "to=2026-12-04T10:05:01Z", kind: kindSource, err: "invalid_argument"},
		{name: "bad time", query: "to=yesterday", kind: kindSource, err: "invalid_argument"},
		{name: "cursor with filters", query: "cursor=x&prefix=192.0.2.0/24", kind: kindPrefix, err: "invalid_argument"},
		{name: "garbage cursor", query: "cursor=***", kind: kindPrefix, err: "invalid_cursor"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			q, limit, err := parseHistory(v, tt.kind, now)
			if got := code(err); got != tt.err {
				t.Fatalf("error %q, want %q", got, tt.err)
			}
			if err != nil {
				return
			}
			if q.Key != tt.key || !q.From.Equal(tt.from) || !q.To.Equal(tt.to) || limit != tt.limit || q.After != nil {
				t.Errorf("got key %s [%s, %s) limit %d after %v", q.Key, q.From, q.To, limit, q.After)
			}
		})
	}
}

func TestCursor(t *testing.T) {
	q, _, err := parseHistory(url.Values{"prefix": {"192.0.2.0/24"}}, kindPrefix, now)
	if err != nil {
		t.Fatal(err)
	}
	pos := store.Pos{TimeUS: now.Add(-time.Minute).UnixMicro(), ID: "e-1"}
	next := q.next(pos, now)

	c, limit, err := parseHistory(url.Values{"cursor": {next}, "limit": {"5"}}, kindPrefix, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if c.Key != q.Key || !c.From.Equal(q.From) || !c.To.Equal(q.To) || *c.After != pos || limit != 5 {
		t.Errorf("round trip gave %+v", c)
	}

	// A valid cursor with one extra member, so only member rejection can refuse it.
	raw, err := base64.RawURLEncoding.DecodeString(next)
	if err != nil {
		t.Fatal(err)
	}
	extra := base64.RawURLEncoding.EncodeToString(append([]byte(`{"x":1,`), raw[1:]...))

	forge := func(edit func(*cursor)) string {
		f := *q
		edit(&f)
		return f.next(pos, now)
	}
	tests := []struct {
		name, cursor, kind string
		at                 time.Time
		err                string
	}{
		{"other endpoint", next, kindSource, now, "invalid_cursor"},
		{"expired", next, kindPrefix, now.Add(cursorTTL + time.Second), "cursor_expired"},
		{"not base64", next + "!", kindPrefix, now, "invalid_cursor"},
		{"not json", base64.RawURLEncoding.EncodeToString([]byte("{")), kindPrefix, now, "invalid_cursor"},
		{"unknown member", extra, kindPrefix, now, "invalid_cursor"},
		{"non-canonical prefix", forge(func(c *cursor) { c.Key = "192.0.2.1/24" }), kindPrefix, now, "invalid_cursor"},
		{"range too long", forge(func(c *cursor) { c.From = c.To.Add(-time.Hour) }), kindPrefix, now, "invalid_cursor"},
		{"position outside range", forge(func(c *cursor) { c.To = c.From.Add(time.Second) }), kindPrefix, now, "invalid_cursor"},
		{"lifetime too long", next, kindPrefix, now.Add(-time.Minute), "invalid_cursor"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, pErr := parseHistory(url.Values{"cursor": {tt.cursor}}, tt.kind, tt.at)
			if got := code(pErr); got != tt.err {
				t.Fatalf("error %q, want %q", got, tt.err)
			}
		})
	}
	_, err = decodeCursor(next, kindPrefix, now.Add(time.Hour))
	if ae, ok := errors.AsType[*apiError](err); !ok || ae.status != http.StatusGone {
		t.Errorf("expired cursor: %v", err)
	}
}

// TestMalformedQuery rejects a query string that does not parse instead of dropping the broken pair. Both requests
// fail before any dependency is used.
func TestMalformedQuery(t *testing.T) {
	s := &Server{Now: func() time.Time { return now }}
	for _, path := range []string{"/v1/source/history?cursor=%ZZ", "/v1/prefix/history?prefix=192.0.2.0/24&to=%ZZ",
		"/v1/gaps?from=%ZZ", "/v1/gaps?form=2026-11-01T00:00:00Z", "/v1/source/history?source=bmp"} {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
}
