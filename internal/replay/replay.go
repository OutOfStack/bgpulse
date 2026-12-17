// Package replay publishes a bounded RIS fixture into an isolated replay namespace, projects it with the history
// consumer and reports the resulting logical history.
package replay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/gocql/gocql"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"github.com/outofstack/bgpulse/internal/event"
	"github.com/outofstack/bgpulse/internal/ingest"
	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/metrics"
	"github.com/outofstack/bgpulse/internal/persist"
	"github.com/outofstack/bgpulse/internal/ris"
	"github.com/outofstack/bgpulse/internal/store"
)

// Result is the part of a replay manifest that does not name the run. The input digest and the offline counts depend
// only on the input and the code. The read-back fields observe the run: they match the expected rows while the run's
// retention anchor is less than the history retention old.
type Result struct {
	InputSHA256 string `json:"input_sha256"`
	// Frames counts ris_message frames; other frame types, such as pong, are skipped like ingest skips them.
	Frames int `json:"frames"`
	// Records counts the distinct message IDs published. Only the first frame of each ID is published.
	Records int `json:"records"`
	// Invalid counts records the normalizer rejects. Persist quarantines them.
	Invalid int `json:"invalid"`
	// Messages and PrefixEvents are the raw and prefix rows the valid records should produce.
	Messages     int `json:"messages"`
	PrefixEvents int `json:"prefix_events"`
	// RawRows, PrefixRows and HistorySHA256 describe the rows read back after projection.
	RawRows       int    `json:"raw_rows"`
	PrefixRows    int    `json:"prefix_rows"`
	HistorySHA256 string `json:"history_sha256"`
}

// Fixture is a parsed replay input.
type Fixture struct {
	records []record         // first frame of each message ID, in file order
	msgs    []*event.Message // distinct valid messages in file order: the expected history
	Result  Result           // offline counts; the read-back fields are empty
}

type record struct {
	id, timestamp jsontext.Value
	raw           []byte
}

// MaxInput bounds a replay input, which Parse holds in memory.
//
// ponytail: whole input in memory, which suits checked-in fixtures. Stream it when archive replay (P4.1) needs larger
// inputs.
const MaxInput = 64 << 20

// Parse reads RIS Live frames, one JSON value each, and checks them like ingest does. Only the first frame of each
// message ID is kept: a later one is a duplicate, or a source ID reused with other content, which must not add rows the
// manifest does not expect.
func Parse(data []byte) (*Fixture, error) {
	if len(data) > MaxInput {
		return nil, fmt.Errorf("input exceeds %d bytes", MaxInput)
	}
	sum := sha256.Sum256(data)
	fx := &Fixture{Result: Result{InputSHA256: hex.EncodeToString(sum[:])}}
	seen := map[string]bool{}
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	for n := 1; ; n++ {
		v, err := dec.ReadValue()
		if errors.Is(err, io.EOF) {
			r := &fx.Result
			r.Records, r.Messages = len(fx.records), len(fx.msgs)
			r.Invalid = r.Records - r.Messages
			return fx, nil
		}
		if err != nil {
			return nil, fmt.Errorf("frame %d: %w", n, err)
		}
		if len(v) > ris.MaxFrame {
			return nil, fmt.Errorf("frame %d: %d bytes exceeds the %d-byte RIS frame limit", n, len(v), ris.MaxFrame)
		}
		raw := bytes.Clone(v) // v is only valid until the next read
		f, err := ris.Decode(raw, true)
		if err != nil {
			return nil, fmt.Errorf("frame %d: %w", n, err)
		}
		if f.Type != "ris_message" {
			continue
		}
		fx.Result.Frames++
		var e event.Envelope
		e.Data(f.Data.ID, f.Data.Timestamp, raw)
		if seen[e.MessageID] {
			continue
		}
		seen[e.MessageID] = true
		fx.records = append(fx.records, record{f.Data.ID, f.Data.Timestamp, raw})
		if m, err := event.Normalize(raw); err == nil {
			fx.msgs = append(fx.msgs, m)
			fx.Result.PrefixEvents += len(m.Children)
		}
	}
}

// Run publishes fx into in's namespace, projects it with the history consumer and reads the history back. The raw
// stream's creation time anchors history expiry and is every record's received_at, so replaying the same input into
// the same run publishes identical records and writes identical rows.
func Run(ctx context.Context, fx *Fixture, js natsjs.JetStream, sess *gocql.Session, in *jetstream.Input, log *slog.Logger) (Result, error) {
	res := fx.Result
	capture, err := jetstream.OpenCapture(ctx, js, in.Namespace, ris.Collector)
	if err != nil {
		return res, err
	}
	epoch := "replay-" + res.InputSHA256[:16]
	if err = sameInput(ctx, capture, epoch); err != nil {
		return res, err
	}
	anchor := in.Created.UTC()
	for _, r := range fx.records {
		e := ingest.Header(in.Namespace, epoch, anchor)
		e.Data(r.id, r.timestamp, r.raw)
		data, encErr := ingest.Encode(&e)
		if encErr != nil {
			return res, fmt.Errorf("record %s: %w", e.MessageID, encErr)
		}
		// No retry: rerunning the replay is the retry, because the records and rows are identical.
		publish, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = capture.Publish(publish, e.MessageID, data)
		cancel()
		if err != nil {
			return res, fmt.Errorf("publish %s: %w", e.MessageID, err)
		}
	}

	h := store.NewHistory(sess, in.Namespace)
	h.Anchor = anchor
	c := persist.Consumer{In: in, History: h, Sources: store.NewSources(sess, in.Namespace), Log: log,
		Metrics: persist.NewMetrics(metrics.New("replay"))} // required, but replay serves no endpoint
	if err = project(ctx, &c); err != nil {
		return res, err
	}
	res.RawRows, res.PrefixRows, res.HistorySHA256, err = h.Digest(ctx, fx.msgs)
	return res, err
}

// sameInput refuses a run whose last raw record came from another input: its rows would stay in the run unreported,
// while deduplicated publishes made the new input's manifest look complete. A different input needs a new namespace.
//
// ponytail: only the stream tail is checked, so the guard lapses once the run's records age out of the raw stream
// (20 min). Keep the input digest in a run ledger if runs must stay pinned longer.
func sameInput(ctx context.Context, capture *jetstream.Capture, epoch string) error {
	data, err := capture.Last(ctx)
	if err != nil || data == nil {
		return err
	}
	var last event.Envelope
	if err = json.Unmarshal(data, &last); err != nil {
		return fmt.Errorf("decode last record of the run: %w", err)
	}
	if last.Epoch != epoch {
		return fmt.Errorf("run already holds input %s, not %s: replay a different input into a new namespace", last.Epoch, epoch)
	}
	return nil
}

// project runs the history consumer until it has settled every record in the stream.
func project(ctx context.Context, c *persist.Consumer) error {
	run, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- c.Run(run) }()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return errors.Join(errors.New("history consumer stopped before projecting the replay"), err, ctx.Err())
		case <-tick.C:
		}
		ci, err := c.In.Info(ctx)
		if err != nil {
			stop()
			return errors.Join(err, <-done)
		}
		if ci.NumPending == 0 && ci.NumAckPending == 0 {
			stop()
			return <-done
		}
	}
}
