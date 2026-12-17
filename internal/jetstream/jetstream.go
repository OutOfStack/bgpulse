// Package jetstream declares the JetStream resources of one namespace and provisions or checks them.
package jetstream

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"github.com/outofstack/bgpulse/internal/event"
)

// HistoryConsumer is the durable consumer that persists raw messages to history.
const HistoryConsumer = "history-v1"

// RawStream is the declared raw stream for namespace ns.
func RawStream(ns string) natsjs.StreamConfig {
	return natsjs.StreamConfig{
		Name:       "BGPULSE_" + strings.ToUpper(ns) + "_RAW_V1",
		Subjects:   []string{RawSubject(ns, "*")},
		Storage:    natsjs.FileStorage,
		Retention:  natsjs.LimitsPolicy,
		Replicas:   1,
		MaxAge:     20 * time.Minute,
		MaxBytes:   10 << 30,
		Discard:    natsjs.DiscardNew,
		MaxMsgSize: event.RawRecordLimit,
		Duplicates: 10 * time.Minute,
	}
}

// QuarantineStream holds records the history consumer could not project, for 7 days or 1 GiB.
func QuarantineStream(ns string) natsjs.StreamConfig {
	return natsjs.StreamConfig{
		Name:       "BGPULSE_" + strings.ToUpper(ns) + "_QUARANTINE_V1",
		Subjects:   []string{QuarantineSubject(ns, "*")},
		Storage:    natsjs.FileStorage,
		Retention:  natsjs.LimitsPolicy,
		Replicas:   1,
		MaxAge:     7 * 24 * time.Hour,
		MaxBytes:   1 << 30,
		Discard:    natsjs.DiscardNew,
		MaxMsgSize: event.RawRecordLimit,
		Duplicates: 10 * time.Minute,
	}
}

// RawSubject is the raw subject for one RIS collector in namespace ns.
func RawSubject(ns, collector string) string {
	return "bgpulse." + ns + ".raw.v1.ris." + collector
}

// QuarantineSubject is the quarantine subject for one collector in namespace ns.
func QuarantineSubject(ns, collector string) string {
	return "bgpulse." + ns + ".quarantine.v1." + collector
}

// History is the declared history consumer.
func History() natsjs.ConsumerConfig {
	return natsjs.ConsumerConfig{
		Durable:       HistoryConsumer,
		DeliverPolicy: natsjs.DeliverAllPolicy,
		AckPolicy:     natsjs.AckExplicitPolicy,
		AckWait:       60 * time.Second,
		MaxAckPending: 256,
	}
}

// Ensure creates missing resources. The server accepts a create with an identical config and rejects a different one,
// so drift fails here instead of being silently overwritten.
func Ensure(ctx context.Context, js natsjs.JetStream, ns string) error {
	for _, cfg := range []natsjs.StreamConfig{RawStream(ns), QuarantineStream(ns)} {
		if _, err := js.CreateStream(ctx, cfg); err != nil {
			return fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	name := RawStream(ns).Name
	if _, err := js.CreateConsumer(ctx, name, History()); err != nil {
		return fmt.Errorf("consumer %s/%s: %w", name, HistoryConsumer, err)
	}
	return nil
}

// Check reports an error if the stream or consumer is missing or a declared field differs. It changes nothing. Only
// declared fields are compared, because the server fills in defaults for the rest.
func Check(ctx context.Context, js natsjs.JetStream, ns string) error {
	_, err := OpenInput(ctx, js, ns)
	return err
}

// Input is the history consumer of a checked raw stream, with its checked quarantine stream.
type Input struct {
	natsjs.Consumer
	// Created is when the raw stream was created. Sequences restart in a recreated stream.
	Created    time.Time
	Namespace  string
	js         natsjs.JetStream
	raw        natsjs.Stream
	quarantine natsjs.Stream
}

// OpenInput checks the raw stream, the quarantine stream and the history consumer without changing them.
func OpenInput(ctx context.Context, js natsjs.JetStream, ns string) (*Input, error) {
	s, err := checkStream(ctx, js, RawStream(ns))
	if err != nil {
		return nil, err
	}
	q, err := checkStream(ctx, js, QuarantineStream(ns))
	if err != nil {
		return nil, err
	}
	info := s.CachedInfo()
	name := info.Config.Name
	c, err := s.Consumer(ctx, HistoryConsumer)
	if err != nil {
		return nil, fmt.Errorf("consumer %s/%s: %w", name, HistoryConsumer, err)
	}
	wantC, gotC := History(), c.CachedInfo().Config
	err = compare("consumer "+name+"/"+HistoryConsumer, []field{
		{"DeliverPolicy", wantC.DeliverPolicy, gotC.DeliverPolicy},
		{"AckPolicy", wantC.AckPolicy, gotC.AckPolicy},
		{"AckWait", wantC.AckWait, gotC.AckWait},
		{"MaxAckPending", wantC.MaxAckPending, gotC.MaxAckPending},
	})
	if err != nil {
		return nil, err
	}
	return &Input{Consumer: c, Created: info.Created, Namespace: ns, js: js, raw: s, quarantine: q}, nil
}

// Quarantine publishes the exact bytes of raw record msg to the collector's quarantine subject and waits for the
// PubAck. Headers carry the category, cause, raw sequence and worker build. The raw stream position deduplicates
// retries.
func (in *Input) Quarantine(ctx context.Context, msg natsjs.Msg, category string, cause error) error {
	md, err := msg.Metadata()
	if err != nil {
		return err
	}
	collector := msg.Subject()[strings.LastIndexByte(msg.Subject(), '.')+1:]
	reason := strings.Join(strings.Fields(cause.Error()), " ") // headers cannot hold line breaks
	if len(reason) > 160 {                                     // stay inside the header room ingest leaves under the 2 MiB payload limit
		reason = reason[:160]
	}
	q := nats.NewMsg(QuarantineSubject(in.Namespace, collector))
	q.Data = msg.Data()
	q.Header.Set("Bgpulse-Category", category)
	q.Header.Set("Bgpulse-Error", reason)
	q.Header.Set("Bgpulse-Raw-Seq", strconv.FormatUint(md.Sequence.Stream, 10))
	q.Header.Set("Bgpulse-Worker", Revision)
	_, err = in.js.PublishMsg(ctx, q, natsjs.WithMsgID(fmt.Sprintf("%d:%d", in.Created.UnixMicro(), md.Sequence.Stream)),
		natsjs.WithExpectStream(QuarantineStream(in.Namespace).Name))
	return err
}

// Pipeline is the history consumer's backlog and the state of the raw and quarantine streams.
type Pipeline struct {
	AckFloor             uint64    `json:"ack_floor_stream_seq"`
	StreamCreated        time.Time `json:"stream_created"`
	RawHeadroomBytes     uint64    `json:"raw_headroom_bytes"`
	RawHeadroomSeconds   *float64  `json:"raw_headroom_seconds"`
	OldestPendingSeconds *float64  `json:"oldest_pending_seconds"`
	Consumer             string    `json:"consumer"`
	Pending              uint64    `json:"pending"`
	AckPending           int       `json:"ack_pending"`
	// UnprojectedSince is when the oldest record the consumer has not acknowledged was stored; nil when none is left.
	UnprojectedSince *time.Time `json:"unprojected_since"`
	RawFirstAt       *time.Time `json:"raw_first_at"`
	RawLastAt        *time.Time `json:"raw_last_at"`
	RawMessages      uint64     `json:"raw_messages"`
	RawBytes         uint64     `json:"raw_bytes"`
	RawMaxBytes      int64      `json:"raw_max_bytes"`
	RawMaxAge        string     `json:"raw_max_age"`
	Quarantined      uint64     `json:"quarantined"`
}

// Pipeline reads the consumer backlog and the stream states. It changes nothing.
func (in *Input) Pipeline(ctx context.Context) (*Pipeline, error) {
	ci, err := in.Info(ctx)
	if err != nil {
		return nil, err
	}
	oldest, err := in.oldestUnacked(ctx, ci)
	if err != nil {
		return nil, err
	}
	ri, err := in.raw.Info(ctx)
	if err != nil {
		return nil, err
	}
	// A stream recreated during the probe invalidates the previously read ACK floor.
	if ci.Created.Before(ri.Created) {
		return nil, errors.New("raw stream recreated during pipeline snapshot")
	}
	qi, err := in.quarantine.Info(ctx)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		UnprojectedSince: oldest, AckFloor: ci.AckFloor.Stream, StreamCreated: ri.Created,
		Consumer: HistoryConsumer, Pending: ci.NumPending, AckPending: ci.NumAckPending,
		RawMessages: ri.State.Msgs, RawBytes: ri.State.Bytes, RawMaxBytes: ri.Config.MaxBytes,
		RawMaxAge: ri.Config.MaxAge.String(), Quarantined: qi.State.Msgs,
	}
	if ri.State.Msgs > 0 {
		p.RawFirstAt, p.RawLastAt = &ri.State.FirstTime, &ri.State.LastTime
	}
	p.headroom(time.Now(), ri.Config.MaxAge)
	return p, nil
}

// The byte cap rejects new input. The age cap can remove outstanding records.
// A nil timestamp cannot establish how long outstanding records will survive.
func (p *Pipeline) headroom(now time.Time, maxAge time.Duration) {
	if p.RawMaxBytes > 0 && p.RawBytes < uint64(p.RawMaxBytes) {
		p.RawHeadroomBytes = uint64(p.RawMaxBytes) - p.RawBytes
	}
	if p.UnprojectedSince != nil {
		age := max(0, now.Sub(*p.UnprojectedSince).Seconds())
		left := max(0, maxAge.Seconds()-age)
		p.OldestPendingSeconds = &age
		p.RawHeadroomSeconds = &left
	}
}

// UnprojectedSince is when the oldest raw record the history consumer has not acknowledged was stored, or nil when
// none is left.
func (in *Input) UnprojectedSince(ctx context.Context) (*time.Time, error) {
	ci, err := in.Info(ctx)
	if err != nil {
		return nil, err
	}
	return in.oldestUnacked(ctx, ci)
}

func (in *Input) oldestUnacked(ctx context.Context, ci *natsjs.ConsumerInfo) (*time.Time, error) {
	if ci.NumPending == 0 && ci.NumAckPending == 0 {
		return nil, nil //nolint:nilnil // nothing outstanding
	}
	// The first retained record at or after the ack floor: records below it expired unacknowledged.
	m, err := in.raw.GetMsg(ctx, ci.AckFloor.Stream+1, natsjs.WithGetMsgSubject(RawSubject(in.Namespace, "*")))
	if errors.Is(err, natsjs.ErrMsgNotFound) {
		return nil, nil //nolint:nilnil // expired between the two reads
	}
	if err != nil {
		return nil, err
	}
	return &m.Time, nil
}

// Revision identifies the running build in quarantine headers and replay manifests.
var Revision = func() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			return s.Value
		}
	}
	return info.Main.Version
}()

func checkStream(ctx context.Context, js natsjs.JetStream, want natsjs.StreamConfig) (natsjs.Stream, error) {
	s, err := js.Stream(ctx, want.Name)
	if err != nil {
		return nil, fmt.Errorf("stream %s: %w", want.Name, err)
	}
	got := s.CachedInfo().Config
	err = compare("stream "+want.Name, []field{
		{"AllowDirect", want.AllowDirect, got.AllowDirect},
		{"Subjects", want.Subjects, got.Subjects},
		{"Storage", want.Storage, got.Storage},
		{"Retention", want.Retention, got.Retention},
		{"Replicas", want.Replicas, got.Replicas},
		{"MaxAge", want.MaxAge, got.MaxAge},
		{"MaxBytes", want.MaxBytes, got.MaxBytes},
		{"Discard", want.Discard, got.Discard},
		{"MaxMsgSize", want.MaxMsgSize, got.MaxMsgSize},
		{"Duplicates", want.Duplicates, got.Duplicates},
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

type field struct {
	name      string
	want, got any
}

func compare(resource string, fields []field) error {
	for _, f := range fields {
		if !reflect.DeepEqual(f.want, f.got) {
			return fmt.Errorf("%s: %s is %v, want %v (setup does not change existing resources)",
				resource, f.name, f.got, f.want)
		}
	}
	return nil
}
