//go:build integration

package integration

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/outofstack/bgpulse/internal/replay"
)

// TestReplayTwice replays the checked-in fixture twice into one run: both results match the expected manifest, so
// the run holds the same logical history, and the repeated publishes are deduplicated.
func TestReplayTwice(t *testing.T) {
	e := newEnv(t)
	e.ns = "replay_" + e.ns // the cleanup reads e.ns, so it drops the replay resources
	e.setup(t)
	data, err := os.ReadFile("../../testdata/ris/rrc21-replay.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	fx, err := replay.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	var want replay.Result
	expected, err := os.ReadFile("../../testdata/ris/rrc21-replay.result.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(expected, &want); err != nil {
		t.Fatal(err)
	}
	in := e.input(t)
	log := slog.New(slog.NewTextHandler(t.Output(), nil))
	for run := 1; run <= 2; run++ {
		got, runErr := replay.Run(t.Context(), fx, e.js, e.sess, in, log)
		if runErr != nil {
			t.Fatalf("run %d: %v", run, runErr)
		}
		if got != want {
			t.Errorf("run %d result = %+v, want %+v", run, got, want)
		}
	}
	// A different input, here the fixture without its first line, must not reuse the run.
	other, err := replay.Parse(data[bytes.IndexByte(data, '\n')+1:])
	if err != nil {
		t.Fatal(err)
	}
	if _, err = replay.Run(t.Context(), other, e.js, e.sess, in, log); err == nil || !strings.Contains(err.Error(), "new namespace") {
		t.Errorf("replaying another input into the run: err = %v", err)
	}
	p, err := in.Pipeline(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p.RawMessages != uint64(want.Records) || p.Quarantined != uint64(want.Invalid) {
		t.Errorf("raw stream holds %d records and quarantine %d, want %d and %d",
			p.RawMessages, p.Quarantined, want.Records, want.Invalid)
	}
}
