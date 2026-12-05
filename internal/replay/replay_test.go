package replay

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestParseFixture(t *testing.T) {
	data, err := os.ReadFile("../../testdata/ris/rrc21-replay.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	fx, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	// 7 ris_message frames (the pong is skipped), one repeated, one with an invalid prefix.
	got := fx.Result
	if sum := sha256.Sum256(data); got.InputSHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("input_sha256 = %s", got.InputSHA256)
	}
	got.InputSHA256 = ""
	if want := (Result{Frames: 7, Records: 6, Invalid: 1, Messages: 5, PrefixEvents: 7}); got != want {
		t.Errorf("result = %+v, want %+v", got, want)
	}
	if len(fx.records) != 6 || len(fx.msgs) != 5 {
		t.Errorf("%d records, %d messages", len(fx.records), len(fx.msgs))
	}
}

// A reused source ID keeps its first frame only, so a later payload cannot add rows the manifest does not expect.
func TestParseKeepsFirstFrame(t *testing.T) {
	const frame = `{"type":"ris_message","data":{"timestamp":%d,"peer":"192.0.2.1","peer_asn":"64500","id":"x","host":"rrc21","type":"UPDATE"}}`
	fx, err := Parse(fmt.Appendf(nil, frame+"\n"+frame, 100, 200))
	if err != nil {
		t.Fatal(err)
	}
	if fx.Result.Frames != 2 || len(fx.records) != 1 || len(fx.msgs) != 1 || string(fx.records[0].timestamp) != "100" || fx.msgs[0].EventTimeUS != 100e6 {
		t.Errorf("frames=%d records=%d, want the first of 2 frames kept", fx.Result.Frames, len(fx.records))
	}
}

func TestParseRejectsOversizeFrame(t *testing.T) {
	_, err := Parse([]byte(`{"type":"pong","data":null,"pad":"` + strings.Repeat("x", 1<<20) + `"}`))
	if err == nil || !strings.Contains(err.Error(), "RIS frame limit") {
		t.Errorf("err = %v", err)
	}
}

func TestParseRejects(t *testing.T) {
	for name, input := range map[string]string{
		"other collector":  `{"type":"ris_message","data":{"host":"rrc00.ripe.net","id":"x"}}`,
		"subscription ack": `{"type":"ris_subscribe_ok","data":{}}`,
		"truncated":        `{"type":"ris_message"`,
		"oversize input":   strings.Repeat(" ", MaxInput+1),
	} {
		if _, err := Parse([]byte(input)); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
