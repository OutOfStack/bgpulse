package main

import (
	"strings"
	"testing"
)

func TestCheckReplayNamespace(t *testing.T) {
	for ns, ok := range map[string]bool{
		"replay_r1":                         true,
		"replay_a_b2":                       true,
		"live":                              false,
		"":                                  false,
		"replay_":                           false,
		"Replay_r1":                         false,
		"replay_R1":                         false,
		"it_1234":                           false,
		"replay_r1.x":                       false,
		"replay_abcdefghijklmnopqrstuvwxyz": false, // 33 characters
	} {
		if err := checkReplayNamespace(ns); (err == nil) != ok {
			t.Errorf("checkReplayNamespace(%q) = %v, want ok=%v", ns, err, ok)
		}
	}
}

// The subcommand refuses live before it reads the input or connects.
func TestReplayRefusesLive(t *testing.T) {
	err := replayFixture(t.Context(), []string{"-namespace", "live", "-nats", "nats://127.0.0.1:1", "missing.jsonl"})
	if err == nil || !strings.Contains(err.Error(), "live is refused") {
		t.Fatalf("err = %v", err)
	}
}
