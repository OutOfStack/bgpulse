package main

import (
	"bytes"
	"flag"
	"strings"
	"testing"
)

func TestNATSURLPrivacy(t *testing.T) {
	const addr = "nats://test:example-password@127.0.0.1:bad"
	t.Setenv("BGPULSE_NATS_URL", addr)
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	var usage bytes.Buffer
	fs.SetOutput(&usage)
	target := natsFlag(fs)
	fs.PrintDefaults()
	if *target != addr || strings.Contains(usage.String(), "example-password") {
		t.Fatal("NATS environment default was changed or exposed in help")
	}
	if _, err := connectNATS(*target, "test"); err == nil || strings.Contains(err.Error(), "example-password") {
		t.Fatal("invalid NATS URL accepted or credentials exposed in error")
	}
}
