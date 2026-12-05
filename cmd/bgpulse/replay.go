package main

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/outofstack/bgpulse/internal/jetstream"
	"github.com/outofstack/bgpulse/internal/replay"
	"github.com/outofstack/bgpulse/internal/store"
	"github.com/outofstack/bgpulse/migrations"
)

func replayFixture(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	natsURL, hosts := natsFlag(fs), scyllaFlag(fs)
	ns := fs.String("namespace", "", "replay namespace replay_<run>, provisioned first by setup -namespace")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: bgpulse replay -namespace replay_<run> <fixture.jsonl>")
	}
	if err := checkReplayNamespace(*ns); err != nil {
		return err
	}
	f, err := os.Open(fs.Arg(0))
	if err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(f, replay.MaxInput+1)) // Parse rejects the extra byte
	_ = f.Close()
	if err != nil {
		return err
	}
	fx, err := replay.Parse(data)
	if err != nil {
		return fmt.Errorf("%s: %w", fs.Arg(0), err)
	}
	js, sess, in, closeAll, err := open(ctx, *ns, *natsURL, *hosts, "bgpulse-replay", scyllaTimeout)
	if err != nil {
		return err
	}
	defer closeAll()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	res, err := replay.Run(ctx, fx, js, sess, in, log)
	if err != nil {
		return err
	}
	migs, err := store.Load(migrations.FS) // open already checked that the keyspace applied exactly these
	if err != nil {
		return err
	}
	err = json.MarshalWrite(os.Stdout, map[string]any{
		"namespace":         *ns,
		"input":             fs.Arg(0),
		"retention_anchor":  in.Created.UTC(),
		"history_retention": store.HistoryRetention.String(),
		"revision":          jetstream.Revision,
		"ordering":          "file order, first frame per message_id, one PubAck at a time",
		"schema":            map[string]int{"envelope": 1, "migration": migs[len(migs)-1].Version},
		"result":            res,
	}, jsontext.Multiline(true), json.Deterministic(true))
	if err == nil && (res.RawRows != res.Messages || res.PrefixRows != res.PrefixEvents) {
		// Expired rows (a run replayed after its anchor + retention) or a projection that lost rows.
		err = fmt.Errorf("history incomplete: %d/%d raw and %d/%d prefix rows read back, retention anchor %s",
			res.RawRows, res.Messages, res.PrefixRows, res.PrefixEvents, in.Created.UTC().Format(time.RFC3339))
	}
	return err
}

// checkReplayNamespace accepts only replay_<run>, so a replay can never write into live.
func checkReplayNamespace(ns string) error {
	if run, ok := strings.CutPrefix(ns, "replay_"); !ok || run == "" || !namespaceRE.MatchString(ns) {
		return fmt.Errorf("replay namespace %q: want replay_<run> matching %s (live is refused)", ns, namespaceRE)
	}
	return nil
}
