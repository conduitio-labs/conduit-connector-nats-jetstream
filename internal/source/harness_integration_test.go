// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// target is one server and storage combination every source test runs on.
type target struct {
	name    string
	url     string
	version string // "2.9" or "2.10"
	storage jetstream.StorageType
}

var targets = []target{
	{name: "2.10-file", url: "nats://127.0.0.1:4222", version: "2.10", storage: jetstream.FileStorage},
	{name: "2.10-memory", url: "nats://127.0.0.1:4222", version: "2.10", storage: jetstream.MemoryStorage},
	{name: "2.9-file", url: "nats://127.0.0.1:4223", version: "2.9", storage: jetstream.FileStorage},
	{name: "2.9-memory", url: "nats://127.0.0.1:4223", version: "2.9", storage: jetstream.MemoryStorage},
}

// env is a fresh stream on one target.
type env struct {
	t      *testing.T
	tgt    target
	nc     *nats.Conn
	js     jetstream.JetStream
	stream string
	prefix string // the stream's subjects are prefix + ".>"
	subj   string // the subject the source reads: prefix + ".a"
	other  string // another subject in the stream: prefix + ".b"
}

// forEachTarget runs fn once per target with a fresh env. mod adjusts the
// stream configuration before it is created.
//
// Tests run in parallel (each on its own stream), except the ones that
// restart or pause a server, which run first, alone.
func forEachTarget(t *testing.T, mod func(*jetstream.StreamConfig), fn func(t *testing.T, e *env)) {
	t.Helper()
	serial := strings.HasPrefix(t.Name(), "TestRead_ServerRestart") || strings.HasPrefix(t.Name(), "TestRead_HalfOpen")
	if !serial {
		t.Parallel()
	}
	for _, tgt := range targets {
		t.Run(tgt.name, func(t *testing.T) {
			if !serial {
				t.Parallel()
			}
			fn(t, newEnv(t, tgt, mod))
		})
	}
}

func newEnv(t *testing.T, tgt target, mod func(*jetstream.StreamConfig)) *env {
	t.Helper()
	nc, err := nats.Connect(tgt.url)
	if err != nil {
		t.Fatalf("connect %s: %v", tgt.url, err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	id := strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	e := &env{t: t, tgt: tgt, nc: nc, js: js, stream: "S" + id, prefix: "s" + id}
	e.subj, e.other = e.prefix+".a", e.prefix+".b"

	cfg := jetstream.StreamConfig{Name: e.stream, Subjects: []string{e.prefix + ".>"}, Storage: tgt.storage}
	if mod != nil {
		mod(&cfg)
	}
	if _, err := js.CreateStream(context.Background(), cfg); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), e.stream) })

	return e
}

func (e *env) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	e.t.Cleanup(cancel)

	return ctx
}

// pub publishes payload to subject and returns its stream sequence.
func (e *env) pub(subject, payload string) uint64 {
	e.t.Helper()
	ack, err := e.js.Publish(e.ctx(), subject, []byte(payload))
	if err != nil {
		e.t.Fatalf("publish %s: %v", payload, err)
	}

	return ack.Sequence
}

func (e *env) deleteMsg(seq uint64) {
	e.t.Helper()
	s, err := e.js.Stream(e.ctx(), e.stream)
	if err != nil {
		e.t.Fatalf("stream: %v", err)
	}
	if err := s.DeleteMsg(e.ctx(), seq); err != nil {
		e.t.Fatalf("delete %d: %v", seq, err)
	}
}

func (e *env) update(mod func(*jetstream.StreamConfig)) error {
	s, err := e.js.Stream(e.ctx(), e.stream)
	if err != nil {
		return err
	}
	cfg := s.CachedInfo().Config
	mod(&cfg)
	_, err = e.js.UpdateStream(e.ctx(), cfg)

	return err
}

func (e *env) info() *jetstream.StreamInfo {
	e.t.Helper()
	s, err := e.js.Stream(e.ctx(), e.stream)
	if err != nil {
		e.t.Fatalf("stream: %v", err)
	}
	info, err := s.Info(e.ctx())
	if err != nil {
		e.t.Fatalf("info: %v", err)
	}

	return info
}

// srcOpts adjusts a source before Open.
type srcOpts struct {
	cfg          map[string]string
	hook         func(step string)
	noAdvisories bool
	url          string
}

// open configures and opens a source on the env's stream at pos.
func (e *env) open(pos opencdc.Position, o srcOpts) (*Source, error) {
	e.t.Helper()
	url := e.tgt.url
	if o.url != "" {
		url = o.url
	}
	cfg := map[string]string{"urls": url, "stream": e.stream, "subject": e.subj}
	for k, v := range o.cfg {
		cfg[k] = v
	}
	src := &Source{testHook: o.hook, testNoAdvisories: o.noAdvisories}
	if err := test.ConfigureSource(context.Background(), src, cfg); err != nil {
		e.t.Fatalf("configure: %v", err)
	}
	e.t.Cleanup(func() { _ = src.Teardown(context.Background()) })

	return src, src.Open(e.ctx(), pos)
}

func (e *env) mustOpen(pos opencdc.Position, o srcOpts) *Source {
	e.t.Helper()
	src, err := e.open(pos, o)
	if err != nil {
		e.t.Fatalf("open at %s: %v", pos, err)
	}

	return src
}

// read reads until the source has returned nothing for idle, or an error.
func read(t *testing.T, src *Source, idle time.Duration) ([]opencdc.Record, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out []opencdc.Record
	quietSince := time.Now()
	for time.Since(quietSince) < idle {
		rec, err := src.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			continue
		}
		if err != nil {
			return out, err
		}
		out = append(out, rec)
		quietSince = time.Now()
	}

	return out, nil
}

// readN reads exactly n records.
func readN(t *testing.T, src *Source, n int) []opencdc.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out []opencdc.Record
	for len(out) < n {
		rec, err := src.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			continue
		}
		if err != nil {
			t.Fatalf("read record %d of %d: %v", len(out)+1, n, err)
		}
		out = append(out, rec)
	}

	return out
}

func payloads(recs []opencdc.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Payload.After.Bytes())
	}

	return out
}

func expectPayloads(t *testing.T, what string, recs []opencdc.Record, want ...string) {
	t.Helper()
	if fmt.Sprint(payloads(recs)) != fmt.Sprint(want) {
		t.Fatalf("%s: got %v, want %v", what, payloads(recs), want)
	}
}

func codeOf(err error) string {
	var coded *CodedError
	if errors.As(err, &coded) {
		return coded.Code
	}

	return ""
}

func expectCode(t *testing.T, err error, codes ...string) {
	t.Helper()
	got := codeOf(err)
	for _, c := range codes {
		if got == c {
			return
		}
	}
	t.Fatalf("got error %v (code %q), want one of %v", err, got, codes)
}

func tokenOf(t *testing.T, err error) string {
	t.Helper()
	var coded *CodedError
	if !errors.As(err, &coded) || coded.Token == "" {
		t.Fatalf("error %v carries no acceptFrontier token", err)
	}

	return coded.Token
}

func lastPos(recs []opencdc.Record) opencdc.Position {
	return recs[len(recs)-1].Position
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// streamSnapshot is a backup of a stream taken through the JetStream API, as
// `nats stream backup` does.
type streamSnapshot struct {
	config json.RawMessage
	state  json.RawMessage
	chunks [][]byte
}

func (e *env) backup() *streamSnapshot {
	e.t.Helper()
	if e.tgt.storage == jetstream.MemoryStorage {
		e.t.Skip("memory streams cannot be snapshotted (\"snapshot failed: no impl\"), so the restore case " +
			"does not exist on memory storage")
	}
	deliver := nats.NewInbox()
	ch := make(chan *nats.Msg, 4096)
	sub, err := e.nc.ChanSubscribe(deliver, ch)
	if err != nil {
		e.t.Fatalf("subscribe: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	req, _ := json.Marshal(map[string]any{"deliver_subject": deliver, "chunk_size": 64 * 1024})
	resp, err := e.nc.Request("$JS.API.STREAM.SNAPSHOT."+e.stream, req, 10*time.Second)
	if err != nil {
		e.t.Fatalf("snapshot: %v", err)
	}
	var r struct {
		Config json.RawMessage `json:"config"`
		State  json.RawMessage `json:"state"`
		Error  any             `json:"error"`
	}
	if err := json.Unmarshal(resp.Data, &r); err != nil || r.Error != nil {
		e.t.Fatalf("snapshot response %s: %v", resp.Data, err)
	}
	snap := &streamSnapshot{config: r.Config, state: r.State}
	timeout := time.After(20 * time.Second)
	for {
		select {
		case m := <-ch:
			if len(m.Data) == 0 {
				return snap
			}
			snap.chunks = append(snap.chunks, m.Data)
			if m.Reply != "" {
				_ = m.Respond(nil)
			}
		case <-timeout:
			e.t.Fatal("snapshot did not finish")
		}
	}
}

// restore deletes the stream and restores it from snap. Created is kept.
func (e *env) restore(snap *streamSnapshot) {
	e.t.Helper()
	if err := e.js.DeleteStream(e.ctx(), e.stream); err != nil {
		e.t.Fatalf("delete before restore: %v", err)
	}
	req, _ := json.Marshal(map[string]json.RawMessage{"config": snap.config, "state": snap.state})
	resp, err := e.nc.Request("$JS.API.STREAM.RESTORE."+e.stream, req, 10*time.Second)
	if err != nil {
		e.t.Fatalf("restore: %v", err)
	}
	var r struct {
		DeliverSubject string `json:"deliver_subject"`
		Error          any    `json:"error"`
	}
	if err := json.Unmarshal(resp.Data, &r); err != nil || r.Error != nil {
		e.t.Fatalf("restore response %s: %v", resp.Data, err)
	}
	for i, c := range snap.chunks {
		if _, err := e.nc.Request(r.DeliverSubject, c, 10*time.Second); err != nil {
			e.t.Fatalf("restore chunk %d: %v", i, err)
		}
	}
	resp, err = e.nc.Request(r.DeliverSubject, nil, 20*time.Second)
	if err != nil {
		e.t.Fatalf("finish restore: %v", err)
	}
	var done struct {
		Error any `json:"error"`
	}
	if err := json.Unmarshal(resp.Data, &done); err != nil || done.Error != nil {
		e.t.Fatalf("restore result %s: %v", resp.Data, err)
	}
}

// seqStr is a payload naming its order, so tests can assert exact sequences.
func seqStr(prefix string, i int) string { return prefix + strconv.Itoa(i) }
