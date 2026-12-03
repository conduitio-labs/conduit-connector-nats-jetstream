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
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// resumeFixture is a stream with its own subject, a NATS connection for the
// test to publish with, and the source configuration that reads it.
type resumeFixture struct {
	stream  string
	subject string
	conn    *nats.Conn
	cfg     map[string]string
}

func newResumeFixture(t *testing.T) *resumeFixture {
	t.Helper()

	return newResumeFixtureWithLimit(t, 0)
}

// newResumeFixtureWithLimit creates the stream with MaxMsgs set to maxMsgs
// (0: no limit), so retention removes the oldest messages.
func newResumeFixtureWithLimit(t *testing.T, maxMsgs int64) *resumeFixture {
	t.Helper()

	id := uuid.NewString()[:8]
	f := &resumeFixture{
		stream:  "resume-" + id,
		subject: "resume." + id,
	}

	conn, err := test.GetTestConnection()
	if err != nil {
		t.Fatalf("get test connection: %v", err)
	}
	t.Cleanup(conn.Close)
	f.conn = conn

	js, err := conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	cfg := &nats.StreamConfig{Name: f.stream, Subjects: []string{f.subject}}
	if maxMsgs > 0 {
		cfg.MaxMsgs = maxMsgs
	}
	if _, err := js.AddStream(cfg); err != nil {
		t.Fatalf("add stream: %v", err)
	}

	f.cfg = map[string]string{
		"urls":    test.TestURL,
		"subject": f.subject,
		"stream":  f.stream,
	}

	return f
}

// publish publishes payloads "1".."n" (continuing from first) and waits for
// each PubAck, so they have consecutive stream sequences.
func (f *resumeFixture) publish(t *testing.T, first, n int) {
	t.Helper()

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	for p := first; p < first+n; p++ {
		if _, err := js.Publish(f.subject, []byte(strconv.Itoa(p))); err != nil {
			t.Fatalf("publish %d: %v", p, err)
		}
	}
}

// open configures and opens a source at pos. extra overrides configuration.
func (f *resumeFixture) open(t *testing.T, pos opencdc.Position, extra map[string]string) (*Source, error) {
	t.Helper()

	cfg := make(map[string]string, len(f.cfg)+len(extra))
	for k, v := range f.cfg {
		cfg[k] = v
	}
	for k, v := range extra {
		cfg[k] = v
	}

	src := &Source{}
	if err := test.ConfigureSource(context.Background(), src, cfg); err != nil {
		t.Fatalf("configure source: %v", err)
	}

	if err := src.Open(context.Background(), pos); err != nil {
		return nil, err
	}

	t.Cleanup(func() { _ = src.Teardown(context.Background()) })

	return src, nil
}

// readN reads n records, retrying on sdk.ErrBackoffRetry.
func readN(t *testing.T, src *Source, n int) []opencdc.Record {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	recs := make([]opencdc.Record, 0, n)
	for len(recs) < n {
		rec, err := src.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			if ctx.Err() != nil {
				t.Fatalf("read record %d of %d: %v", len(recs)+1, n, ctx.Err())
			}
			time.Sleep(10 * time.Millisecond)

			continue
		}
		if err != nil {
			t.Fatalf("read record %d of %d: %v", len(recs)+1, n, err)
		}
		recs = append(recs, rec)
	}

	return recs
}

// readAvailable reads until the source reports nothing pending for a while.
func readAvailable(t *testing.T, src *Source) []opencdc.Record {
	t.Helper()

	// Fetch needs a context with a deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var recs []opencdc.Record
	idle := time.Now().Add(2 * time.Second)
	for time.Now().Before(idle) {
		rec, err := src.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			time.Sleep(20 * time.Millisecond)

			continue
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		recs = append(recs, rec)
		idle = time.Now().Add(2 * time.Second)
	}

	return recs
}

func payloads(recs []opencdc.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Payload.After.Bytes())
	}

	return out
}

func ackAll(t *testing.T, src *Source, recs []opencdc.Record) {
	t.Helper()

	for _, r := range recs {
		if err := src.Ack(context.Background(), r.Position); err != nil {
			t.Fatalf("ack %s: %v", r.Position, err)
		}
	}
}

func expectPayloads(t *testing.T, what string, got []string, want ...int) {
	t.Helper()

	w := make([]string, len(want))
	for i, p := range want {
		w[i] = strconv.Itoa(p)
	}
	if fmt.Sprint(got) != fmt.Sprint(w) {
		t.Fatalf("%s: got payloads %v, want %v", what, got, w)
	}
}

// TestSource_Resume_AfterRedelivery is the regression test for a resume that
// skipped records. The position used to hold the consumer sequence, which
// grows with every redelivery, and resume treated it as a stream sequence.
// Here three records are nak'd and redelivered (as the disconnect handler and
// Stop do), Conduit acks every record it was given, in order, and the source
// restarts at the last acked position. Every record after that position must
// be delivered, in stream order.
func TestSource_Resume_AfterRedelivery(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 10)

	src, err := f.open(t, nil, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	first := readN(t, src, 3)
	expectPayloads(t, "first read", payloads(first), 1, 2, 3)

	if err := src.iterator.unAckAll(); err != nil {
		t.Fatalf("unAckAll: %v", err)
	}

	// Redeliveries come first, in stream order, then the next new message.
	redelivered := readN(t, src, 4)
	expectPayloads(t, "after nak", payloads(redelivered), 1, 2, 3, 4)

	// Conduit acks every record it received, in the order it received them.
	ackAll(t, src, first)
	ackAll(t, src, redelivered)
	last := redelivered[len(redelivered)-1].Position

	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	resumed, err := f.open(t, last, nil)
	if err != nil {
		t.Fatalf("reopen at %s: %v", last, err)
	}

	expectPayloads(t, "after resume at "+string(last), payloads(readAvailable(t, resumed)), 5, 6, 7, 8, 9, 10)
}

// TestSource_Resume_LegacyPosition is the upgrade test from connector v0.3.x,
// which wrote {"opt_seq":N} positions holding a consumer sequence. With the
// default legacyPosition "fail" the source stops with a coded error; with
// "replay" it re-reads the stream from its first message and skips nothing.
// The stream here has redeliveries in its history, which is when opt_seq is
// ahead of the stream sequence of the last acked record.
func TestSource_Resume_LegacyPosition(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 10)

	// Written by v0.3.x after three redeliveries: opt_seq 7 was stream seq 4.
	legacy := opencdc.Position(`{"opt_seq":7}`)

	t.Run("fail", func(t *testing.T) {
		_, err := f.open(t, legacy, nil)

		var coded *CodedError
		if !errors.As(err, &coded) || coded.Code != CodePositionLegacy {
			t.Fatalf("open at %s: got error %v, want code %s", legacy, err, CodePositionLegacy)
		}
	})

	t.Run("replay", func(t *testing.T) {
		// deliverPolicy "new" must not apply to a replay: it would skip the
		// whole stream.
		src, err := f.open(t, legacy, map[string]string{"legacyPosition": "replay", "deliverPolicy": "new"})
		if err != nil {
			t.Fatalf("open at %s: %v", legacy, err)
		}

		recs := readAvailable(t, src)
		expectPayloads(t, "replay", payloads(recs), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)

		// Positions written after the replay are in the current format.
		parsed, err := parsePosition(recs[len(recs)-1].Position)
		if err != nil || parsed.position.StreamSeq != 10 {
			t.Fatalf("position after replay: %s (err %v), want stream sequence 10", recs[len(recs)-1].Position, err)
		}
	})
}

// TestSource_Resume_LegacyPositionRetention covers a legacy replay on a
// stream whose retention already removed its first messages. "replay" must
// not silently start at the first message left: the old position cannot
// tell whether the removed messages were read. "replayRetained" is the
// explicit opt-in to start there.
func TestSource_Resume_LegacyPositionRetention(t *testing.T) {
	f := newResumeFixtureWithLimit(t, 5)
	f.publish(t, 1, 10) // retention keeps 6..10

	legacy := opencdc.Position(`{"opt_seq":3}`)

	t.Run("replay", func(t *testing.T) {
		_, err := f.open(t, legacy, map[string]string{"legacyPosition": "replay"})

		var coded *CodedError
		if !errors.As(err, &coded) || coded.Code != CodePositionLegacyHistoryGone {
			t.Fatalf("open at %s: got error %v, want code %s", legacy, err, CodePositionLegacyHistoryGone)
		}
	})

	t.Run("replayRetained", func(t *testing.T) {
		src, err := f.open(t, legacy, map[string]string{"legacyPosition": "replayRetained"})
		if err != nil {
			t.Fatalf("open at %s: %v", legacy, err)
		}
		expectPayloads(t, "replayRetained", payloads(readAvailable(t, src)), 6, 7, 8, 9, 10)
	})
}
