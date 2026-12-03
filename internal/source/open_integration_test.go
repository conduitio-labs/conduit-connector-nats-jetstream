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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/nats-io/nats.go/jetstream"
)

// readSome publishes n messages of the subject, opens a fresh source, reads
// them and tears it down. It returns the records.
func readSome(t *testing.T, e *env, n int) []opencdc.Record {
	t.Helper()
	for i := 1; i <= n; i++ {
		e.pub(e.subj, seqStr("a", i))
	}
	src := e.mustOpen(nil, srcOpts{})
	recs := readN(t, src, n)
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	return recs
}

func TestOpen_StreamDeleted(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 2)
		if err := e.js.DeleteStream(e.ctx(), e.stream); err != nil {
			t.Fatal(err)
		}
		_, err := e.open(lastPos(recs), srcOpts{})
		expectCode(t, err, CodeStreamNotFound)
	})
}

func TestOpen_StreamRecreated(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 3)
		cfg := e.info().Config
		if err := e.js.DeleteStream(e.ctx(), e.stream); err != nil {
			t.Fatal(err)
		}
		if _, err := e.js.CreateStream(e.ctx(), cfg); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 8; i++ {
			e.pub(e.subj, seqStr("n", i))
		}
		_, err := e.open(lastPos(recs), srcOpts{})
		expectCode(t, err, CodeStreamRecreated)
	})
}

// The message at the frontier is gone on the recreated stream: only the
// creation time tells it apart, and no token is offered.
func TestOpen_StreamRecreated_PositionMessageGone(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 3)
		f := posFrontier(t, lastPos(recs))
		cfg := e.info().Config
		_ = e.js.DeleteStream(e.ctx(), e.stream)
		if _, err := e.js.CreateStream(e.ctx(), cfg); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 8; i++ {
			e.pub(e.subj, seqStr("n", i))
		}
		e.deleteMsg(f.Seq)
		_, err := e.open(lastPos(recs), srcOpts{})
		expectCode(t, err, CodeStreamRecreated)
		if coded := asCoded(err); coded != nil && coded.Token != "" {
			t.Fatalf("a token was offered for %s", coded.Code)
		}
	})
}

func TestOpen_StreamRestored(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		snap := e.backup()
		for i := 4; i <= 6; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(nil, srcOpts{})
		all := readN(t, src, 6)
		_ = src.Teardown(context.Background())
		e.restore(snap) // back to 1..3, Created kept
		for i := 1; i <= 4; i++ {
			e.pub(e.subj, seqStr("r", i)) // reuses 4..7
		}
		_, err := e.open(lastPos(all), srcOpts{})
		expectCode(t, err, CodeStreamRecreated)
	})
}

func TestOpen_PositionPastLastSeq(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 3)
		p, _ := parsePosition(lastPos(recs))
		p.pos.StreamSeq += 5
		p.pos.Frontier.Seq += 5
		pos, err := p.pos.marshal()
		if err != nil {
			t.Fatal(err)
		}
		_, err = e.open(pos, srcOpts{})
		expectCode(t, err, CodeStreamRecreated)
	})
}

func TestOpen_Truncated_Purge(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 5; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(nil, srcOpts{})
		recs := readN(t, src, 2)
		_ = src.Teardown(context.Background())
		s, _ := e.js.Stream(e.ctx(), e.stream)
		if err := s.Purge(e.ctx()); err != nil {
			t.Fatal(err)
		}
		e.pub(e.subj, "a6")
		_, err := e.open(lastPos(recs), srcOpts{})
		expectCode(t, err, CodeStreamTruncated, CodePositionUnverifiable)
	})
}

func TestOpen_Truncated_Limits(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxMsgs = 3 }, func(t *testing.T, e *env) {
		recs := readSome(t, e, 1)
		for i := 2; i <= 8; i++ {
			e.pub(e.subj, seqStr("a", i)) // 2..5 age out unread
		}
		_, err := e.open(lastPos(recs), srcOpts{})
		expectCode(t, err, CodeStreamTruncated, CodePositionUnverifiable)
	})
}

// Messages at and before the position aged out normally: the frontier's
// message is gone only if nothing newer proves continuity; here the
// frontier's own message survives.
func TestOpen_PrefixAgedOut(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 3)
		s, _ := e.js.Stream(e.ctx(), e.stream)
		if err := s.Purge(e.ctx(), jetstream.WithPurgeSequence(3)); err != nil {
			t.Fatal(err)
		}
		e.pub(e.subj, "a4")
		src := e.mustOpen(lastPos(recs), srcOpts{})
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after restart", got, "a4")
	})
}

// Conduit's stored position lags what was read; two restarts at the same
// position both resume, because nothing is acked on the server.
func TestOpen_PositionLags_TwoRestarts(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 4; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(nil, srcOpts{})
		recs := readN(t, src, 4)
		_ = src.Teardown(context.Background())
		stored := recs[1].Position
		for restart := 1; restart <= 2; restart++ {
			src := e.mustOpen(stored, srcOpts{})
			got, err := read(t, src, 1500*time.Millisecond)
			if err != nil {
				t.Fatalf("restart %d: %v", restart, err)
			}
			expectPayloads(t, "restart", got, "a3", "a4")
			_ = src.Teardown(context.Background())
		}
	})
}

func TestOpen_RetentionUnsupported(t *testing.T) {
	for _, r := range []jetstream.RetentionPolicy{jetstream.InterestPolicy, jetstream.WorkQueuePolicy} {
		t.Run(r.String(), func(t *testing.T) {
			forEachTarget(t, func(c *jetstream.StreamConfig) { c.Retention = r }, func(t *testing.T, e *env) {
				_, err := e.open(nil, srcOpts{})
				expectCode(t, err, CodeRetentionUnsupported)
			})
		})
	}
}

func TestOpen_PerSubjectLimitsRefused(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxMsgsPerSubject = 1 }, func(t *testing.T, e *env) {
		_, err := e.open(nil, srcOpts{})
		expectCode(t, err, CodePerSubjectLimits)
	})
}

func TestOpen_SubjectChanged(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 2)
		_, err := e.open(lastPos(recs), srcOpts{cfg: map[string]string{"subject": e.other}})
		expectCode(t, err, CodePositionSubjectMismatch)
	})
}

func TestOpen_SubjectNotBound(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		_, err := e.open(nil, srcOpts{cfg: map[string]string{"subject": "elsewhere.a"}})
		expectCode(t, err, CodeSubjectNotBound)
	})
}

func TestOpen_NeverWrittenStream(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		src := e.mustOpen(nil, srcOpts{})
		e.pub(e.subj, "a1")
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "first message", got, "a1")
	})
}

func TestOpen_EmptiedStream(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		s, _ := e.js.Stream(e.ctx(), e.stream)
		if err := s.Purge(e.ctx()); err != nil {
			t.Fatal(err)
		}
		src := e.mustOpen(nil, srcOpts{})
		e.pub(e.subj, "a2")
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after purge", got, "a2")
	})
}

// The stream aged out completely while the pipeline was stopped, exactly at
// the frontier: LastSeq and LastTime prove continuity.
func TestOpen_AgedOutEmpty_Continuous(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxAge = 3 * time.Second }, func(t *testing.T, e *env) {
		recs := readSome(t, e, 2)
		waitFor(t, "age-out", 10*time.Second, func() bool { return e.info().State.Msgs == 0 })
		src := e.mustOpen(lastPos(recs), srcOpts{})
		e.pub(e.subj, "a3")
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after age-out", got, "a3")
	})
}

// The record's own message is gone but the frontier (advanced to another
// subject's newer message) is present.
func TestOpen_PositionMessageAgedOut_FrontierPresent(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		e.pub(e.other, "b2")
		src := e.mustOpen(nil, srcOpts{})
		recs := readN(t, src, 1)
		_, _ = read(t, src, 1200*time.Millisecond) // let F advance to 2
		_ = src.Teardown(context.Background())
		f := posFrontier(t, lastPos(recs))
		if f.Seq != 2 {
			t.Skipf("frontier stored with the record is %d; the record was the fetch's last before b2 arrived", f.Seq)
		}
		e.deleteMsg(1)
		e.mustOpen(lastPos(recs), srcOpts{})
	})
}

// The subject was quiet longer than MaxAge while another subject kept
// publishing: at restart nothing proves continuity, and the source stops with
// a token.
func TestOpen_QuietSubjectAgedOut(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxAge = 3 * time.Second }, func(t *testing.T, e *env) {
		recs := readSome(t, e, 1)
		stop := time.Now().Add(4500 * time.Millisecond)
		for time.Now().Before(stop) {
			e.pub(e.other, "b")
			time.Sleep(100 * time.Millisecond)
		}
		_, err := e.open(lastPos(recs), srcOpts{})
		expectCode(t, err, CodePositionUnverifiable, CodeStreamTruncated)
		_ = tokenOf(t, err)
	})
}

func TestOpen_ServerTooOld(t *testing.T) {
	e := &env{t: t, tgt: target{name: "2.8", url: "nats://127.0.0.1:4224"}, stream: "S28", subj: "s28.a"}
	_, err := e.open(nil, srcOpts{})
	expectCode(t, err, CodeServerUnsupported)
}

func posFrontier(t *testing.T, p opencdc.Position) frontier {
	t.Helper()
	parsed, err := parsePosition(p)
	if err != nil {
		t.Fatalf("parse position: %v", err)
	}

	return parsed.pos.Frontier
}

func asCoded(err error) *CodedError {
	var c *CodedError
	if errors.As(err, &c) {
		return c
	}

	return nil
}
