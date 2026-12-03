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
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// noAdv opens without advisory subscriptions, so verify's own detection is
// what the test exercises.
var noAdv = srcOpts{noAdvisories: true}

func TestRead_StreamDeletedWhileRunning(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		_ = e.js.DeleteStream(e.ctx(), e.stream)
		_, err := read(t, src, 3*time.Second)
		expectCode(t, err, CodeStreamNotFound)
	})
}

func TestRead_StreamRecreatedWhileRunning(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 5; i++ {
			e.pub(e.subj, seqStr("old", i))
		}
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 5)
		cfg := e.info().Config
		_ = e.js.DeleteStream(e.ctx(), e.stream)
		if _, err := e.js.CreateStream(e.ctx(), cfg); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 8; i++ {
			e.pub(e.subj, seqStr("new", i))
		}
		got, err := read(t, src, 3*time.Second)
		if len(got) > 0 {
			t.Fatalf("records of the recreated stream were returned: %v", payloads(got))
		}
		expectCode(t, err, CodeStreamRecreated, CodeStreamNotFound)
	})
}

func TestRead_StreamRestoredWhileRunning(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		snap := e.backup()
		for i := 4; i <= 6; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 6)
		e.restore(snap)
		for i := 1; i <= 4; i++ {
			e.pub(e.subj, seqStr("r", i))
		}
		got, err := read(t, src, 3*time.Second)
		if len(got) > 0 {
			t.Fatalf("records of the restored history were returned: %v", payloads(got))
		}
		expectCode(t, err, CodeStreamRecreated, CodeStreamNotFound)
	})
}

// The review's sequence: the source is caught up and idle when the stream is
// restored; the ordered consumer resets to consumer sequence 1 before its
// first delivery. verify on the empty fetches must catch it before any record
// of the new history is returned.
func TestRead_StreamRestoredWhileIdle(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("old", i))
		}
		snap := e.backup()
		e.pub(e.subj, "later1")
		e.pub(e.subj, "later2")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 5)
		_, _ = read(t, src, 1200*time.Millisecond) // idle fetches
		e.restore(snap)
		_, err := read(t, src, 3*time.Second)
		expectCode(t, err, CodeStreamRecreated, CodeStreamNotFound)
	})
}

func TestRead_StreamRestoredWhileIdle_FastPublish(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("old", i))
		}
		snap := e.backup()
		e.pub(e.subj, "later1")
		e.pub(e.subj, "later2")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 5)
		e.restore(snap)
		for i := 1; i <= 4; i++ {
			e.pub(e.subj, seqStr("new", i))
		}
		got, err := read(t, src, 3*time.Second)
		if len(got) > 0 {
			t.Fatalf("records of the restored history were returned: %v", payloads(got))
		}
		expectCode(t, err, CodeStreamRecreated, CodeStreamNotFound)
	})
}

// A restore between verify's first and last stream reads, to a snapshot
// that still holds F: the history went backwards inside one verify. Check 1
// must stop the source in that same Read, before F could be advanced to a
// sequence the restored stream does not have.
func TestRead_RestoreBetweenReads(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		snap := e.backup()
		fired := false
		armed := false
		o := noAdv
		o.hook = func(step string) {
			switch {
			case step == "beforeA" && armed:
				e.pub(e.other, "b2") // after the snapshot: A sees LastSeq 3
				e.pub(e.other, "b3")
			case step == "afterA" && armed:
				armed = false
				e.restore(snap) // back to LastSeq 1, F (1) still there
				fired = true
			}
		}
		src := e.mustOpen(nil, o)
		readN(t, src, 1)
		armed = true
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		var err error
		for !fired && ctx.Err() == nil {
			_, err = src.Read(ctx)
		}
		expectCode(t, err, CodeStreamRecreated, CodeStreamNotFound)
	})
}

// Undelivered subject messages removed before the source read them.
func TestRead_GapWhileRunning_DeleteMsg(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		s2 := e.pub(e.subj, "a2")
		e.pub(e.subj, "a3")
		e.deleteMsg(s2)
		got, err := read(t, src, 3*time.Second)
		if len(got) > 0 {
			t.Fatalf("returned %v past the gap", payloads(got))
		}
		expectCode(t, err, CodeStreamTruncated, CodeStateInconsistent)
	})
}

func TestRead_GapWhileRunning_MaxMsgs(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxMsgs = 3 }, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		for i := 2; i <= 8; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		got, err := read(t, src, 3*time.Second)
		if len(got) > 0 {
			t.Fatalf("returned %v past the gap", payloads(got))
		}
		expectCode(t, err, CodeStreamTruncated, CodePositionUnverifiable)
	})
}

func TestRead_GapWhileRunning_PurgeSubject(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		e.pub(e.subj, "a2")
		e.pub(e.other, "b3")
		e.pub(e.subj, "a4")
		s, _ := e.js.Stream(e.ctx(), e.stream)
		if err := s.Purge(e.ctx(), jetstream.WithPurgeSubject(e.subj), jetstream.WithPurgeKeep(1)); err != nil {
			t.Fatal(err)
		}
		got, err := read(t, src, 3*time.Second)
		if len(got) > 0 {
			t.Fatalf("returned %v past the gap", payloads(got))
		}
		// The purge also removed a1, the message at F, so the identity proof
		// can fail before the coverage check: either code fails closed.
		expectCode(t, err, CodeStreamTruncated, CodeStateInconsistent, CodePositionUnverifiable)
	})
}

// An operator deletes another subject's message above F: the source cannot
// see a removed message's subject, so it fails closed.
func TestRead_OtherSubjectDeleted_FailsClosed(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		b := e.pub(e.other, "b2")
		e.pub(e.other, "b3")
		e.deleteMsg(b)
		e.pub(e.subj, "a4")
		_, err := read(t, src, 3*time.Second)
		expectCode(t, err, CodeStreamTruncated, CodeStateInconsistent)
	})
}

// A contiguous batch whose first message ages out after delivery is not a
// gap.
func TestRead_ContiguousBatchAgedOut(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxMsgs = 3 }, func(t *testing.T, e *env) {
		armed := false
		o := noAdv
		o.hook = func(step string) {
			if step == "beforeA" && armed {
				armed = false
				e.pub(e.other, "b4") // ages out a1, which was just delivered
			}
		}
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(nil, o)
		armed = true // fire on the first fetch's verify, not on Open's
		got, err := read(t, src, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "batch", got, "a1", "a2", "a3")
	})
}

// The subject is quiet for longer than MaxAge while another subject keeps
// publishing: no false truncation while running.
func TestRead_QuietSubject_NoFalseTruncation(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxAge = 3 * time.Second }, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			for ctx.Err() == nil {
				_, _ = e.js.Publish(ctx, e.other, []byte("b"))
				time.Sleep(100 * time.Millisecond)
			}
		}()
		if _, err := read(t, src, 5*time.Second); err != nil {
			t.Fatalf("while quiet: %v", err)
		}
		e.pub(e.subj, "a2")
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after the quiet period", got, "a2")
	})
}

// The whole stream ages out while running, then a message is published.
func TestRead_StreamAgedOutEmptyThenPublish(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) { c.MaxAge = 3 * time.Second }, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		e.pub(e.other, "b2")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		if _, err := read(t, src, 5*time.Second); err != nil { // ages out empty
			t.Fatalf("while empty: %v", err)
		}
		e.pub(e.other, "b3")
		e.pub(e.subj, "a4")
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after the stream aged out empty", got, "a4")
	})
}

// next_by_subj sees an undelivered subject message even after the subject's
// newest message was deleted between verify's reads.
func TestRead_AdvanceRace_SubjectLastDeleted(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		step := 0
		o := noAdv
		o.hook = func(s string) {
			switch {
			case s == "beforeA" && step == 1:
				e.pub(e.subj, "a2") // undelivered: the fetch already returned
				e.pub(e.other, "b3")
				step = 2
			case s == "afterA" && step == 2:
				seq := e.pub(e.subj, "a4")
				e.deleteMsg(seq)
				step = 3
			}
		}
		src := e.mustOpen(nil, o)
		readN(t, src, 1)
		step = 1
		got, err := read(t, src, 2*time.Second)
		// next_by_subj finds a2, so F never moves past it. a4 was a message of
		// the subject deleted before it was delivered: that is reported
		// (truncated naming 4), or on 2.9 memory storage, where the deleted
		// tail is hidden, state_inconsistent. What must never happen is a
		// silent stop with a2 undelivered.
		if err == nil {
			expectPayloads(t, "after the race", got, "a2")

			return
		}
		expectCode(t, err, CodeStreamTruncated, CodeStateInconsistent)
		if c := asCoded(err); c.Code == CodeStreamTruncated && !strings.Contains(c.Msg, "4") {
			t.Fatalf("truncated does not name the deleted a4: %v", err)
		}
	})
}

func TestRead_AdvanceRace_DeleteBetweenCalls(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		step := 0
		var m uint64
		o := noAdv
		o.hook = func(s string) {
			switch {
			case s == "beforeA" && step == 1:
				m = e.pub(e.subj, "a2")
				e.pub(e.other, "b3")
				step = 2
			case s == "afterA" && step == 2:
				e.deleteMsg(m)
				step = 3
			}
		}
		src := e.mustOpen(nil, o)
		readN(t, src, 1)
		step = 1
		_, err := read(t, src, 2*time.Second)
		expectCode(t, err, CodeStreamTruncated, CodeStateInconsistent)
	})
}

func TestRead_AdvanceRace_PublishBetweenCalls(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		step := 0
		o := noAdv
		o.hook = func(s string) {
			if s == "afterA" && step == 1 {
				e.pub(e.subj, "a2")
				step = 2
			}
		}
		src := e.mustOpen(nil, o)
		readN(t, src, 1)
		step = 1
		got, err := read(t, src, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after the race", got, "a2")
	})
}

// On 2.9 memory storage a deleted tail message is hidden from the deleted
// list; check 2 fails closed. Elsewhere the deletion is visible and the
// undelivered message is reported as truncated.
func TestRead_HiddenTailDelete(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		e.deleteMsg(e.pub(e.subj, "a2"))
		_, err := read(t, src, 2*time.Second)
		if e.tgt.name == "2.9-memory" {
			expectCode(t, err, CodeStateInconsistent)

			return
		}
		expectCode(t, err, CodeStreamTruncated)
	})
}

func TestRead_RetentionChangedWhileRunning(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		if err := e.update(func(c *jetstream.StreamConfig) { c.Retention = jetstream.InterestPolicy }); err != nil {
			t.Skipf("server refuses the retention change (%v); nothing to detect", err)
		}
		_, err := read(t, src, 2*time.Second)
		expectCode(t, err, CodeRetentionUnsupported)
	})
}

func TestRead_PerSubjectLimitsAddedWhileRunning(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		if err := e.update(func(c *jetstream.StreamConfig) { c.MaxMsgsPerSubject = 5 }); err != nil {
			t.Fatal(err)
		}
		_, err := read(t, src, 2*time.Second)
		expectCode(t, err, CodePerSubjectLimits)
	})
}

func TestRead_SubjectUnboundWhileRunning(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		if err := e.update(func(c *jetstream.StreamConfig) { c.Subjects = []string{e.other} }); err != nil {
			t.Fatal(err)
		}
		_, err := read(t, src, 2*time.Second)
		expectCode(t, err, CodeSubjectNotBound)
	})
}

func TestRead_DiscardNewPerSubject(t *testing.T) {
	forEachTarget(t, func(c *jetstream.StreamConfig) {
		c.MaxMsgsPerSubject = 2
		c.Discard = jetstream.DiscardNew
		c.DiscardNewPerSubject = true
		c.MaxMsgs = 1000
	}, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		e.pub(e.subj, "a2")
		if _, err := e.js.Publish(e.ctx(), e.subj, []byte("a3")); err == nil {
			t.Fatal("publisher was not refused at the per-subject limit")
		}
		src := e.mustOpen(nil, noAdv)
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "stored messages", got, "a1", "a2")
	})
}

func TestRead_SealedStream(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		e.pub(e.subj, "a2")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		if err := e.update(func(c *jetstream.StreamConfig) { c.Sealed = true }); err != nil {
			t.Skipf("seal: %v", err)
		}
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "sealed", got, "a2")
	})
}

func TestRead_TwoSourcesIndependent(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		one := e.mustOpen(nil, noAdv)
		two := e.mustOpen(nil, noAdv)
		expectPayloads(t, "one", readN(t, one, 3), "a1", "a2", "a3")
		expectPayloads(t, "two", readN(t, two, 3), "a1", "a2", "a3")
	})
}

func TestRead_NextBySubject_FilterForms(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.prefix+".x.1", "x1")
		e.pub(e.other, "b2")
		e.pub(e.prefix+".x.2", "x3")
		for _, filter := range []string{e.prefix + ".x.*", e.prefix + ".x.>"} {
			src := e.mustOpen(nil, srcOpts{noAdvisories: true, cfg: map[string]string{"subject": filter}})
			got, err := read(t, src, 1500*time.Millisecond)
			if err != nil {
				t.Fatalf("%s: %v", filter, err)
			}
			expectPayloads(t, filter, got, "x1", "x3")
		}
	})
}
