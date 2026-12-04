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
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go/jetstream"
)

// propertyIterations is the number of generated histories per target:
// bounded for CI, raised for the nightly run (NATS_PROPERTY_ITERATIONS).
func propertyIterations() int {
	if n, err := strconv.Atoi(os.Getenv("NATS_PROPERTY_ITERATIONS")); err == nil && n > 0 {
		return n
	}

	return 6
}

// TestProperty_NoSkipOrderedFailClosed runs generated histories against the
// real servers: random publishes to the subject and to another subject,
// deletes, subject purges with keep, full purges, stream recreates, snapshot
// and restore (file storage only), age-out (MaxMsgs), reads with a random
// acknowledged prefix, and restarts from the stored position, with operations
// also injected between verify's three server reads. Properties, for every
// history:
//
//   - ordering: the source returns the subject's messages in strictly
//     increasing stream sequence within a run, and after a restart starts
//     after the stored position;
//   - no skip: between two consecutive returned records (or the stored
//     position and the first record of a run) no published message of the
//     subject exists that was not returned. Such a message was removed before
//     it was read, and the source must have stopped instead;
//   - no skipped tail: after every restart and at the end of the history a
//     sentinel is published to the subject and must be returned (or the
//     source must stop), so a frontier that silently moved past an unread,
//     removed message is caught even when no later record would have been;
//   - replaced stream: after a recreate, or a restore to a snapshot older than
//     a record this run already returned, the source must stop before it
//     returns another record (a new pipeline, opened with no stored position,
//     starts over);
//   - fail closed: any stop is one of the source's coded errors.
//
// What memory storage cannot generate: snapshots ("snapshot failed: no impl")
// and therefore restores, and a file snapshot cannot be restored as a memory
// stream either ("memory streams do not support snapshots"). Memory histories
// still get recreates and purges.
//
// A restore loses the messages published after the snapshot. When the source
// had not returned them, that loss is the restore residual DeVaris accepted
// (conduitio-labs/conduit-connector-nats-jetstream#217,
// issuecomment-7390929966), so the oracle drops them; it still requires every
// message published after the restore to be returned.
//
// A stop ends the history (that is the fail-closed outcome). Each history is
// logged with its seed for reproduction (NATS_PROPERTY_SEED).
func TestProperty_NoSkipOrderedFailClosed(t *testing.T) {
	seed := time.Now().UnixNano()
	if s, err := strconv.ParseInt(os.Getenv("NATS_PROPERTY_SEED"), 10, 64); err == nil {
		seed = s
	}
	iterations := propertyIterations()
	for _, tgt := range targets {
		t.Run(tgt.name, func(t *testing.T) {
			t.Parallel()
			var ends, restarts int
			for i := range iterations {
				s := seed + int64(i)
				// Every third history is calm: nothing removes or replaces a
				// message, so it must run to the end without a stop, through
				// restarts and the end sentinel.
				calm := i%3 == 0
				t.Run(strconv.Itoa(i), func(t *testing.T) {
					t.Logf("seed %d calm=%v", s, calm)
					h := runHistory(t, tgt, rand.New(rand.NewSource(s)), calm) //nolint:gosec // test generator
					ends += h.endSentinels
					restarts += h.restartSentinels
				})
			}
			t.Logf("sentinels reached: %d at the end of a history, %d after a restart", ends, restarts)
			// Fails if the no-stop path stops being exercised, so the
			// coverage cannot fall to zero silently.
			if ends < 1 {
				t.Errorf("no history reached its end sentinel (%d histories)", iterations)
			}
		})
	}
}

type history struct {
	t   *testing.T
	e   *env
	rng *rand.Rand

	published map[uint64]string // subject messages: seq -> payload
	src       *Source
	stored    opencdc.Position
	boundary  uint64           // last returned (or stored) subject sequence in this run
	pending   []opencdc.Record // returned, not yet acknowledged
	stops     map[string]int

	// mustStop is set when the stream was replaced under the source; any
	// record returned before a stop is a violation.
	mustStop bool
	cfg      jetstream.StreamConfig
	snap     *streamSnapshot
	snapLast uint64
	snapPub  map[uint64]string

	// calm histories remove and replace nothing, so any stop is a false stop.
	calm             bool
	endSentinels     int
	restartSentinels int
}

func runHistory(t *testing.T, tgt target, rng *rand.Rand, calm bool) *history {
	// Small enough that age-out happens in some histories. Calm histories
	// have no limit, so nothing unread ages out.
	maxMsgs := int64(15 + rng.Intn(60))
	if calm {
		maxMsgs = -1
	}
	e := newEnv(t, tgt, func(c *jetstream.StreamConfig) { c.MaxMsgs = maxMsgs })
	h := &history{t: t, e: e, rng: rng, published: map[uint64]string{}, stops: map[string]int{}, calm: calm}
	h.cfg = e.info().Config
	if !h.open() {
		return h
	}
	if calm {
		h.runCalm()

		return h
	}
	// Random structural operations are rare (most histories stop before
	// one), so every history also gets one forced, early: a purge, a full
	// purge, a recreate or (file storage) a restore to a snapshot taken at
	// the start.
	forced := []int{opPurgeSubject, opPurgeAll, opRecreate}
	if e.tgt.storage == jetstream.FileStorage {
		forced = append(forced, opRestore, opRestore) // the case only file storage has
	}
	forcedOp := forced[rng.Intn(len(forced))]
	// Early, because most histories stop within a few steps (age-out or a
	// delete of an unread message).
	forcedStep := 1 + rng.Intn(4)
	if forcedOp == opRestore {
		h.structural(opSnapshot)
	}
	h.runSteps(forcedStep, forcedOp)

	return h
}

// runCalm publishes, reads and restarts only (the injector only publishes),
// then requires the end sentinel.
func (h *history) runCalm() {
	h.t.Helper()
	for range 40 {
		switch op := h.rng.Intn(10); {
		case op < 4:
			h.publish(h.e.subj)
		case op < 6:
			h.publish(h.e.other)
		case op < 9:
			if !h.read() {
				return
			}
		default:
			if !h.restart() {
				return
			}
		}
	}
	h.ack()
	_ = h.src.Teardown(context.Background())
	if h.open() && h.sentinel() {
		h.endSentinels++
		h.t.Log("history completed without a stop")
	}
}

func (h *history) restart() bool {
	h.ack()
	_ = h.src.Teardown(context.Background())
	if !h.open() || !h.sentinel() {
		return false
	}
	h.restartSentinels++

	return true
}

func (h *history) runSteps(forcedStep, forcedOp int) {
	h.t.Helper()
	e, rng := h.e, h.rng
	for step := 0; step < 40; step++ {
		if step == forcedStep {
			h.structural(forcedOp)
		}
		switch op := rng.Intn(11); {
		case op < 3:
			h.publish(e.subj)
		case op < 5:
			h.publish(e.other)
		case op < 6:
			if rng.Intn(3) == 0 { // deletes end most histories: keep them rarer
				h.deleteRandom()
			} else {
				h.publish(e.subj)
			}
		case op < 9:
			if !h.read() {
				return
			}
		case op < 10:
			if !h.restart() {
				return
			}
		default:
			if rng.Intn(3) == 0 { // these end most histories too
				h.structural(rng.Intn(opCount))
			} else {
				h.publish(e.subj)
			}
		}
	}
	h.ack()
	_ = h.src.Teardown(context.Background())
	if h.open() && h.sentinel() {
		h.endSentinels++
		h.t.Log("history completed without a stop")
	}
}

const (
	opPurgeSubject = iota
	opPurgeAll
	opRecreate
	opSnapshot
	opRestore
	opCount
)

// structural purges, recreates, snapshots or restores the stream. Snapshot
// and restore are file storage only; on memory they publish instead.
func (h *history) structural(op int) {
	h.t.Helper()
	ctx := h.e.ctx()
	s, err := h.e.js.Stream(ctx, h.e.stream)
	if err != nil {
		h.t.Fatal(err)
	}
	file := h.e.tgt.storage == jetstream.FileStorage
	switch {
	case op == opPurgeSubject:
		// Purged messages count as published: an unread one must not be
		// skipped silently.
		if err := s.Purge(ctx, jetstream.WithPurgeSubject(h.e.subj),
			jetstream.WithPurgeKeep(h.rng.Uint64()%3)); err != nil {
			h.t.Fatalf("purge subject: %v", err)
		}
		h.t.Log("purged the subject")
	case op == opPurgeAll:
		if err := s.Purge(ctx); err != nil {
			h.t.Fatalf("purge: %v", err)
		}
		h.t.Log("purged the stream")
	case op == opRecreate:
		if err := h.e.js.DeleteStream(ctx, h.e.stream); err != nil {
			h.t.Fatalf("delete: %v", err)
		}
		if _, err := h.e.js.CreateStream(ctx, h.cfg); err != nil {
			h.t.Fatalf("recreate: %v", err)
		}
		h.published = map[uint64]string{}
		h.mustStop = true
		h.t.Log("recreated the stream")
	case op == opSnapshot && file:
		h.snap = h.e.backup()
		h.snapLast = h.e.info().State.LastSeq
		h.snapPub = map[uint64]string{}
		for seq, p := range h.published {
			if seq <= h.snapLast {
				h.snapPub[seq] = p
			}
		}
	case op == opRestore && file && h.snap != nil:
		h.e.restore(h.snap)
		h.published = maps.Clone(h.snapPub)
		if h.boundary > h.snapLast {
			h.mustStop = true
		}
		h.t.Logf("restored to the snapshot at last seq %d (boundary %d)", h.snapLast, h.boundary)
	default:
		h.publish(h.e.subj)
	}
}

// sentinel publishes a message to the subject and requires the source to
// return it (checking every record on the way) or to stop.
func (h *history) sentinel() bool {
	h.t.Helper()
	seq := h.e.pub(h.e.subj, "sentinel")
	h.published[seq] = "sentinel"
	for range 5 {
		if !h.read() {
			return false
		}
		if h.boundary >= seq && !h.mustStop {
			return true
		}
	}
	h.t.Fatalf("no skipped tail: the sentinel at seq %d was never returned and the source did not stop", seq)

	return false
}

func (h *history) publish(subject string) {
	seq := h.e.pub(subject, "p"+strconv.Itoa(len(h.published)+h.rng.Intn(1000)))
	if subject == h.e.subj {
		h.published[seq] = "x"
	}
}

func (h *history) deleteRandom() {
	info := h.e.info()
	if info.State.Msgs == 0 {
		return
	}
	span := info.State.LastSeq - info.State.FirstSeq + 1
	seq := info.State.FirstSeq + h.rng.Uint64()%span
	s, err := h.e.js.Stream(h.e.ctx(), h.e.stream)
	if err != nil {
		h.t.Fatal(err)
	}
	_ = s.DeleteMsg(h.e.ctx(), seq) // may already be gone
}

// injector runs random operations between verify's reads.
func (h *history) injector() func(string) {
	return func(string) {
		if h.rng.Intn(4) != 0 {
			return
		}
		op := h.rng.Intn(6)
		if h.calm && op == 5 {
			op = 0 // calm: no deletes
		}
		switch op {
		case 0:
			h.publish(h.e.subj)
		case 1, 2, 3, 4:
			h.publish(h.e.other)
		default:
			h.deleteRandom()
		}
	}
}

func (h *history) open() bool {
	h.t.Helper()
	src, err := h.e.open(h.stored, srcOpts{noAdvisories: true, hook: h.injector()})
	h.src = src
	h.pending = nil
	h.boundary = 0
	if h.stored == nil {
		h.mustStop = false // a new pipeline starts over
		// No stored position: a new pipeline starts at the stream's first
		// message (deliverPolicy all). Messages removed before that were
		// never part of this pipeline's history.
		if first := h.e.info().State.FirstSeq; first > 0 {
			h.boundary = first - 1
		}
	} else {
		p, perr := parsePosition(h.stored)
		if perr != nil {
			h.t.Fatal(perr)
		}
		h.boundary = p.pos.StreamSeq
	}
	if err != nil {
		h.stop(err)

		return false
	}

	return true
}

// read reads until the source has nothing more, checking every returned
// record. It returns false when the source stopped.
func (h *history) read() bool {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		rec, err := h.src.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			return true
		}
		if err != nil {
			h.stop(err)

			return false
		}
		p, perr := parsePosition(rec.Position)
		if perr != nil {
			h.t.Fatal(perr)
		}
		seq := p.pos.StreamSeq
		if h.mustStop {
			h.t.Fatalf("replaced stream: returned seq %d after the stream was recreated or restored behind "+
				"this run, and the source did not stop", seq)
		}
		if seq <= h.boundary {
			h.t.Fatalf("ordering: returned seq %d after %d", seq, h.boundary)
		}
		var skipped []uint64
		for s := range h.published {
			if s > h.boundary && s < seq {
				skipped = append(skipped, s)
			}
		}
		if len(skipped) > 0 {
			slices.Sort(skipped)
			h.t.Fatalf("no-skip: returned seq %d after %d; subject messages %v were published and never "+
				"returned, and the source did not stop", seq, h.boundary, skipped)
		}
		h.boundary = seq
		h.pending = append(h.pending, rec)
	}
}

// ack stores the position of a random prefix of the returned records, as
// Conduit would after delivering them.
func (h *history) ack() {
	if len(h.pending) == 0 {
		return
	}
	n := 1 + h.rng.Intn(len(h.pending))
	h.stored = h.pending[n-1].Position
	h.pending = h.pending[n:]
}

func (h *history) stop(err error) {
	h.t.Helper()
	code := codeOf(err)
	if h.calm {
		h.t.Fatalf("false stop: a calm history (nothing removed or replaced) stopped with %v", err)
	}
	if code == "" {
		h.t.Fatalf("fail closed: the source stopped with an uncoded error: %v", err)
	}
	h.stops[code]++
	h.t.Logf("stopped (fail closed) with %s", code)
}
