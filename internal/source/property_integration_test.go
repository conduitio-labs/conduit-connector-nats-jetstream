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
// deletes, age-out (MaxMsgs), reads with a random acknowledged prefix, and
// restarts from the stored position, with operations also injected between
// verify's three server reads. Properties, for every history:
//
//   - ordering: the source returns the subject's messages in strictly
//     increasing stream sequence within a run, and after a restart starts
//     after the stored position;
//   - no skip: between two consecutive returned records (or the stored
//     position and the first record of a run) no published message of the
//     subject exists that was not returned. Such a message was removed before
//     it was read, and the source must have stopped instead;
//   - fail closed: any stop is one of the source's coded errors.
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
			for i := range iterations {
				s := seed + int64(i)
				t.Run(strconv.Itoa(i), func(t *testing.T) {
					t.Logf("seed %d", s)
					runHistory(t, tgt, rand.New(rand.NewSource(s))) //nolint:gosec // test generator
				})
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
}

func runHistory(t *testing.T, tgt target, rng *rand.Rand) {
	// Small enough that age-out happens in some histories, large enough that
	// most run to the end.
	maxMsgs := int64(15 + rng.Intn(60))
	e := newEnv(t, tgt, func(c *jetstream.StreamConfig) { c.MaxMsgs = maxMsgs })
	h := &history{t: t, e: e, rng: rng, published: map[uint64]string{}, stops: map[string]int{}}
	if !h.open() {
		return
	}
	for step := 0; step < 40; step++ {
		switch op := rng.Intn(10); {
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
		default:
			h.ack()
			_ = h.src.Teardown(context.Background())
			if !h.open() {
				return
			}
		}
	}
	h.ack()
	_ = h.src.Teardown(context.Background())
	if h.open() && h.read() {
		t.Log("history completed without a stop")
	}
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
		switch h.rng.Intn(6) {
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
	if code == "" {
		h.t.Fatalf("fail closed: the source stopped with an uncoded error: %v", err)
	}
	h.stops[code]++
	h.t.Logf("stopped (fail closed) with %s", code)
}
