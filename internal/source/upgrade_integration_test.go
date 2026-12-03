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
	"strconv"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// v032Run does what connector v0.3.2 did for a configured durable: it
// subscribes through nats.go's PullSubscribe (which creates the consumer with
// no metadata), reads and acks n messages, and is killed: the connection
// drops without unsubscribing, so the consumer stays. It returns the v0.3.2
// position of the last acked record ({"opt_seq": consumer sequence}).
func v032Run(t *testing.T, e *env, durable string, n int) opencdc.Position {
	t.Helper()
	old, err := nats.Connect(e.tgt.url)
	if err != nil {
		t.Fatal(err)
	}
	js, err := old.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	sub, err := js.PullSubscribe(e.subj, durable, nats.BindStream(e.stream), nats.DeliverAll(), nats.AckExplicit())
	if err != nil {
		t.Fatalf("v0.3.2 subscribe: %v", err)
	}
	msgs, err := sub.Fetch(n, nats.MaxWait(5*time.Second))
	if err != nil || len(msgs) != n {
		t.Fatalf("v0.3.2 fetch: %d, %v", len(msgs), err)
	}
	var last uint64
	for _, m := range msgs {
		if err := m.AckSync(); err != nil {
			t.Fatal(err)
		}
		md, _ := m.Metadata()
		last = md.Sequence.Consumer
	}
	old.Close() // kill -9: no unsubscribe, the consumer stays

	return opencdc.Position(`{"opt_seq":` + itoa(last) + `}`)
}

func itoa(n uint64) string { return strconv.FormatUint(n, 10) }

func TestOpen_Legacy_ExactConversion(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 5; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		durable := "v032" + uuid.NewString()[:6]
		pos := v032Run(t, e, durable, 3)
		src := e.mustOpen(pos, srcOpts{noAdvisories: true, cfg: map[string]string{"durable": durable}})
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after the exact conversion", got, "a4", "a5")
		// The v0.3.2 consumer is never deleted by the source.
		s, _ := e.js.Stream(e.ctx(), e.stream)
		if _, err := s.Consumer(e.ctx(), durable); err != nil {
			t.Fatalf("v0.3.2 consumer was removed: %v", err)
		}
	})
}

func TestOpen_Legacy_Fail(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		_, err := e.open(opencdc.Position(`{"opt_seq":1}`), noAdv)
		expectCode(t, err, CodePositionLegacy)
	})
}

func TestOpen_Legacy_Replay(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 3; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(opencdc.Position(`{"opt_seq":7}`), srcOpts{
			noAdvisories: true,
			cfg:          map[string]string{"legacyPosition": "replay"},
		})
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "replay", got, "a1", "a2", "a3")
		_ = src.Teardown(context.Background())

		// With history gone, replay refuses; replayRetained reads what is left.
		s, _ := e.js.Stream(e.ctx(), e.stream)
		_ = s.Purge(e.ctx())
		e.pub(e.subj, "a4")
		_, err = e.open(opencdc.Position(`{"opt_seq":7}`), srcOpts{
			noAdvisories: true,
			cfg:          map[string]string{"legacyPosition": "replay"},
		})
		expectCode(t, err, CodePositionLegacyHistory)
		src = e.mustOpen(opencdc.Position(`{"opt_seq":7}`), srcOpts{
			noAdvisories: true,
			cfg:          map[string]string{"legacyPosition": "replayRetained"},
		})
		got, err = read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "replayRetained", got, "a4")
	})
}

// A v0.3.2 position whose consumer does not exist (a clean v0.3.2 stop
// deleted it) cannot be converted: the legacyPosition policy applies.
func TestOpen_Legacy_NoConsumer(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		_, err := e.open(opencdc.Position(`{"opt_seq":1}`), srcOpts{
			noAdvisories: true,
			cfg:          map[string]string{"durable": "missing"},
		})
		expectCode(t, err, CodePositionLegacy)
	})
}
