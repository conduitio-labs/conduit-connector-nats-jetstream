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

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/nats-io/nats.go/jetstream"
)

// quietRestart produces the restart-after-quiet state: a1 read and stored,
// then the subject is quiet longer than MaxAge while another subject
// publishes. It returns the stored position and the error Open gives.
func quietRestart(t *testing.T, e *env) (opencdc.Position, error) {
	t.Helper()
	recs := readSome(t, e, 1)
	stop := time.Now().Add(4500 * time.Millisecond)
	for time.Now().Before(stop) {
		e.pub(e.other, "b")
		time.Sleep(100 * time.Millisecond)
	}
	_, err := e.open(lastPos(recs), noAdv)

	return lastPos(recs), err
}

var maxAge1s = func(c *jetstream.StreamConfig) { c.MaxAge = 3 * time.Second }

func TestOpen_AcceptFrontier(t *testing.T) {
	t.Run("wrong token refused", func(t *testing.T) {
		forEachTarget(t, maxAge1s, func(t *testing.T, e *env) {
			pos, err := quietRestart(t, e)
			tok := tokenOf(t, err)
			bad := strings.Replace(tok, ";missing=", ";missing=1,", 1)
			_, err = e.open(pos, srcOpts{noAdvisories: true, cfg: map[string]string{"acceptFrontier": bad}})
			expectCode(t, err, CodeAcceptFrontierMismatched)
		})
	})

	t.Run("right token accepted, F does not move, only M waived", func(t *testing.T) {
		forEachTarget(t, maxAge1s, func(t *testing.T, e *env) {
			pos, err := quietRestart(t, e)
			tok := tokenOf(t, err)
			src, err := e.open(pos, srcOpts{noAdvisories: true, cfg: map[string]string{"acceptFrontier": tok}})
			if err != nil {
				// The stream moved on between the error and the retry (age-out):
				// a new token, fail closed. Accept with the new one.
				src, err = e.open(pos, srcOpts{
					noAdvisories: true,
					cfg:          map[string]string{"acceptFrontier": tokenOf(t, err)},
				})
				if err != nil {
					t.Fatalf("accept with a fresh token: %v", err)
				}
			}
			// Accepting never moves F; only advance does, and it may already
			// have moved F past T at Open, which drops the waiver.
			if stored := posFrontier(t, pos); src.v.f.Seq < stored.Seq {
				t.Fatalf("F went backwards: %s < %s", src.v.f, stored)
			}
			// Keep reading while the stream ages out, so a verify sees it empty
			// at F (otherwise a2 after an unobserved age-out is the documented
			// restart-after-quiet case).
			if _, err := read(t, src, 4*time.Second); err != nil {
				t.Fatal(err)
			}
			e.pub(e.subj, "a2")
			got, err := read(t, src, 1500*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			expectPayloads(t, "after acceptance", got, "a2")
		})
	})

	t.Run("removal outside M after acceptance is truncated", func(t *testing.T) {
		forEachTarget(t, nil, func(t *testing.T, e *env) {
			// Build a truncated state without age-out timing: a1 read, a2 and a3
			// published, a2 deleted while stopped.
			recs := readSome(t, e, 1)
			s2 := e.pub(e.subj, "a2")
			e.pub(e.subj, "a3")
			e.pub(e.subj, "a4")
			e.deleteMsg(s2)
			_, err := e.open(lastPos(recs), noAdv)
			expectCode(t, err, CodeStreamTruncated)
			tok := tokenOf(t, err)
			// After the token was issued, a3 (undelivered, outside M) is removed.
			e.deleteMsg(s2 + 1)
			_, err = e.open(lastPos(recs), srcOpts{noAdvisories: true, cfg: map[string]string{"acceptFrontier": tok}})
			expectCode(t, err, CodeAcceptFrontierMismatched)
		})
	})

	t.Run("removal outside M after acceptance, before delivery, is truncated", func(t *testing.T) {
		forEachTarget(t, nil, func(t *testing.T, e *env) {
			recs := readSome(t, e, 1)
			s2 := e.pub(e.subj, "a2")
			s3 := e.pub(e.subj, "a3")
			e.pub(e.subj, "a4")
			e.deleteMsg(s2)
			_, err := e.open(lastPos(recs), noAdv)
			tok := tokenOf(t, err)
			src := e.mustOpen(lastPos(recs), srcOpts{noAdvisories: true, cfg: map[string]string{"acceptFrontier": tok}})
			if src.v.waiver == nil {
				t.Fatal("no waiver active: F should stay below the undelivered a3")
			}
			if src.v.f != posFrontier(t, lastPos(recs)) {
				t.Fatalf("accepting moved F to %s", src.v.f)
			}
			e.deleteMsg(s3) // a3: undelivered, not in M
			got, err := read(t, src, 2*time.Second)
			if len(got) > 0 {
				t.Fatalf("returned %v past the new gap", payloads(got))
			}
			expectCode(t, err, CodeStreamTruncated, CodeStateInconsistent)
		})
	})

	t.Run("a token cannot pass recreated", func(t *testing.T) {
		forEachTarget(t, nil, func(t *testing.T, e *env) {
			e.pub(e.subj, "a1")
			snap := e.backup()
			e.pub(e.subj, "a2")
			e.pub(e.subj, "a3")
			src := e.mustOpen(nil, noAdv)
			recs := readN(t, src, 3)
			_ = src.Teardown(context.Background())
			e.restore(snap)
			for i := 1; i <= 4; i++ {
				e.pub(e.subj, seqStr("r", i))
			}
			_, err := e.open(lastPos(recs), noAdv)
			expectCode(t, err, CodeStreamRecreated)
			if c := asCoded(err); c != nil && c.Token != "" {
				t.Fatalf("token offered for recreated: %s", c.Token)
			}
			info := e.info()
			forged := acceptToken{
				T:       frontier{Seq: info.State.LastSeq, Time: info.State.LastTime},
				missing: "-",
			}
			_, err = e.open(lastPos(recs), srcOpts{
				noAdvisories: true,
				cfg:          map[string]string{"acceptFrontier": forged.String()},
			})
			expectCode(t, err, CodeStreamRecreated)
		})
	})

	t.Run("restart while the waiver is active needs a new token", func(t *testing.T) {
		forEachTarget(t, nil, func(t *testing.T, e *env) {
			recs := readSome(t, e, 1)
			s2 := e.pub(e.subj, "a2")
			e.pub(e.subj, "a3")
			e.pub(e.subj, "a4")
			e.deleteMsg(s2)
			_, err := e.open(lastPos(recs), noAdv)
			tok := tokenOf(t, err)
			src := e.mustOpen(lastPos(recs), srcOpts{noAdvisories: true, cfg: map[string]string{"acceptFrontier": tok}})
			got := readN(t, src, 1) // a3
			_ = src.Teardown(context.Background())
			// Restart from a3's position with the same token: the missing set
			// above the new F differs, so the old token does not apply. a3's
			// frontier is at or past the gap, so the restart may also simply
			// pass; it must never waive anything new.
			_, err = e.open(lastPos(got), srcOpts{noAdvisories: true, cfg: map[string]string{"acceptFrontier": tok}})
			if err != nil {
				expectCode(t, err, CodeAcceptFrontierMismatched)
			}
		})
	})
}
