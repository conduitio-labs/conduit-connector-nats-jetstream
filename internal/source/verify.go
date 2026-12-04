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

package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// delivery is a message the ordered consumer returned in the current fetch.
type delivery struct {
	Seq  uint64
	Time time.Time
}

// waiverState is an accepted acceptFrontier token: the identity anchor T used
// while it is active, and the exact set of missing sequences it waives.
type waiverState struct {
	t       frontier
	missing seqSet
}

// verifier holds the verified frontier F and proves, at Open and on every
// fetch, that the stream is the same history and that no message of the
// subject above F was removed before it was delivered. See the design
// document, "verify and advance".
//
// It is not safe for concurrent use; the source calls it from Read only.
type verifier struct {
	api     streamAPI
	stream  string
	subject string
	// created is the stream identity: its creation time.
	created time.Time

	// f is the verified frontier F. It changes only in advance.
	f frontier
	// ref is the stream sequence of the last record returned (the stored
	// position until a record is returned).
	ref uint64
	// emptyAtF is the in-memory flag E: a verify of this run proved that the
	// stream aged out empty exactly at f. Cleared whenever f changes.
	emptyAtF bool
	// waiver is the accepted token, nil when none is active.
	waiver *waiverState

	// hook, when set (tests only), runs at the named step: "beforeA",
	// "afterA", "afterN".
	hook func(step string)
}

func (v *verifier) runHook(step string) {
	if v.hook != nil {
		v.hook(step)
	}
}

// verify runs the checks for one fetch (recs may be empty) and then advance.
// It returns the frontier each record's position must carry.
func (v *verifier) verify(ctx context.Context, recs []delivery) ([]frontier, error) {
	v.runHook("beforeA")
	// Read 1: A.
	a, err := v.info(ctx, false)
	if err != nil {
		return nil, err
	}
	if err := v.checkStream(a); err != nil {
		return nil, err
	}
	v.runHook("afterA")

	// Read 2: the next undelivered message of the subject, from the leader.
	ref := v.ref
	if len(recs) > 0 {
		ref = recs[len(recs)-1].Seq
	}
	next, err := v.api.NextBySubject(ctx, v.subject, ref+1)
	if err != nil {
		return nil, classify(err)
	}
	v.runHook("afterN")

	// Read 3: B, with deleted details.
	b, err := v.info(ctx, true)
	if err != nil {
		return nil, err
	}
	if err := v.checkStream(b); err != nil {
		return nil, err
	}

	// Check 1 (sequences): the stream's history must not go backwards between
	// the reads or below F.
	// guard: last-seq-regression tests=TestRead_RestoreBetweenReads
	if b.State.LastSeq < a.State.LastSeq || a.State.LastSeq < v.f.Seq {
		return nil, newCodedError(CodeStreamRecreated,
			fmt.Sprintf("stream %q went backwards: last sequence %d, then %d, below the verified frontier %s: "+
				"it was replaced (for example restored from an older snapshot)",
				v.stream, a.State.LastSeq, b.State.LastSeq, v.f),
			"check whether records were lost, then reset the pipeline position", nil)
	}

	// Check 2: every removal must be visible in B.
	// guard: state-consistent tests=TestRead_HiddenTailDelete
	if err := checkConsistent(v.stream, b.State); err != nil {
		return nil, err
	}

	// Check 3: identity.
	if err := v.identity(ctx, b); err != nil {
		return nil, err
	}

	// Check 4: coverage above F.
	// The range checked is everything up to what the source will deliver
	// next: up to A.LastSeq when the subject has nothing undelivered (F
	// advances there), otherwise up to just before the next undelivered
	// message n, which the consumer delivers next. A removal in (F, n) could
	// be a message of the subject that would have come first.
	advanceToLast := next == nil || next.Seq > a.State.LastSeq
	hi := v.f.Seq
	if len(recs) > 0 {
		hi = max(hi, recs[len(recs)-1].Seq)
	}
	if advanceToLast {
		hi = max(hi, a.State.LastSeq)
	} else {
		hi = max(hi, next.Seq-1)
	}
	missing := removedUndelivered(b.State, v.f.Seq, hi, recs)
	if v.waiver != nil {
		missing = setMinus(missing, v.waiver.missing)
	}
	// guard: coverage tests=TestRead_GapWhileRunning_DeleteMsg
	if len(missing) > 0 {
		e := newCodedError(CodeStreamTruncated,
			fmt.Sprintf("stream %q lost sequences %s above the verified frontier %s before the source read them; "+
				"they may have been messages of %q", v.stream, missing, v.f, v.subject),
			"check whether records were lost (an operator delete or purge of another subject also shows "+
				"here); to accept exactly this state, restart with the acceptFrontier token", nil)
		e.Token = v.token(b.State, recs).String()

		return nil, e
	}

	return v.advance(a.State, recs, advanceToLast), nil
}

// advance is the only place F changes.
func (v *verifier) advance(a jetstream.StreamState, recs []delivery, toLast bool) []frontier {
	old := v.f
	switch {
	// guard: advance-to-last tests=TestRead_QuietSubject_NoFalseTruncation
	case toLast && a.LastSeq > v.f.Seq:
		v.f = frontier{Seq: a.LastSeq, Time: a.LastTime}
	case len(recs) > 0 && recs[len(recs)-1].Seq > v.f.Seq:
		last := recs[len(recs)-1]
		v.f = frontier(last)
	}
	if v.f != old {
		v.emptyAtF = false
	}
	if len(recs) > 0 {
		v.ref = recs[len(recs)-1].Seq
	}
	if v.waiver != nil && v.f.Seq >= v.waiver.t.Seq {
		v.waiver = nil
	}

	out := make([]frontier, len(recs))
	for i, r := range recs {
		out[i] = frontier(r)
	}
	if len(out) > 0 {
		out[len(out)-1] = v.f
	}

	return out
}

// identity is check 3.
func (v *verifier) identity(ctx context.Context, b *jetstream.StreamInfo) error {
	anchor := v.f
	if v.waiver != nil {
		anchor = v.waiver.t
	}
	if !anchor.anchored() {
		return nil // new pipeline: nothing read yet, nothing to prove
	}
	st := b.State
	if st.LastSeq < anchor.Seq {
		return v.recreated(fmt.Sprintf("its last sequence %d is below the verified frontier %s", st.LastSeq, anchor))
	}

	m, err := v.api.MsgAt(ctx, anchor.Seq)
	if err != nil {
		return classify(err)
	}
	if m != nil {
		// guard: identity-time tests=TestRead_StreamRestoredWhileIdle_FastPublish
		if !m.Time.Equal(anchor.Time) {
			return v.recreated(fmt.Sprintf("message %d was stored at %s, not at %s: the sequence was reused",
				anchor.Seq, m.Time.UTC().Format(time.RFC3339Nano), anchor.Time.UTC().Format(time.RFC3339Nano)))
		}

		return nil
	}

	// (b) aged out empty exactly at the anchor.
	if st.Msgs == 0 && st.LastSeq == anchor.Seq && st.LastTime.Equal(anchor.Time) {
		if v.waiver == nil {
			v.emptyAtF = true
		}

		return nil
	}
	// (c) while running: proven empty at F earlier in this run, only grown since.
	// guard: empty-then-grown tests=TestRead_StreamAgedOutEmptyThenPublish
	if v.waiver == nil && v.emptyAtF && st.FirstSeq >= v.f.Seq+1 && st.LastSeq >= v.f.Seq {
		return nil
	}

	e := newCodedError(CodePositionUnverifiable,
		fmt.Sprintf("the message at the verified frontier %s of stream %q no longer exists (first sequence %d, "+
			"max age %s), so the stream cannot be proven to be the history the source read; a stream restored "+
			"from a snapshot would look the same", anchor, v.stream, st.FirstSeq, b.Config.MaxAge),
		"if the stream was not restored, accept exactly this state with the acceptFrontier token; otherwise "+
			"check whether records were lost and reset the pipeline position", nil)
	e.Token = v.token(st, nil).String()

	return e
}

func (v *verifier) recreated(why string) error {
	return newCodedError(CodeStreamRecreated,
		fmt.Sprintf("stream %q is not the history the source read: %s", v.stream, why),
		"check whether records were lost, then reset the pipeline position", nil)
}

// token is the acceptFrontier token for the current state: the stream's last
// message and the exact missing set in (F, T].
func (v *verifier) token(st jetstream.StreamState, recs []delivery) acceptToken {
	t := frontier{Seq: st.LastSeq, Time: st.LastTime}

	return acceptToken{T: t, missing: removedUndelivered(st, v.f.Seq, t.Seq, recs).tokenForm()}
}

// accept applies an acceptFrontier token at Open. It succeeds only when the
// stream state is exactly the one the token was issued for: the same
// identity (checked by the caller's verify), the message at T unchanged, and
// the same missing set in (F, T]. It never moves F.
func (v *verifier) accept(ctx context.Context, tok acceptToken) error {
	b, err := v.info(ctx, true)
	if err != nil {
		return err
	}
	if err := v.checkStream(b); err != nil {
		return err
	}
	if err := checkConsistent(v.stream, b.State); err != nil {
		return err
	}

	m, err := v.api.MsgAt(ctx, tok.T.Seq)
	if err != nil {
		return classify(err)
	}
	emptyAtT := b.State.Msgs == 0 && b.State.LastSeq == tok.T.Seq && b.State.LastTime.Equal(tok.T.Time)
	tOK := (m != nil && m.Time.Equal(tok.T.Time)) || (m == nil && emptyAtT)
	missing := removedUndelivered(b.State, v.f.Seq, tok.T.Seq, nil)

	// guard: token-exact tests=TestOpen_AcceptFrontier
	if !tOK || tok.T.Seq < v.f.Seq || missing.tokenForm() != tok.missing {
		e := newCodedError(CodeAcceptFrontierMismatched,
			fmt.Sprintf("acceptFrontier %q does not match stream %q now (missing in (%d, %d]: %s)",
				tok, v.stream, v.f.Seq, tok.T.Seq, missing),
			"the stream changed since the token was issued; review the new state and accept it with the new "+
				"token", nil)
		e.Token = v.token(b.State, nil).String()

		return e
	}
	v.waiver = &waiverState{t: tok.T, missing: missing}

	return nil
}

func (v *verifier) info(ctx context.Context, details bool) (*jetstream.StreamInfo, error) {
	info, err := v.api.Info(ctx, details)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, newCodedError(CodeStreamNotFound, fmt.Sprintf("stream %q does not exist", v.stream),
			"check the stream name; if the stream was deleted, check whether records were lost and reset the "+
				"pipeline position", err)
	}
	if err != nil {
		return nil, classify(err)
	}

	return info, nil
}

// checkStream checks the stream's identity and the configuration the source
// supports (check 1, and the Open refusals, on every read).
func (v *verifier) checkStream(info *jetstream.StreamInfo) error {
	// guard: created tests=TestOpen_StreamRecreated_PositionMessageGone
	if !v.created.IsZero() && !info.Created.Equal(v.created) {
		return v.recreated(fmt.Sprintf("it was created at %s, not at %s",
			info.Created.UTC().Format(time.RFC3339Nano), v.created.UTC().Format(time.RFC3339Nano)))
	}

	return checkStreamConfig(v.stream, v.subject, &info.Config)
}

// checkStreamConfig refuses streams the source does not support.
func checkStreamConfig(name, subject string, cfg *jetstream.StreamConfig) error {
	switch cfg.Retention {
	case jetstream.LimitsPolicy:
	case jetstream.InterestPolicy:
		// guard: retention tests=TestOpen_RetentionUnsupported
		return newCodedError(CodeRetentionUnsupported,
			fmt.Sprintf("stream %q uses interest retention; the source supports limits retention only. If the "+
				"retention changed while the pipeline ran, records published or removed since the previous check "+
				"may be missing", name),
			"publish the subject to a limits-retention stream and read that stream; do not read a mirror or "+
				"sourced copy of this stream (see the README: a mirror can drop messages without a trace)", nil)
	default:
		return newCodedError(CodeRetentionUnsupported,
			fmt.Sprintf("stream %q uses %s retention; the source supports limits retention only, and a "+
				"work-queue stream cannot be read without consuming its messages", name, cfg.Retention),
			"see the README section on supported streams", nil)
	}
	// guard: per-subject-limits tests=TestOpen_PerSubjectLimitsRefused
	if cfg.MaxMsgsPerSubject > 0 && !cfg.DiscardNewPerSubject {
		return newCodedError(CodePerSubjectLimits,
			fmt.Sprintf("stream %q keeps only the latest %d messages per subject and removes older ones, so "+
				"unread messages of the subject can disappear", name, cfg.MaxMsgsPerSubject),
			"read a stream without per-subject limits (discard new per subject is supported)", nil)
	}
	// guard: mirror-refused tests=TestOpen_MirrorRefused
	if cfg.Mirror != nil || len(cfg.Sources) > 0 {
		return newCodedError(CodeMirrorUnsupported,
			fmt.Sprintf("stream %q is a mirror of or sources from another stream; when the origin is deleted and "+
				"created again, the copy silently drops the origin's new messages that reuse sequences it already "+
				"holds, and nothing in the copy shows it", name),
			"read the stream the messages are published to (with limits retention)", nil)
	}
	if !subjectBound(subject, cfg.Subjects) {
		return newCodedError(CodeSubjectNotBound,
			fmt.Sprintf("stream %q does not store subject %q (its subjects: %v)", name, subject, cfg.Subjects),
			"configure a subject the stream stores", nil)
	}

	return nil
}

// checkConsistent is check 2: every removal is visible in the state.
func checkConsistent(name string, st jetstream.StreamState) error {
	switch {
	case st.Msgs == 0 && (st.FirstSeq == st.LastSeq+1 || (st.FirstSeq == 0 && st.LastSeq == 0)):
		return nil // emptied, or never written
	case st.Msgs > 0 && st.LastSeq >= st.FirstSeq &&
		st.Msgs+uint64(len(st.Deleted)) == st.LastSeq-st.FirstSeq+1:
		return nil
	}

	return newCodedError(CodeStateInconsistent,
		fmt.Sprintf("stream %q reports %d messages and %d deleted sequences between %d and %d, so a removal is "+
			"not visible", name, st.Msgs, len(st.Deleted), st.FirstSeq, st.LastSeq),
		"use file storage or a NATS server newer than 2.9 (memory storage on 2.9 hides deleted tail messages)", nil)
}

// removedUndelivered returns the sequences in (lo, hi] that the state shows as
// removed (below FirstSeq, or deleted) and that are not in recs.
func removedUndelivered(st jetstream.StreamState, lo, hi uint64, recs []delivery) seqSet {
	if hi <= lo {
		return nil
	}
	var removed seqSet
	if st.FirstSeq > lo+1 {
		removed = append(removed, [2]uint64{lo + 1, min(hi, st.FirstSeq-1)})
	}
	var dels []uint64
	for _, d := range st.Deleted {
		if d > lo && d <= hi && d >= st.FirstSeq {
			dels = append(dels, d)
		}
	}
	slices.Sort(dels)
	removed = union(removed, newSeqSet(slices.Compact(dels)))

	seqs := make([]uint64, 0, len(recs))
	for _, r := range recs {
		seqs = append(seqs, r.Seq)
	}
	slices.Sort(seqs)

	return setMinus(removed, newSeqSet(slices.Compact(seqs)))
}

// union merges two sets.
func union(a, b seqSet) seqSet {
	all := append(slices.Clone(a), b...)
	slices.SortFunc(all, func(x, y [2]uint64) int {
		switch {
		case x[0] < y[0]:
			return -1
		case x[0] > y[0]:
			return 1
		default:
			return 0
		}
	})
	var out seqSet
	for _, r := range all {
		if n := len(out); n > 0 && r[0] <= out[n-1][1]+1 {
			out[n-1][1] = max(out[n-1][1], r[1])

			continue
		}
		out = append(out, r)
	}

	return out
}

// setMinus returns a without the sequences in b.
func setMinus(a, b seqSet) seqSet {
	var out seqSet
	for _, r := range a {
		cur := [][2]uint64{r}
		for _, x := range b {
			var next [][2]uint64
			for _, c := range cur {
				if x[1] < c[0] || x[0] > c[1] {
					next = append(next, c)

					continue
				}
				if x[0] > c[0] {
					next = append(next, [2]uint64{c[0], x[0] - 1})
				}
				if x[1] < c[1] {
					next = append(next, [2]uint64{x[1] + 1, c[1]})
				}
			}
			cur = next
		}
		out = append(out, cur...)
	}

	return out
}
