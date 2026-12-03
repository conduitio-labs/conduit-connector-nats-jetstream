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

	"github.com/nats-io/nats.go"
)

// readAndAck reads n records from a fresh source on the fixture's stream,
// acks them all and tears the source down. It returns the last position.
func readAndAck(t *testing.T, f *resumeFixture, n int) []byte {
	t.Helper()

	src, err := f.open(t, nil, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	recs := readN(t, src, n)
	ackAll(t, src, recs)
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	return recs[len(recs)-1].Position
}

func expectCode(t *testing.T, err error, code string) {
	t.Helper()

	var coded *CodedError
	if !errors.As(err, &coded) || coded.Code != code {
		t.Fatalf("got error %v, want code %s", err, code)
	}
}

// TestSource_Open_RecreatedStream is the regression test for a stream that
// is deleted and created again under the same name while the pipeline is
// stopped. Its sequences restart at 1, so resuming at the old stream sequence
// read nothing, with no error. Open must fail closed instead.
func TestSource_Open_RecreatedStream(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 5)
	last := readAndAck(t, f, 5)

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.DeleteStream(f.stream); err != nil {
		t.Fatalf("delete stream: %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: f.stream, Subjects: []string{f.subject}}); err != nil {
		t.Fatalf("recreate stream: %v", err)
	}
	// More messages than before, so the new stream's last sequence is past
	// the position and only its creation time tells the streams apart.
	f.publish(t, 1, 8)

	_, err = f.open(t, last, nil)
	expectCode(t, err, CodeStreamRecreated)
}

// TestSource_Open_TruncatedStream covers messages removed from the stream
// (purged, or aged out by its limits) after the last acked record while the
// pipeline was stopped: the next record to read no longer exists. Open must
// fail closed instead of starting at the first message that is left.
func TestSource_Open_TruncatedStream(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 5)
	last := readAndAck(t, f, 2)

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.PurgeStream(f.stream); err != nil {
		t.Fatalf("purge stream: %v", err)
	}
	f.publish(t, 6, 1)

	_, err = f.open(t, last, nil)
	expectCode(t, err, CodeStreamTruncated)
}

// TestSource_Open_StreamUnchanged checks that the identity checks do not
// fire on a normal restart, including when messages before the position were
// removed (retention dropping what was already read).
func TestSource_Open_StreamUnchanged(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 5)
	last := readAndAck(t, f, 3)

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	// Remove the messages before the last acked one; the last acked message
	// stays, so the position can be verified.
	if err := js.PurgeStream(f.stream, &nats.StreamPurgeRequest{Sequence: 3}); err != nil {
		t.Fatalf("purge stream up to seq 3: %v", err)
	}

	src, err := f.open(t, last, nil)
	if err != nil {
		t.Fatalf("reopen at %s: %v", last, err)
	}
	expectPayloads(t, "after restart", payloads(readAvailable(t, src)), 4, 5)
}

// TestSource_Open_RestoredStream is the regression test for a stream restored
// from a backup taken before the last acked record. A restore keeps the
// stream's creation time and its sequences, so the creation-time check passes
// and new messages reuse sequences the source already read: it resumed after
// the old sequence and skipped the new messages below it, with no error.
func TestSource_Open_RestoredStream(t *testing.T) {
	f := newResumeFixture(t)
	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	f.publish(t, 1, 3)
	snap := backupStream(t, f.conn, f.stream)
	f.publish(t, 4, 3)
	last := readAndAck(t, f, 6) // stream_seq 6

	restoreStream(t, f.conn, js, snap)
	info, err := js.StreamInfo(f.stream)
	if err != nil {
		t.Fatalf("stream info after restore: %v", err)
	}
	parsed, _ := parsePosition(last)
	if !info.Created.Equal(parsed.position.StreamCreated) {
		t.Fatalf("premise: restore changed the creation time (%s, was %s)", info.Created, parsed.position.StreamCreated)
	}

	// New messages take sequences 4..7, reusing 4..6.
	time.Sleep(10 * time.Millisecond)
	f.publish(t, 104, 4)

	_, err = f.open(t, last, nil)
	expectCode(t, err, CodeStreamRecreated)
}

// TestSource_Open_PositionPastLastSeq covers the last-sequence half of the
// recreated check: the stream has the position's creation time but ends
// before the position's sequence (a restore of an older backup with nothing
// published since).
func TestSource_Open_PositionPastLastSeq(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 3)
	last := readAndAck(t, f, 3)

	parsed, err := parsePosition(last)
	if err != nil {
		t.Fatalf("parse position: %v", err)
	}
	ahead := parsed.position
	ahead.StreamSeq += 5
	pos, err := ahead.marshalSDKPosition()
	if err != nil {
		t.Fatalf("marshal position: %v", err)
	}

	_, err = f.open(t, pos, nil)
	expectCode(t, err, CodeStreamRecreated)
}

// TestSource_Open_TruncatedStream_AllowStreamGap checks the explicit opt-in:
// with allowStreamGap the source starts at the first message left.
func TestSource_Open_TruncatedStream_AllowStreamGap(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 5)
	last := readAndAck(t, f, 2)

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.PurgeStream(f.stream); err != nil {
		t.Fatalf("purge stream: %v", err)
	}
	f.publish(t, 6, 1)

	// The purge also removed the message at the position, so the stream
	// cannot be verified either: allowStreamGap alone is not enough.
	_, err = f.open(t, last, map[string]string{"allowStreamGap": "true"})
	expectCode(t, err, CodePositionUnverifiable)

	src, err := f.open(t, last, map[string]string{"allowStreamGap": "true", "allowUnverifiedPosition": "true"})
	if err != nil {
		t.Fatalf("open with allowStreamGap and allowUnverifiedPosition: %v", err)
	}
	expectPayloads(t, "after gap", payloads(readAvailable(t, src)), 6)
}

// TestSource_Open_PositionMessageRemoved covers a restart after the message
// at the position was removed (here by a delete; retention and work-queue
// acks remove it the same way) while the stream's bounds still contain the
// position. Nothing left in the stream proves it was not replaced by a
// restore, so the source must refuse to start unless the operator opts in.
func TestSource_Open_PositionMessageRemoved(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 5)
	last := readAndAck(t, f, 3) // stream_seq 3

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.DeleteMsg(f.stream, 3); err != nil {
		t.Fatalf("delete message 3: %v", err)
	}

	_, err = f.open(t, last, nil)
	expectCode(t, err, CodePositionUnverifiable)

	src, err := f.open(t, last, map[string]string{"allowUnverifiedPosition": "true"})
	if err != nil {
		t.Fatalf("open with allowUnverifiedPosition: %v", err)
	}
	expectPayloads(t, "with allowUnverifiedPosition", payloads(readAvailable(t, src)), 4, 5)
}

// TestSource_Open_PositionMessageRemovedByRetention is the same refusal when
// the stream's limits removed the message at the position.
func TestSource_Open_PositionMessageRemovedByRetention(t *testing.T) {
	f := newResumeFixtureWithLimit(t, 3)
	f.publish(t, 1, 3)
	last := readAndAck(t, f, 2) // stream_seq 2

	f.publish(t, 4, 2) // retention keeps 3..5: message 2 is gone, 3 is next

	_, err := f.open(t, last, nil)
	expectCode(t, err, CodePositionUnverifiable)
}

// TestSource_Open_RecreatedStream_AllowUnverifiedPosition covers a recreated
// stream where the message at the position's sequence was removed, with
// allowUnverifiedPosition set. The opt-in accepts an unverifiable position on
// the same stream; it must not accept a different stream. Only the creation
// time tells them apart here: without that check the source opened and
// skipped the new stream's first records.
func TestSource_Open_RecreatedStream_AllowUnverifiedPosition(t *testing.T) {
	f := newResumeFixture(t)
	f.publish(t, 1, 5)
	last := readAndAck(t, f, 5) // stream_seq 5

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.DeleteStream(f.stream); err != nil {
		t.Fatalf("delete stream: %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: f.stream, Subjects: []string{f.subject}}); err != nil {
		t.Fatalf("recreate stream: %v", err)
	}
	f.publish(t, 101, 8) // sequences 1..8
	if err := js.DeleteMsg(f.stream, 5); err != nil {
		t.Fatalf("delete message 5: %v", err)
	}

	_, err = f.open(t, last, map[string]string{"allowUnverifiedPosition": "true"})
	expectCode(t, err, CodeStreamRecreated)
}
