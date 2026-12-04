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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"github.com/nats-io/nats.go/jetstream"
)

func TestPosition_RoundTrip(t *testing.T) {
	is := is.New(t)
	p := position{
		Subject: "orders.a", StreamSeq: 42,
		StreamCreated: time.Date(2026, 12, 3, 10, 0, 0, 123456789, time.UTC),
		MsgTime:       time.Date(2026, 12, 3, 11, 0, 0, 1, time.UTC),
		Frontier:      frontier{Seq: 97, Time: time.Date(2026, 12, 3, 11, 0, 2, 5, time.UTC)},
	}
	raw, err := p.marshal()
	is.NoErr(err)
	got, err := parsePosition(raw)
	is.NoErr(err)
	is.Equal(got.pos.StreamSeq, uint64(42))
	is.True(got.pos.StreamCreated.Equal(p.StreamCreated))
	is.True(got.pos.MsgTime.Equal(p.MsgTime))
	is.Equal(got.pos.Frontier.Seq, uint64(97))
	is.True(got.pos.Frontier.Time.Equal(p.Frontier.Time))
	is.Equal(got.pos.Subject, "orders.a")
}

// TestPosition_V032RejectsV2 decodes a v2 position with connector v0.3.2's
// position type (internal/source/position.go at v0.3.2) and its decode: it
// must fail, so a rollback to v0.3.2 fails closed instead of starting from
// deliverPolicy.
func TestPosition_V032RejectsV2(t *testing.T) {
	type v032Position struct {
		OptSeq uint64 `json:"opt_seq"`
	}
	raw, err := position{
		Subject: "a", StreamSeq: 1, StreamCreated: time.Now(), MsgTime: time.Now(),
		Frontier: frontier{Seq: 1, Time: time.Now()},
	}.marshal()
	if err != nil {
		t.Fatal(err)
	}
	var p v032Position
	if err := json.Unmarshal(raw, &p); err == nil {
		t.Fatalf("v0.3.2 decoded %s as opt_seq %d; a rollback would skip records", raw, p.OptSeq)
	}
}

func TestParsePosition(t *testing.T) {
	is := is.New(t)
	got, err := parsePosition(nil)
	is.NoErr(err)
	is.True(got.none)

	got, err = parsePosition(opencdc.Position(`{"opt_seq":7}`))
	is.NoErr(err)
	is.Equal(*got.legacySeq, uint64(7))

	for raw, code := range map[string]string{
		`not json`:               CodePositionInvalid,
		`{"opt_seq":"v2","v":3}`: CodePositionVersion,
		`{}`:                     CodePositionVersion,
		`{"opt_seq":"v2","v":2}`: CodePositionInvalid,
		`{"opt_seq":"x"}`:        CodePositionVersion,
	} {
		_, err := parsePosition(opencdc.Position(raw))
		var coded *CodedError
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, code)
	}
}

func TestAcceptToken_RoundTrip(t *testing.T) {
	is := is.New(t)
	tok := acceptToken{
		T:       frontier{Seq: 47, Time: time.Date(2026, 12, 3, 16, 1, 50, 853938050, time.UTC)},
		missing: newSeqSet([]uint64{2, 3, 4, 9}).tokenForm(),
	}
	is.Equal(tok.String(), "47@2026-12-03T16:01:50.85393805Z;missing=2-4,9")
	got, err := parseAcceptToken(tok.String())
	is.NoErr(err)
	is.Equal(got.T.Seq, uint64(47))
	is.True(got.T.Time.Equal(tok.T.Time))
	is.Equal(got.missing, "2-4,9")
	_, err = parseAcceptToken("garbage")
	is.True(err != nil)
}

func TestSeqSet(t *testing.T) {
	is := is.New(t)
	is.Equal(newSeqSet(nil).String(), "-")
	s := newSeqSet([]uint64{1, 2, 3, 7, 9, 10})
	is.Equal(s.String(), "1-3,7,9-10")
	is.True(s.contains(2) && s.contains(7) && !s.contains(8))
	is.Equal(setMinus(s, newSeqSet([]uint64{2, 9})).String(), "1,3,7,10")
	is.Equal(union(newSeqSet([]uint64{1, 2}), newSeqSet([]uint64{3, 5})).String(), "1-3,5")
	long := make([]uint64, 0, 200)
	for i := uint64(1); i <= 400; i += 2 {
		long = append(long, i)
	}
	is.True(len(newSeqSet(long).tokenForm()) == len("sha256:")+64)
}

func TestRemovedUndelivered(t *testing.T) {
	is := is.New(t)
	st := jetstream.StreamState{FirstSeq: 5, LastSeq: 20, Deleted: []uint64{8, 12, 25}}
	is.Equal(removedUndelivered(st, 2, 15, []delivery{{Seq: 3}, {Seq: 12}}).String(), "4,8")
	is.Equal(removedUndelivered(st, 10, 10, nil).String(), "-")
	// A contiguous batch whose head aged out after delivery is not a gap.
	is.Equal(removedUndelivered(jetstream.StreamState{FirstSeq: 7, LastSeq: 8}, 5, 8,
		[]delivery{{Seq: 6}, {Seq: 7}, {Seq: 8}}).String(), "-")
}

func TestCheckConsistent(t *testing.T) {
	is := is.New(t)
	for _, st := range []jetstream.StreamState{
		{Msgs: 0, FirstSeq: 0, LastSeq: 0},                       // never written (memory)
		{Msgs: 0, FirstSeq: 0, LastSeq: 0, Deleted: []uint64{0}}, // never written (file)
		{Msgs: 0, FirstSeq: 4, LastSeq: 3},                       // emptied
		{Msgs: 3, FirstSeq: 1, LastSeq: 4, Deleted: []uint64{2}},
	} {
		is.NoErr(checkConsistent("s", st))
	}
	// 2.9 memory storage hiding a tail delete.
	is.True(checkConsistent("s", jetstream.StreamState{Msgs: 3, FirstSeq: 1, LastSeq: 4}) != nil)
	is.True(checkConsistent("s", jetstream.StreamState{Msgs: 0, FirstSeq: 2, LastSeq: 5}) != nil)
}

func TestSubjectSubset(t *testing.T) {
	is := is.New(t)
	is.True(subjectSubset("a.b", "a.>"))
	is.True(subjectSubset("a.*", "a.>"))
	is.True(subjectSubset("a.b.c", "a.*.c"))
	is.True(subjectSubset("a.*", "a.*"))
	is.True(!subjectSubset("a", "a.>"))
	is.True(!subjectSubset("a.>", "a.*"))
	is.True(!subjectSubset("b.c", "a.>"))
	is.True(subjectSubset("a.>", "a.>"))
}

func TestServerVersionAtLeast(t *testing.T) {
	is := is.New(t)
	w := [3]int{2, 9, 0}
	is.True(serverVersionAtLeast("2.9.0", w))
	is.True(serverVersionAtLeast("2.10.20", w))
	is.True(!serverVersionAtLeast("2.8.4", w))
	is.True(!serverVersionAtLeast("garbage", w))
}
