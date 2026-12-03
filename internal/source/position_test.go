// Copyright © 2022 Meroxa, Inc.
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
	"errors"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

func TestPosition_RoundTrip(t *testing.T) {
	is := is.New(t)

	created := time.Date(2026, 12, 3, 10, 0, 0, 123456789, time.UTC)
	msgTime := time.Date(2026, 12, 3, 11, 0, 0, 1, time.UTC)
	p := position{StreamSeq: 42, StreamCreated: created, MsgTime: msgTime}

	sdkPos, err := p.marshalSDKPosition()
	is.NoErr(err)
	is.Equal(string(sdkPos),
		`{"v":2,"stream_seq":42,"stream_created":"2026-12-03T10:00:00.123456789Z",`+
			`"msg_time":"2026-12-03T11:00:00.000000001Z"}`)

	got, err := parsePosition(sdkPos)
	is.NoErr(err)
	is.True(!got.none)
	is.True(got.legacyConsumerSeq == nil)
	is.Equal(got.position.Version, positionVersion)
	is.Equal(got.position.StreamSeq, uint64(42))
	is.True(got.position.StreamCreated.Equal(created))
	is.True(got.position.MsgTime.Equal(msgTime))
}

func TestParsePosition_None(t *testing.T) {
	is := is.New(t)

	for _, pos := range []opencdc.Position{nil, {}} {
		got, err := parsePosition(pos)
		is.NoErr(err)
		is.True(got.none)
	}
}

// TestParsePosition_Legacy covers positions written by connector v0.3.x and
// earlier. They must be recognised as legacy, never read as a stream
// sequence.
func TestParsePosition_Legacy(t *testing.T) {
	for _, raw := range []string{`{"opt_seq":7}`, `{"opt_seq":0}`} {
		t.Run(raw, func(t *testing.T) {
			is := is.New(t)

			got, err := parsePosition(opencdc.Position(raw))
			is.NoErr(err)
			is.True(got.legacyConsumerSeq != nil)
			is.Equal(got.position, position{})
		})
	}
}

func TestParsePosition_Errors(t *testing.T) {
	tests := []struct {
		raw  string
		code string
	}{
		{raw: `not json`, code: CodePositionInvalid},
		{raw: `{"v":3,"stream_seq":1,"stream_created":"2026-12-03T10:00:00Z"}`, code: CodePositionVersion},
		{raw: `{"v":1}`, code: CodePositionVersion},
		{raw: `{}`, code: CodePositionVersion},
		{raw: `{"v":2,"stream_created":"2026-12-03T10:00:00Z","msg_time":"2026-12-03T10:00:00Z"}`, code: CodePositionInvalid},
		{raw: `{"v":2,"stream_seq":5,"msg_time":"2026-12-03T10:00:00Z"}`, code: CodePositionInvalid},
		{raw: `{"v":2,"stream_seq":5,"stream_created":"2026-12-03T10:00:00Z"}`, code: CodePositionInvalid},
	}

	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			is := is.New(t)

			_, err := parsePosition(opencdc.Position(tt.raw))
			var coded *CodedError
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, tt.code)
		})
	}
}
