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
	"encoding/json"
	"fmt"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

// positionVersion is the version of the position format this connector
// writes.
//
// Version 1 (unversioned, `{"opt_seq":N}`, written up to v0.3.x) held the
// consumer sequence of the message. That is not a stream sequence: it grows
// with every redelivery and restarts at 1 for every new consumer, so resuming
// from it as a stream sequence could skip records. Version 1 positions cannot
// be mapped to a stream sequence and are handled by the legacyPosition
// setting (see getSubscriberOpts).
//
// Version 2 holds the stream sequence of the message, which identifies it in
// the stream for as long as the stream exists, the creation time of the
// stream, which identifies the stream itself, and the timestamp of the
// message, which identifies the message at that sequence (a stream restored
// from a backup keeps its creation time and reuses sequences).
const positionVersion = 2

// position is the position of a record in a JetStream stream.
type position struct {
	// Version is the position format version, positionVersion when written by
	// this code.
	Version int `json:"v"`
	// StreamSeq is the stream sequence of the message.
	StreamSeq uint64 `json:"stream_seq"`
	// StreamCreated is the creation time of the stream the message was read
	// from. A stream that is deleted and created again under the same name
	// gets a new creation time.
	StreamCreated time.Time `json:"stream_created"`
	// MsgTime is the timestamp the server gave the message when it stored
	// it.
	MsgTime time.Time `json:"msg_time"`
}

// marshalSDKPosition marshals the position, stamped with positionVersion.
func (p position) marshalSDKPosition() (opencdc.Position, error) {
	p.Version = positionVersion

	positionBytes, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}

	return opencdc.Position(positionBytes), nil
}

// parsedPosition is the result of parsing an SDK position.
type parsedPosition struct {
	// position is set when the position is in the current format.
	position position
	// none is true when there is no position (a new pipeline).
	none bool
	// legacyConsumerSeq is set when the position is in the version 1 format;
	// it holds the consumer sequence that format stored.
	legacyConsumerSeq *uint64
}

// parsePosition parses an SDK position written by this connector, in the
// current format or in the version 1 format. Any other version is an error
// with code CodePositionVersion: a position this code does not understand is
// never guessed at.
func parsePosition(sdkPosition opencdc.Position) (parsedPosition, error) {
	if len(sdkPosition) == 0 {
		return parsedPosition{none: true}, nil
	}

	var raw struct {
		Version       *int      `json:"v"`
		StreamSeq     uint64    `json:"stream_seq"`
		StreamCreated time.Time `json:"stream_created"`
		MsgTime       time.Time `json:"msg_time"`
		OptSeq        *uint64   `json:"opt_seq"`
	}
	if err := json.Unmarshal(sdkPosition, &raw); err != nil {
		return parsedPosition{}, newCodedError(CodePositionInvalid,
			fmt.Sprintf("position %q is not valid JSON", string(sdkPosition)),
			"the position was not written by this connector; reset the pipeline position", err)
	}

	switch {
	case raw.Version == nil && raw.OptSeq != nil:
		return parsedPosition{legacyConsumerSeq: raw.OptSeq}, nil
	case raw.Version != nil && *raw.Version == positionVersion:
		if raw.StreamSeq == 0 || raw.StreamCreated.IsZero() || raw.MsgTime.IsZero() {
			return parsedPosition{}, newCodedError(CodePositionInvalid,
				fmt.Sprintf("position %q has no stream sequence, stream creation time or message time",
					string(sdkPosition)),
				"the position was not written by this connector; reset the pipeline position", nil)
		}

		return parsedPosition{position: position{
			Version:       *raw.Version,
			StreamSeq:     raw.StreamSeq,
			StreamCreated: raw.StreamCreated,
			MsgTime:       raw.MsgTime,
		}}, nil
	default:
		return parsedPosition{}, newCodedError(CodePositionVersion,
			fmt.Sprintf("position %q has an unsupported format version", string(sdkPosition)),
			"upgrade the connector to the version that wrote this position", nil)
	}
}
