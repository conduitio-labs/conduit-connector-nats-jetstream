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
	"fmt"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

// positionVersion is the format version this code writes.
const positionVersion = 2

// rollbackGuard is the value of "opt_seq" in every v2 position. Connector
// v0.3.x decodes positions with json.Unmarshal into a struct whose OptSeq is a
// uint64 (internal/source/position.go at v0.3.2, parsePosition) and ignores
// unknown fields, so without this field a v2 position would decode as
// opt_seq 0 and v0.3.x would start from deliverPolicy, skipping records. A
// string here makes that decode fail, so a rollback fails closed
// (TestPosition_V032RejectsV2).
const rollbackGuard = "v2"

// frontier is the verified frontier F: the newest stream message proven to
// belong to the history the source verified (identity), such that every
// message of the subject at or below it was delivered (coverage). A zero Time
// means the frontier is not anchored to a message yet (a new pipeline, or a
// legacy replay), which only happens before the first verify that advances
// it.
type frontier struct {
	Seq  uint64
	Time time.Time
}

func (f frontier) anchored() bool { return !f.Time.IsZero() }

func (f frontier) String() string {
	return fmt.Sprintf("%d@%s", f.Seq, f.Time.UTC().Format(time.RFC3339Nano))
}

// position is the position of a record. Conduit stores the position of the
// last record it acknowledged, and that is the only state the source resumes
// from.
type position struct {
	Subject       string
	StreamSeq     uint64
	StreamCreated time.Time
	MsgTime       time.Time
	Frontier      frontier
}

type positionJSON struct {
	OptSeq        json.RawMessage `json:"opt_seq,omitempty"`
	V             *int            `json:"v,omitempty"`
	Subject       string          `json:"subject,omitempty"`
	StreamSeq     uint64          `json:"stream_seq,omitempty"`
	StreamCreated time.Time       `json:"stream_created,omitzero"`
	MsgTime       time.Time       `json:"msg_time,omitzero"`
	FrontierSeq   uint64          `json:"frontier_seq,omitempty"`
	FrontierTime  time.Time       `json:"frontier_time,omitzero"`
}

func (p position) marshal() (opencdc.Position, error) {
	v := positionVersion
	guard, _ := json.Marshal(rollbackGuard)
	b, err := json.Marshal(positionJSON{
		// guard: rollback-guard tests=TestPosition_V032RejectsV2
		OptSeq:        guard,
		V:             &v,
		Subject:       p.Subject,
		StreamSeq:     p.StreamSeq,
		StreamCreated: p.StreamCreated.UTC(),
		MsgTime:       p.MsgTime.UTC(),
		FrontierSeq:   p.Frontier.Seq,
		FrontierTime:  p.Frontier.Time.UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}

	return b, nil
}

// parsedPosition is a parsed SDK position: none, a v2 position, or a v0.3.x
// position holding a consumer sequence.
type parsedPosition struct {
	none      bool
	legacySeq *uint64
	pos       position
}

func parsePosition(raw opencdc.Position) (parsedPosition, error) {
	if len(raw) == 0 {
		return parsedPosition{none: true}, nil
	}

	var j positionJSON
	if err := json.Unmarshal(raw, &j); err != nil {
		return parsedPosition{}, newCodedError(CodePositionInvalid,
			fmt.Sprintf("position %q cannot be parsed", string(raw)),
			"the position was not written by this connector; reset the pipeline position", err)
	}

	if j.V == nil {
		var seq uint64
		if len(j.OptSeq) > 0 && json.Unmarshal(j.OptSeq, &seq) == nil {
			return parsedPosition{legacySeq: &seq}, nil
		}

		return parsedPosition{}, newCodedError(CodePositionVersion,
			fmt.Sprintf("position %q has no format version", string(raw)),
			"upgrade the connector to the version that wrote this position", nil)
	}
	if *j.V != positionVersion {
		return parsedPosition{}, newCodedError(CodePositionVersion,
			fmt.Sprintf("position %q has format version %d", string(raw), *j.V),
			"upgrade the connector to the version that wrote this position", nil)
	}
	if j.Subject == "" || j.StreamSeq == 0 || j.StreamCreated.IsZero() || j.MsgTime.IsZero() ||
		j.FrontierSeq < j.StreamSeq || j.FrontierTime.IsZero() {
		return parsedPosition{}, newCodedError(CodePositionInvalid,
			fmt.Sprintf("position %q is incomplete", string(raw)),
			"the position was not written by this connector; reset the pipeline position", nil)
	}

	return parsedPosition{pos: position{
		Subject:       j.Subject,
		StreamSeq:     j.StreamSeq,
		StreamCreated: j.StreamCreated,
		MsgTime:       j.MsgTime,
		Frontier:      frontier{Seq: j.FrontierSeq, Time: j.FrontierTime},
	}}, nil
}
