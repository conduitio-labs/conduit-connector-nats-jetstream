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

import "fmt"

// Stable error codes returned by the source. They are part of the connector's
// public contract: tools and operators match on the code, not on the message.
const (
	// CodePositionLegacy: the position was written in the version 1 format,
	// which cannot be resumed without the risk of skipping records, and
	// legacyPosition is "fail".
	CodePositionLegacy = "nats.position.legacy"
	// CodePositionLegacyHistoryGone: legacyPosition is "replay", but the
	// stream no longer starts at sequence 1, so messages the old position may
	// not have reached were already removed by retention.
	CodePositionLegacyHistoryGone = "nats.position.legacy_history_gone"
	// CodePositionVersion: the position has a format version this code does
	// not know.
	CodePositionVersion = "nats.position.version"
	// CodePositionInvalid: the position cannot be parsed.
	CodePositionInvalid = "nats.position.invalid"
	// CodePositionUnverifiable: the message at the position's sequence no
	// longer exists, so the stream cannot be verified to be the one the
	// position was read from, and allowUnverifiedPosition is false.
	CodePositionUnverifiable = "nats.position.unverifiable"
	// CodeConsumerForeign: a consumer matches the durable name but was not
	// created by this connector for it.
	CodeConsumerForeign = "nats.consumer.foreign"
	// CodeConsumerInUse: another source is reading through a consumer of
	// this durable name (two pipelines with the same ID and durable name).
	CodeConsumerInUse = "nats.consumer.in_use"
	// CodeConsumerDeleted: the consumer the source reads through was deleted
	// while it was running.
	CodeConsumerDeleted = "nats.consumer.deleted"
	// CodeStreamRecreated: the stream is not the one the position was read
	// from: it was deleted and created again under the same name, or replaced
	// by a restore from a backup that reuses sequences already read.
	CodeStreamRecreated = "nats.stream.recreated"
	// CodeStreamTruncated: messages after the position were removed from the
	// stream (purged or aged out) before they were read.
	CodeStreamTruncated = "nats.stream.truncated"
)

// CodedError is an error with a stable code, a message and a suggested fix.
type CodedError struct {
	Code string
	Msg  string
	Fix  string
	Err  error
}

func newCodedError(code, msg, fix string, err error) *CodedError {
	return &CodedError{Code: code, Msg: msg, Fix: fix, Err: err}
}

func (e *CodedError) Error() string {
	s := fmt.Sprintf("%s: %s", e.Code, e.Msg)
	if e.Fix != "" {
		s += " (fix: " + e.Fix + ")"
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}

	return s
}

func (e *CodedError) Unwrap() error { return e.Err }
