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

import "fmt"

// Stable error codes returned by the source. They are part of the
// connector's public contract: operators and tools match on the code, not on
// the message. Each one is documented in the README with what to do.
const (
	CodeServerUnsupported        = "nats.server_unsupported"
	CodeStreamNotFound           = "nats.stream.not_found"
	CodeRetentionUnsupported     = "nats.stream.retention_unsupported"
	CodePerSubjectLimits         = "nats.stream.per_subject_limits_unsupported"
	CodeSubjectNotBound          = "nats.stream.subject_not_bound"
	CodeMirrorUnsupported        = "nats.stream.mirror_unsupported"
	CodeStreamRecreated          = "nats.stream.recreated"
	CodeStreamTruncated          = "nats.stream.truncated"
	CodeStateInconsistent        = "nats.stream.state_inconsistent"
	CodeAdminEvent               = "nats.stream.admin_event"
	CodePositionUnverifiable     = "nats.position.unverifiable"
	CodePositionSubjectMismatch  = "nats.position.subject_mismatch"
	CodePositionLegacy           = "nats.position.legacy"
	CodePositionLegacyHistory    = "nats.position.legacy_history_gone"
	CodePositionVersion          = "nats.position.version"
	CodePositionInvalid          = "nats.position.invalid"
	CodePermissionDenied         = "nats.permission_denied"
	CodeConfigUnsupported        = "nats.config.unsupported"
	CodeAcceptFrontierMismatched = "nats.accept_frontier.mismatch"
)

// CodedError is an error with a stable code, a message and a suggested fix.
// Token is set on the two errors an operator can accept with acceptFrontier
// (nats.position.unverifiable and nats.stream.truncated), and on no other.
type CodedError struct {
	Code  string
	Msg   string
	Fix   string
	Token string
	Err   error
}

func newCodedError(code, msg, fix string, err error) *CodedError {
	return &CodedError{Code: code, Msg: msg, Fix: fix, Err: err}
}

func (e *CodedError) Error() string {
	s := fmt.Sprintf("%s: %s", e.Code, e.Msg)
	if e.Token != "" {
		s += fmt.Sprintf(" (to accept exactly this state, set acceptFrontier to %q)", e.Token)
	}
	if e.Fix != "" {
		s += " (fix: " + e.Fix + ")"
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}

	return s
}

func (e *CodedError) Unwrap() error { return e.Err }
